use std::{
    collections::{BTreeMap, HashMap, HashSet, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use sha2::{Digest, Sha256};
use tiangz_dbproxy_core::{
    AcquireLeaseRequest, ActivateLeaseRequest, AdvanceProducerWatermarkRequest, AppendRecord,
    CommitEffects, DEFAULT_MAX_UNACKED_WINDOW, GetLeaseOutcome, GetLeaseRequest,
    GetProducerStreamResultRequest, LEASE_FENCING_CAPABILITY, LeaseFenceToken,
    LeaseMutationOutcome, MultiRecordTransactionReceipt, MultiRecordTransactionalWrite,
    MultiRecordTransactionalWriteOutcome, OpenProducerStreamRequest, PRODUCER_DIGEST_BYTES,
    PRODUCER_MULTI_TRANSACTION_OP_KIND, PRODUCER_SKIP_OP_KIND, PRODUCER_WATERMARK_CAPABILITY,
    ProducerEnforcementMode, ProducerEpochSealOutcome, ProducerMultiTransactionOutcome,
    ProducerMultiTransactionalWrite, ProducerSealedEpochRecord, ProducerStreamResultOutcome,
    ProducerStreamResultRecord, ProducerStreamState, ProducerWatermarkAdvanceOutcome,
    ProducerWatermarkStats, RecordKey, ReleaseLeaseRequest, RenewLeaseRequest, Revision,
    RotateLeaseAuthorityEraOutcome, RotateLeaseAuthorityEraRequest, RotateProducerStreamEraOutcome,
    RotateProducerStreamEraRequest, SealProducerEpochRequest, SkipProducerSeqOutcome,
    SkipProducerStreamSeqRequest, SnapshotEnvelope, SnapshotWrite, SnapshotWriteOutcome,
    StoreError, TradeEnvelope, TradeReceipt, TradeTransaction, TradeTransactionOutcome,
    TransactionReceipt, TransactionRecordReceipt, TransactionalRecordWrite, TransactionalWrite,
    TransactionalWriteOutcome, compute_producer_skip_digest, format_producer_operation_id,
    is_reserved_producer_operation_id, normalize_lease_fences, normalize_trade_transaction,
    reject_reserved_producer_operation_id, validate_max_unacked_window, validate_persisted_text,
    validate_positive_persisted_u64, validate_producer_id,
};
use tiangz_dbproxy_storage::{ProducerStreamObservation, validate_producer_purge_batch_size};
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::{
    BackendError, DbProxyBackend, ProducerWatermarkPurger,
    lease_authority::{
        LeaseRequestPurger, MemoryLeaseSnapshot, MemoryLeaseStore, normalize_write_fences,
        require_lease_fencing_enabled,
    },
};

#[derive(Default)]
struct MemoryShard {
    snapshots: HashMap<RecordKey, SnapshotEnvelope>,
}

#[derive(Default)]
struct ReceiptShard {
    operation_kinds: HashMap<String, &'static str>,
    retired_multi_operations: HashSet<String>,
    snapshots: HashMap<String, SnapshotReceipt>,
    transactions: HashMap<String, StoredTransactionReceipt>,
    multi_transactions: HashMap<String, StoredMultiTransactionReceipt>,
    trade_transactions: HashMap<String, StoredTradeTransactionReceipt>,
}

#[derive(Clone, Debug)]
struct MemoryProducerResult {
    operation_id: String,
    op_kind: String,
    request_digest: [u8; PRODUCER_DIGEST_BYTES],
    outcome: ProducerStreamResultOutcome,
    created_at: Instant,
}

#[derive(Clone, Debug)]
struct MemoryProducerAuthority {
    stream_era: u64,
    last_rotation_reason: String,
    last_rotated_at_unix_ms: u64,
}

impl Default for MemoryProducerAuthority {
    fn default() -> Self {
        Self {
            stream_era: 1,
            last_rotation_reason: "initial".to_string(),
            last_rotated_at_unix_ms: 0,
        }
    }
}

#[derive(Clone, Debug)]
struct MemoryProducerStream {
    stream_era: u64,
    owner_epoch: u64,
    active_epoch: u64,
    retired_through: u64,
    observed_retired_through: u64,
    sealed_max_epoch: u64,
    sealed_last_seq: u64,
    max_unacked_window: u64,
    enforcement_mode: ProducerEnforcementMode,
    sealed_epochs: BTreeMap<u64, ProducerSealedEpochRecord>,
    results: BTreeMap<(u64, u64), MemoryProducerResult>,
}

#[derive(Clone, Debug, Default)]
struct MemoryProducerState {
    authorities: HashMap<String, MemoryProducerAuthority>,
    streams: HashMap<(String, String), MemoryProducerStream>,
}

impl MemoryProducerState {
    fn authority_era(&self, tenant_id: &str) -> u64 {
        self.authorities
            .get(tenant_id)
            .map_or(1, |auth| auth.stream_era)
    }

    fn verify_writer_era(
        &self,
        tenant_id: &str,
        producer_id: &str,
        stream_era: u64,
        request_stream_era: Option<u64>,
    ) -> Result<(), BackendError> {
        let authority_era = self.authority_era(tenant_id);
        if stream_era != authority_era {
            return Err(StoreError::ProducerStreamEraStale {
                producer_id: producer_id.to_string(),
                expected: request_stream_era.unwrap_or(stream_era),
                actual: authority_era,
            }
            .into());
        }
        let effective_req_era = request_stream_era.unwrap_or(1);
        if effective_req_era != authority_era {
            return Err(StoreError::ProducerStreamEraStale {
                producer_id: producer_id.to_string(),
                expected: effective_req_era,
                actual: authority_era,
            }
            .into());
        }
        Ok(())
    }
}

fn memory_now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            duration.as_millis().min(u128::from(i64::MAX as u64)) as u64
        })
}

impl MemoryProducerStream {
    const fn effective_window_watermark(&self) -> u64 {
        match self.enforcement_mode {
            ProducerEnforcementMode::Enforce => self.retired_through,
            ProducerEnforcementMode::ObserveOnly => {
                if self.observed_retired_through > self.retired_through {
                    self.observed_retired_through
                } else {
                    self.retired_through
                }
            }
        }
    }
}

/// 内存后端可序列化持久化镜像，用于端到端模拟服务重启与崩溃恢复测试。
/// Durable state snapshot of [`MemoryBackend`] for end-to-end restart recovery tests.
#[derive(Clone)]
pub struct MemoryDurableSnapshot {
    snapshots: Vec<(RecordKey, SnapshotEnvelope)>,
    producer_state: MemoryProducerState,
    producer_operation_claims: Vec<String>,
    producer_watermark_enabled: bool,
    producer_purge_enabled: bool,
    producer_clock_advance_ms: u64,
    lease_fencing_enabled: bool,
    lease_snapshot: MemoryLeaseSnapshot,
}

#[derive(Default)]
struct TradeShard {
    trades: HashMap<String, TradeEnvelope>,
}

#[derive(Default)]
struct TradeIdentifiers {
    appends: HashMap<RecordKey, AppendRecord>,
    ledger_posting_ids: HashSet<String>,
    outbox_event_ids: HashSet<String>,
}

#[derive(Clone)]
struct SnapshotReceipt {
    record: RecordKey,
    fingerprint: SnapshotFingerprint,
    revision: Revision,
}

#[derive(Clone, Eq, PartialEq)]
struct SnapshotFingerprint {
    schema: String,
    schema_version: u32,
    payload_digest: [u8; 32],
    expected_revision: Option<Revision>,
    updated_at_unix_ms: u64,
}

impl SnapshotFingerprint {
    fn from_request(request: &SnapshotWrite) -> Self {
        Self {
            schema: request.schema.clone(),
            schema_version: request.schema_version,
            payload_digest: digest(&request.payload),
            expected_revision: request.expected_revision,
            updated_at_unix_ms: request.updated_at_unix_ms,
        }
    }
}

#[derive(Clone)]
struct StoredTransactionReceipt {
    fingerprint: TransactionFingerprint,
    new_revision: Revision,
    result: Vec<u8>,
}

#[derive(Clone, Eq, PartialEq)]
struct TransactionFingerprint {
    record: RecordKey,
    schema: String,
    schema_version: u32,
    expected_revision: Revision,
    payload_digest: [u8; 32],
    result_digest: [u8; 32],
    updated_at_unix_ms: u64,
}

impl TransactionFingerprint {
    fn from_request(request: &TransactionalWrite) -> Self {
        Self {
            record: request.record.clone(),
            schema: request.schema.clone(),
            schema_version: request.schema_version,
            expected_revision: request.expected_revision,
            payload_digest: digest(&request.payload),
            result_digest: digest(&request.result),
            updated_at_unix_ms: request.updated_at_unix_ms,
        }
    }
}

#[derive(Clone)]
struct StoredMultiTransactionReceipt {
    effects: CommitEffects,
    fingerprint: MultiTransactionFingerprint,
    records: Vec<TransactionRecordReceipt>,
    result: Vec<u8>,
}

#[derive(Clone)]
struct StoredTradeTransactionReceipt {
    request: TradeTransaction,
    receipt: TradeReceipt,
}

#[derive(Clone, Eq, PartialEq)]
struct MultiTransactionFingerprint {
    writes: Vec<TransactionalRecordFingerprint>,
    result_digest: [u8; 32],
}

#[derive(Clone, Eq, PartialEq)]
struct TransactionalRecordFingerprint {
    record: RecordKey,
    schema: String,
    schema_version: u32,
    expected_revision: Revision,
    payload_digest: [u8; 32],
    updated_at_unix_ms: u64,
}

impl MultiTransactionFingerprint {
    fn from_request(request: &MultiRecordTransactionalWrite) -> Self {
        Self {
            writes: request
                .writes
                .iter()
                .map(|write| TransactionalRecordFingerprint {
                    record: write.record.clone(),
                    schema: write.schema.clone(),
                    schema_version: write.schema_version,
                    expected_revision: write.expected_revision,
                    payload_digest: digest(&write.payload),
                    updated_at_unix_ms: write.updated_at_unix_ms,
                })
                .collect(),
            result_digest: digest(&request.result),
        }
    }
}

fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// Volatile backend used to isolate DBProxy network and scheduling overhead from database I/O.
/// It preserves revision, CAS, idempotency, and multi-record atomicity but loses all data on exit.
pub struct MemoryBackend {
    data_shards: Vec<Arc<Mutex<MemoryShard>>>,
    receipt_shards: Vec<Arc<Mutex<ReceiptShard>>>,
    trade_shards: Vec<Arc<Mutex<TradeShard>>>,
    trade_identifiers: Arc<Mutex<TradeIdentifiers>>,
    producer_state: Arc<Mutex<MemoryProducerState>>,
    producer_watermark_enabled: bool,
    producer_purge_enabled: AtomicBool,
    producer_clock_advance_ms: AtomicU64,
    lease_store: Arc<MemoryLeaseStore>,
    lease_fencing_enabled: bool,
}

impl MemoryBackend {
    /// 构造默认无持久性的内存后端；非耐久存储默认不宣告 `producer_watermark_v1` 与 `lease_fencing_v1`。
    /// Constructs a volatile in-memory backend; durable capabilities default to disabled unless opted in.
    pub fn new(shards: usize) -> Result<Self, BackendError> {
        Self::with_producer_watermark_enabled(shards, false)
    }

    /// 构造共享同一 [`MemoryLeaseStore`] 的内存数据面后端，供控制面与数据面分离进程验收测试使用。
    /// 默认不宣告耐久能力，调用方按需链式开启 `.with_lease_fencing_enabled(true)` / `.with_producer_watermark(true)`。
    /// Constructs a memory data-plane backend backed by a shared [`MemoryLeaseStore`].
    pub fn with_shared_lease_store(
        shards: usize,
        lease_store: Arc<MemoryLeaseStore>,
    ) -> Result<Self, BackendError> {
        let mut backend = Self::new(shards)?;
        backend.lease_store = lease_store;
        Ok(backend)
    }

    /// 启动前显式开关 `producer_watermark_v1` 能力（仅测试/显式场景开启）。
    /// Explicitly toggles `producer_watermark_v1` capability before serving traffic.
    pub fn with_producer_watermark(mut self, enabled: bool) -> Self {
        self.producer_watermark_enabled = enabled;
        self
    }

    /// 启动前显式开关 `lease_fencing_v1` 能力（用于能力协商与不支持后端 fail-closed 测试）。
    /// Explicitly toggles `lease_fencing_v1` capability before serving traffic.
    pub fn with_lease_fencing_enabled(mut self, enabled: bool) -> Self {
        self.lease_fencing_enabled = enabled;
        self
    }

    /// 返回底层共享的 [`MemoryLeaseStore`]。 / Returns the shared [`MemoryLeaseStore`].
    pub fn lease_store(&self) -> &Arc<MemoryLeaseStore> {
        &self.lease_store
    }

    /// 切换内存租约权威的可写状态（模拟只读/失主）。 / Toggles lease authority writability.
    pub fn set_lease_authority_writable(&self, writable: bool) {
        self.lease_store.set_writable(writable);
    }

    /// 确定性前推内存租约权威时钟。 / Advances the authoritative lease clock deterministically.
    pub fn advance_lease_clock(&self, delta: Duration) {
        self.lease_store.advance_clock(delta);
    }

    /// 有界分批清理严格早于 `cutoff_ms` 的过期租约幂等回执，与 PostgreSQL 维护清理同构。
    /// Bounded batch purge of expired lease request receipts strictly older than `cutoff_ms`.
    pub async fn purge_expired_lease_requests(
        &self,
        cutoff_ms: u64,
        batch_size: u64,
    ) -> Result<u64, BackendError> {
        Ok(self
            .lease_store
            .purge_expired_lease_requests(cutoff_ms, batch_size)
            .await?)
    }

    /// 构造内存后端并显式控制是否启用 `producer_watermark_v1` 能力（`lease_fencing_v1` 仍默认关闭）。
    /// Constructs a memory backend with explicit `producer_watermark_v1` toggle (`lease_fencing_v1` defaults to false).
    pub fn with_producer_watermark_enabled(
        shards: usize,
        producer_watermark_enabled: bool,
    ) -> Result<Self, BackendError> {
        if shards == 0 {
            return Err(BackendError::InvalidConfig(
                "memory backend requires at least one shard",
            ));
        }
        Ok(Self {
            data_shards: (0..shards)
                .map(|_| Arc::new(Mutex::new(MemoryShard::default())))
                .collect(),
            receipt_shards: (0..shards)
                .map(|_| Arc::new(Mutex::new(ReceiptShard::default())))
                .collect(),
            trade_shards: (0..shards)
                .map(|_| Arc::new(Mutex::new(TradeShard::default())))
                .collect(),
            trade_identifiers: Arc::new(Mutex::new(TradeIdentifiers::default())),
            producer_state: Arc::new(Mutex::new(MemoryProducerState::default())),
            producer_watermark_enabled,
            producer_purge_enabled: AtomicBool::new(true),
            producer_clock_advance_ms: AtomicU64::new(0),
            lease_store: Arc::new(MemoryLeaseStore::new()),
            lease_fencing_enabled: false,
        })
    }

    /// 开关内存后端的生产者回执清扫：关闭后只停止物理删除，绝不影响 `<= W` 或已封代次的 `OPERATION_EXPIRED` 拒绝。
    /// Toggles physical result purging; disabling stops deletions only and never disables watermark enforcement.
    pub fn set_producer_purge_enabled(&self, enabled: bool) {
        self.producer_purge_enabled
            .store(enabled, Ordering::Release);
    }

    pub fn is_producer_purge_enabled(&self) -> bool {
        self.producer_purge_enabled.load(Ordering::Acquire)
    }

    /// 返回内存后端生产者时钟（Unix 毫秒，含测试前推偏移，单调非负）。
    /// Returns the memory backend producer clock in Unix milliseconds (with test advance offset).
    pub fn producer_now_unix_ms(&self) -> u64 {
        memory_now_unix_ms()
            .saturating_add(self.producer_clock_advance_ms.load(Ordering::Acquire))
            .min(i64::MAX as u64)
    }

    /// 确定性前推内存后端生产者时钟（用于已封代次保留期清理回归测试）。
    /// Deterministically advances the producer clock for sealed epoch retention purge tests.
    pub fn advance_producer_clock(&self, delta: Duration) {
        let delta_ms = delta.as_millis().min(u128::from(i64::MAX as u64)) as u64;
        self.producer_clock_advance_ms
            .fetch_add(delta_ms, Ordering::AcqRel);
    }

    /// 有界分批清理已提交水位线 `seq <= W` 或已封代次 `epoch <= sealed_max_epoch` 的合格回执。
    /// Bounded batch purge of retired producer stream results matching PG `producer_result_purge.sql`.
    pub async fn purge_retired_producer_results(&self, limit: u64) -> Result<u64, BackendError> {
        let limit = validate_producer_purge_batch_size(limit)? as usize;
        if !self.is_producer_purge_enabled() {
            return Ok(0);
        }
        let mut state = self.producer_state.lock().await;
        let streams = &mut state.streams;
        let mut removed_ops = Vec::new();
        'outer: for stream in streams.values_mut() {
            let eligible_keys: Vec<(u64, u64)> = stream
                .results
                .keys()
                .copied()
                .filter(|&(epoch, seq)| {
                    epoch <= stream.sealed_max_epoch
                        || (epoch == stream.active_epoch && seq <= stream.retired_through)
                })
                .collect();
            for key in eligible_keys {
                if removed_ops.len() >= limit {
                    break 'outer;
                }
                if let Some(removed) = stream.results.remove(&key) {
                    removed_ops.push(removed.operation_id);
                }
            }
        }
        // 仅当所有租户流均不再持有该 operation_id 时才移除全局占位，保持与 PG producer_result_purge.sql 同构。
        let ops_to_unclaim: Vec<String> = {
            let remaining_ops: HashSet<&str> = streams
                .values()
                .flat_map(|stream| stream.results.values().map(|r| r.operation_id.as_str()))
                .collect();
            let mut unique = HashSet::new();
            removed_ops
                .iter()
                .filter(|op_id| {
                    !remaining_ops.contains(op_id.as_str()) && unique.insert((*op_id).as_str())
                })
                .cloned()
                .collect()
        };
        for op_id in &ops_to_unclaim {
            let mut receipts = self.receipt_shards[self.receipt_index(op_id)].lock().await;
            receipts.operation_kinds.remove(op_id);
        }
        Ok(removed_ops.len() as u64)
    }

    /// 有界分批清理严格早于 `cutoff_ms`（`sealed_at_unix_ms < cutoff_ms`）且已无残留结果行的
    /// 已封代次记录（`sealed_epochs`），与 PostgreSQL `producer_sealed_epoch_purge.sql` 同构；
    /// 保留 `sealed_max_epoch / sealed_last_seq` 快路径不受影响。
    ///
    /// Bounded batch purge of `sealed_epochs` entries strictly older than `cutoff_ms` that have no
    /// remaining `results` rows for `(producer_id, epoch)`, matching PG `producer_sealed_epoch_purge.sql`.
    pub async fn purge_expired_producer_sealed_epochs(
        &self,
        cutoff_ms: u64,
        limit: u64,
    ) -> Result<u64, BackendError> {
        if i64::try_from(cutoff_ms).is_err() {
            return Err(StoreError::InvalidField("cutoff_ms").into());
        }
        let limit = validate_producer_purge_batch_size(limit)? as usize;
        if !self.is_producer_purge_enabled() {
            return Ok(0);
        }
        let mut state = self.producer_state.lock().await;
        let mut due: Vec<(u64, String, String, u64)> = Vec::new();
        for ((tenant_id, producer_id), stream) in &state.streams {
            for (&epoch, record) in &stream.sealed_epochs {
                if record.sealed_at_unix_ms >= cutoff_ms {
                    continue;
                }
                let has_results = stream
                    .results
                    .range((epoch, 0)..=(epoch, u64::MAX))
                    .next()
                    .is_some();
                if !has_results {
                    due.push((
                        record.sealed_at_unix_ms,
                        tenant_id.clone(),
                        producer_id.clone(),
                        epoch,
                    ));
                }
            }
        }
        due.sort_by(|left, right| {
            left.0
                .cmp(&right.0)
                .then_with(|| left.1.cmp(&right.1))
                .then_with(|| left.2.cmp(&right.2))
                .then_with(|| left.3.cmp(&right.3))
        });
        due.truncate(limit);
        let mut removed = 0_u64;
        for (_, tenant_id, producer_id, epoch) in due {
            if let Some(stream) = state.streams.get_mut(&(tenant_id, producer_id))
                && stream.sealed_epochs.remove(&epoch).is_some()
            {
                removed += 1;
            }
        }
        Ok(removed)
    }

    /// 检查操作号在内存后端全局占位表内是否仍存在（供多租户共享存储清理隔离验收测试核验）。
    /// Returns true if `operation_id` still has an active claim in receipt shards (for tests).
    pub async fn has_operation_claim(&self, operation_id: &str) -> bool {
        let receipts = self.receipt_shards[self.receipt_index(operation_id)]
            .lock()
            .await;
        receipts.operation_kinds.contains_key(operation_id)
    }

    /// 模拟原有按时间退休任务：仅退休无 commit effects 且不属于 `tz:ps:v1:` 水位线流的旧多记录回执。
    /// Simulates legacy TTL retirement, strictly excluding `tz:ps:v1:` active producer stream receipts.
    pub async fn simulate_legacy_ttl_retirement(&self) -> u64 {
        let state = self.producer_state.lock().await;
        let active_producer_ops: HashSet<String> = state
            .streams
            .values()
            .flat_map(|s| s.results.values().map(|r| r.operation_id.clone()))
            .collect();
        drop(state);
        let mut retired = 0_u64;
        for shard in &self.receipt_shards {
            let mut receipts = shard.lock().await;
            let candidates: Vec<String> = receipts
                .multi_transactions
                .iter()
                .filter(|(op_id, receipt)| {
                    receipt.effects.is_empty()
                        && !is_reserved_producer_operation_id(op_id)
                        && !active_producer_ops.contains(*op_id)
                })
                .map(|(op_id, _)| op_id.clone())
                .collect();
            for op_id in candidates {
                receipts.multi_transactions.remove(&op_id);
                receipts.retired_multi_operations.insert(op_id);
                retired += 1;
            }
        }
        retired
    }

    /// 查询某租户下指定生产者当前在库中的结果行数（供清理与重启验收测试核验）。
    /// Returns the number of retained result rows for one producer stream (for acceptance tests).
    pub async fn producer_result_count(&self, tenant_id: &str, producer_id: &str) -> usize {
        let state = self.producer_state.lock().await;
        state
            .streams
            .get(&(tenant_id.to_string(), producer_id.to_string()))
            .map_or(0, |stream| stream.results.len())
    }

    /// 查询内存中某生产者流指定已封代次的封口记录（与 `dbproxy_producer_sealed_epochs` 同构）。
    /// Queries the recorded sealed epoch entry for a producer stream in memory.
    pub async fn get_producer_sealed_epoch(
        &self,
        tenant_id: &str,
        producer_id: &str,
        epoch: u64,
    ) -> Result<Option<ProducerSealedEpochRecord>, BackendError> {
        Self::validate_tenant(tenant_id)?;
        validate_producer_id(producer_id)?;
        validate_positive_persisted_u64(epoch, "epoch must be in 1..=i64::MAX")?;
        let state = self.producer_state.lock().await;
        Ok(state
            .streams
            .get(&(tenant_id.to_string(), producer_id.to_string()))
            .and_then(|stream| stream.sealed_epochs.get(&epoch).cloned()))
    }

    /// 按代次升序列出内存中某生产者流的全部已封代次记录。
    /// Lists all persisted sealed epoch entries for a producer stream in ascending epoch order.
    pub async fn list_producer_sealed_epochs(
        &self,
        tenant_id: &str,
        producer_id: &str,
    ) -> Result<Vec<ProducerSealedEpochRecord>, BackendError> {
        Self::validate_tenant(tenant_id)?;
        validate_producer_id(producer_id)?;
        let state = self.producer_state.lock().await;
        Ok(state
            .streams
            .get(&(tenant_id.to_string(), producer_id.to_string()))
            .map(|stream| stream.sealed_epochs.values().cloned().collect())
            .unwrap_or_default())
    }

    /// 导出内存后端的快照与水位线持久状态，用于重建新实例模拟进程重启。
    /// Exports snapshot and producer watermark state to simulate a process restart.
    pub async fn snapshot_durable_state(&self) -> MemoryDurableSnapshot {
        let lease_snapshot = self.lease_store.snapshot().await;
        let producer_state = self.producer_state.lock().await;
        let mut snapshots = Vec::new();
        for shard in &self.data_shards {
            let guard = shard.lock().await;
            snapshots.extend(guard.snapshots.iter().map(|(k, v)| (k.clone(), v.clone())));
        }
        let producer_operation_claims: Vec<String> = producer_state
            .streams
            .values()
            .flat_map(|s| s.results.values().map(|r| r.operation_id.clone()))
            .collect();
        MemoryDurableSnapshot {
            snapshots,
            producer_state: producer_state.clone(),
            producer_operation_claims,
            producer_watermark_enabled: self.producer_watermark_enabled,
            producer_purge_enabled: self.is_producer_purge_enabled(),
            producer_clock_advance_ms: self.producer_clock_advance_ms.load(Ordering::Acquire),
            lease_fencing_enabled: self.lease_fencing_enabled,
            lease_snapshot,
        }
    }

    /// 从导出的持久镜像恢复一个全新的内存后端（模拟服务重启后保留流元数据与未清理回执）。
    /// Restores a fresh memory backend from a durable snapshot (simulating server restart).
    pub async fn restore_from_durable_state(
        shards: usize,
        snapshot: MemoryDurableSnapshot,
    ) -> Result<Self, BackendError> {
        let mut backend =
            Self::with_producer_watermark_enabled(shards, snapshot.producer_watermark_enabled)?;
        backend.lease_fencing_enabled = snapshot.lease_fencing_enabled;
        backend.lease_store = Arc::new(MemoryLeaseStore::restore(snapshot.lease_snapshot));
        backend.set_producer_purge_enabled(snapshot.producer_purge_enabled);
        backend
            .producer_clock_advance_ms
            .store(snapshot.producer_clock_advance_ms, Ordering::Release);
        for (key, envelope) in snapshot.snapshots {
            let index = backend.data_index(&key);
            backend.data_shards[index]
                .lock()
                .await
                .snapshots
                .insert(key, envelope);
        }
        for op_id in snapshot.producer_operation_claims {
            let index = backend.receipt_index(&op_id);
            backend.receipt_shards[index]
                .lock()
                .await
                .operation_kinds
                .insert(op_id, "multi");
        }
        *backend.producer_state.lock().await = snapshot.producer_state;
        Ok(backend)
    }

    fn hash_index<T: Hash + ?Sized>(value: &T, count: usize) -> usize {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        (hasher.finish() as usize) % count
    }

    fn data_index(&self, record: &RecordKey) -> usize {
        Self::hash_index(record, self.data_shards.len())
    }

    fn receipt_index(&self, operation_id: &str) -> usize {
        Self::hash_index(operation_id, self.receipt_shards.len())
    }

    fn trade_index(&self, trade_id: &str) -> usize {
        Self::hash_index(trade_id, self.trade_shards.len())
    }

    async fn lock_data_shards(
        &self,
        writes: &[TransactionalRecordWrite],
    ) -> Vec<(usize, OwnedMutexGuard<MemoryShard>)> {
        let mut indices = writes
            .iter()
            .map(|write| self.data_index(&write.record))
            .collect::<Vec<_>>();
        indices.sort_unstable();
        indices.dedup();
        let mut guards = Vec::with_capacity(indices.len());
        for index in indices {
            guards.push((
                index,
                Arc::clone(&self.data_shards[index]).lock_owned().await,
            ));
        }
        guards
    }

    fn normalize_multi(
        mut request: MultiRecordTransactionalWrite,
    ) -> Result<MultiRecordTransactionalWrite, StoreError> {
        request.validate_persisted()?;
        request.writes.sort_by(|left, right| {
            left.record
                .namespace
                .cmp(&right.record.namespace)
                .then_with(|| left.record.key.cmp(&right.record.key))
        });
        for pair in request.writes.windows(2) {
            if pair[0].record == pair[1].record {
                return Err(StoreError::DuplicateTransactionRecord {
                    record: pair[0].record.clone(),
                });
            }
        }
        Ok(request)
    }

    fn claim_operation(
        receipts: &mut ReceiptShard,
        operation_id: &str,
        kind: &'static str,
    ) -> Result<(), StoreError> {
        if receipts.retired_multi_operations.contains(operation_id) {
            return Err(StoreError::OperationExpired {
                operation_id: operation_id.to_string(),
            });
        }
        match receipts.operation_kinds.get(operation_id) {
            Some(existing) if *existing != kind => Err(StoreError::OperationIdConflict {
                operation_id: operation_id.to_string(),
            }),
            Some(_) => Ok(()),
            None => Ok(()),
        }
    }

    fn require_producer_watermark_enabled(&self) -> Result<(), BackendError> {
        if !self.producer_watermark_enabled {
            return Err(BackendError::UnsupportedCapability(
                PRODUCER_WATERMARK_CAPABILITY,
            ));
        }
        Ok(())
    }

    fn validate_tenant(tenant_id: &str) -> Result<(), BackendError> {
        validate_persisted_text(
            tenant_id,
            StoreError::InvalidField("tenant_id is empty"),
            "tenant_id contains NUL",
        )?;
        Ok(())
    }
}

#[async_trait]
impl LeaseRequestPurger for MemoryBackend {
    async fn purge_expired_lease_requests(
        &self,
        cutoff_ms: u64,
        batch_size: u64,
    ) -> Result<u64, BackendError> {
        Self::purge_expired_lease_requests(self, cutoff_ms, batch_size).await
    }

    fn current_unix_ms(&self) -> u64 {
        self.lease_store.now_unix_ms()
    }
}

#[async_trait]
impl DbProxyBackend for MemoryBackend {
    async fn load(&self, record: &RecordKey) -> Result<Option<SnapshotEnvelope>, BackendError> {
        let shard = self.data_shards[self.data_index(record)].lock().await;
        Ok(shard.snapshots.get(record).cloned())
    }

    async fn load_multi(
        &self,
        records: &[RecordKey],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, BackendError> {
        let mut indices = records
            .iter()
            .map(|record| self.data_index(record))
            .collect::<Vec<_>>();
        indices.sort_unstable();
        indices.dedup();
        let mut shards = Vec::with_capacity(indices.len());
        for index in indices {
            shards.push((
                index,
                Arc::clone(&self.data_shards[index]).lock_owned().await,
            ));
        }
        Ok(records
            .iter()
            .map(|record| {
                let index = self.data_index(record);
                shards
                    .iter()
                    .find(|(candidate, _)| *candidate == index)
                    .expect("locked data shard missing")
                    .1
                    .snapshots
                    .get(record)
                    .cloned()
            })
            .collect())
    }

    async fn save(&self, request: SnapshotWrite) -> Result<SnapshotWriteOutcome, BackendError> {
        self.save_with_lease_fences("", request, &[]).await
    }

    async fn save_with_lease_fences(
        &self,
        tenant_id: &str,
        request: SnapshotWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<SnapshotWriteOutcome, BackendError> {
        request.validate_persisted()?;
        let _lease_guard = if !lease_fences.is_empty() {
            require_lease_fencing_enabled(self.lease_fencing_enabled)?;
            Self::validate_tenant(tenant_id)?;
            let normalized = normalize_write_fences(lease_fences)?;
            let guard = self.lease_store.lock_state().await;
            guard.verify_fences(
                tenant_id,
                &normalized,
                self.lease_store.is_writable(),
                self.lease_store.now_unix_ms(),
            )?;
            Some(guard)
        } else {
            None
        };
        let receipt_index = self.receipt_index(&request.request_id);
        let mut receipts = self.receipt_shards[receipt_index].lock().await;
        let fingerprint = SnapshotFingerprint::from_request(&request);
        if let Some(receipt) = receipts.snapshots.get(&request.request_id) {
            if receipt.record != request.record || receipt.fingerprint != fingerprint {
                return Err(StoreError::IdempotencyConflict {
                    request_id: request.request_id,
                }
                .into());
            }
            return Ok(SnapshotWriteOutcome::Duplicate {
                revision: receipt.revision,
            });
        }

        let mut data = self.data_shards[self.data_index(&request.record)]
            .lock()
            .await;
        let actual = data
            .snapshots
            .get(&request.record)
            .map(|snapshot| snapshot.revision)
            .unwrap_or(Revision::ZERO);
        if request
            .expected_revision
            .is_some_and(|expected| expected != actual)
        {
            return Err(StoreError::RevisionConflict {
                record: request.record,
                expected: request.expected_revision,
                actual,
            }
            .into());
        }
        let revision =
            Revision(
                actual
                    .0
                    .checked_add(1)
                    .ok_or_else(|| StoreError::RevisionExhausted {
                        record: request.record.clone(),
                    })?,
            );
        data.snapshots.insert(
            request.record.clone(),
            SnapshotEnvelope {
                record: request.record.clone(),
                schema: request.schema,
                schema_version: request.schema_version,
                revision,
                payload: request.payload,
                updated_at_unix_ms: request.updated_at_unix_ms,
            },
        );
        receipts.snapshots.insert(
            request.request_id,
            SnapshotReceipt {
                record: request.record,
                fingerprint,
                revision,
            },
        );
        Ok(SnapshotWriteOutcome::Applied { revision })
    }

    async fn save_multi_with_lease_fences(
        &self,
        tenant_id: &str,
        requests: Vec<SnapshotWrite>,
        batch_fences: &[LeaseFenceToken],
        per_item_fences: &[Vec<LeaseFenceToken>],
    ) -> Result<Vec<Result<SnapshotWriteOutcome, BackendError>>, BackendError> {
        if !per_item_fences.is_empty() && per_item_fences.len() != requests.len() {
            return Err(BackendError::InvalidConfig(
                "per-item lease fences length does not match requests",
            ));
        }
        let has_any_fences =
            !batch_fences.is_empty() || per_item_fences.iter().any(|items| !items.is_empty());
        if !has_any_fences {
            return self.save_multi(requests).await;
        }
        require_lease_fencing_enabled(self.lease_fencing_enabled)?;
        Self::validate_tenant(tenant_id)?;
        let normalized_batch = normalize_write_fences(batch_fences)?;
        let lease_guard = self.lease_store.lock_state().await;
        let now_unix_ms = self.lease_store.now_unix_ms();
        let writable = self.lease_store.is_writable();
        lease_guard.ensure_authority_writable(tenant_id, writable)?;
        if !normalized_batch.is_empty() {
            lease_guard.verify_fences(tenant_id, &normalized_batch, writable, now_unix_ms)?;
        }
        let mut outcomes = Vec::with_capacity(requests.len());
        for (index, request) in requests.into_iter().enumerate() {
            if let Some(item_fences) = per_item_fences.get(index)
                && !item_fences.is_empty()
            {
                let normalized_item = match normalize_lease_fences(item_fences) {
                    Ok(tokens) => tokens,
                    Err(error) => {
                        outcomes.push(Err(BackendError::from(error)));
                        continue;
                    }
                };
                if let Err(error) =
                    lease_guard.verify_fences(tenant_id, &normalized_item, writable, now_unix_ms)
                {
                    outcomes.push(Err(BackendError::from(error)));
                    continue;
                }
            }
            outcomes.push(self.save(request).await);
        }
        Ok(outcomes)
    }

    async fn enqueue_snapshot(&self, request: SnapshotWrite) -> Result<(), BackendError> {
        if request.expected_revision.is_some() {
            return Err(StoreError::QueuedSnapshotRequiresUnconditionalWrite {
                record: request.record,
            }
            .into());
        }
        self.save(request).await?;
        Ok(())
    }

    async fn apply_transaction(
        &self,
        request: TransactionalWrite,
    ) -> Result<TransactionalWriteOutcome, BackendError> {
        self.apply_transaction_with_lease_fences("", request, &[])
            .await
    }

    async fn apply_transaction_with_lease_fences(
        &self,
        tenant_id: &str,
        request: TransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<TransactionalWriteOutcome, BackendError> {
        request.validate_persisted()?;
        reject_reserved_producer_operation_id(&request.operation_id)?;
        let _lease_guard = if !lease_fences.is_empty() {
            require_lease_fencing_enabled(self.lease_fencing_enabled)?;
            Self::validate_tenant(tenant_id)?;
            let normalized = normalize_write_fences(lease_fences)?;
            let guard = self.lease_store.lock_state().await;
            guard.verify_fences(
                tenant_id,
                &normalized,
                self.lease_store.is_writable(),
                self.lease_store.now_unix_ms(),
            )?;
            Some(guard)
        } else {
            None
        };
        let receipt_index = self.receipt_index(&request.operation_id);
        let mut receipts = self.receipt_shards[receipt_index].lock().await;
        Self::claim_operation(&mut receipts, &request.operation_id, "single")?;
        let fingerprint = TransactionFingerprint::from_request(&request);
        if let Some(receipt) = receipts.transactions.get(&request.operation_id) {
            if receipt.fingerprint != fingerprint {
                return Err(StoreError::OperationIdConflict {
                    operation_id: request.operation_id,
                }
                .into());
            }
            return Ok(TransactionalWriteOutcome::Duplicate {
                new_revision: receipt.new_revision,
                result: receipt.result.clone(),
            });
        }

        let mut data = self.data_shards[self.data_index(&request.record)]
            .lock()
            .await;
        let actual = data
            .snapshots
            .get(&request.record)
            .map(|snapshot| snapshot.revision)
            .unwrap_or(Revision::ZERO);
        if actual != request.expected_revision {
            return Err(StoreError::RevisionConflict {
                record: request.record,
                expected: Some(request.expected_revision),
                actual,
            }
            .into());
        }
        let new_revision =
            Revision(
                actual
                    .0
                    .checked_add(1)
                    .ok_or_else(|| StoreError::RevisionExhausted {
                        record: request.record.clone(),
                    })?,
            );
        let result = request.result.clone();
        data.snapshots.insert(
            request.record.clone(),
            SnapshotEnvelope {
                record: request.record.clone(),
                schema: request.schema,
                schema_version: request.schema_version,
                revision: new_revision,
                payload: request.payload,
                updated_at_unix_ms: request.updated_at_unix_ms,
            },
        );
        receipts
            .operation_kinds
            .insert(request.operation_id.clone(), "single");
        receipts.transactions.insert(
            request.operation_id,
            StoredTransactionReceipt {
                fingerprint,
                new_revision,
                result: result.clone(),
            },
        );
        Ok(TransactionalWriteOutcome::Applied {
            new_revision,
            result,
        })
    }

    async fn load_transaction(
        &self,
        operation_id: &str,
        record: &RecordKey,
    ) -> Result<Option<TransactionReceipt>, BackendError> {
        tiangz_dbproxy_core::validate_persisted_text(
            operation_id,
            StoreError::EmptyOperationId,
            "operation_id contains NUL",
        )?;
        reject_reserved_producer_operation_id(operation_id)?;
        record.validate()?;
        let receipts = self.receipt_shards[self.receipt_index(operation_id)]
            .lock()
            .await;
        let Some(receipt) = receipts.transactions.get(operation_id) else {
            return Ok(None);
        };
        if &receipt.fingerprint.record != record {
            return Err(StoreError::OperationIdConflict {
                operation_id: operation_id.to_string(),
            }
            .into());
        }
        Ok(Some(TransactionReceipt {
            operation_id: operation_id.to_string(),
            record: record.clone(),
            new_revision: receipt.new_revision,
            result: receipt.result.clone(),
        }))
    }

    async fn apply_multi_transaction(
        &self,
        request: MultiRecordTransactionalWrite,
    ) -> Result<MultiRecordTransactionalWriteOutcome, BackendError> {
        self.commit_records(request, CommitEffects::default()).await
    }

    async fn apply_multi_transaction_with_lease_fences(
        &self,
        tenant_id: &str,
        request: MultiRecordTransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<MultiRecordTransactionalWriteOutcome, BackendError> {
        self.commit_records_with_lease_fences(
            tenant_id,
            request,
            CommitEffects::default(),
            lease_fences,
        )
        .await
    }

    async fn commit_records(
        &self,
        request: MultiRecordTransactionalWrite,
        effects: CommitEffects,
    ) -> Result<MultiRecordTransactionalWriteOutcome, BackendError> {
        self.commit_records_with_lease_fences("", request, effects, &[])
            .await
    }

    async fn commit_records_with_lease_fences(
        &self,
        tenant_id: &str,
        request: MultiRecordTransactionalWrite,
        effects: CommitEffects,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<MultiRecordTransactionalWriteOutcome, BackendError> {
        let effects = effects.normalize()?;
        effects.validate_persisted()?;
        let request = Self::normalize_multi(request)?;
        reject_reserved_producer_operation_id(&request.operation_id)?;
        let _lease_guard = if !lease_fences.is_empty() {
            require_lease_fencing_enabled(self.lease_fencing_enabled)?;
            Self::validate_tenant(tenant_id)?;
            let normalized = normalize_write_fences(lease_fences)?;
            let guard = self.lease_store.lock_state().await;
            guard.verify_fences(
                tenant_id,
                &normalized,
                self.lease_store.is_writable(),
                self.lease_store.now_unix_ms(),
            )?;
            Some(guard)
        } else {
            None
        };
        let receipt_index = self.receipt_index(&request.operation_id);
        let mut receipts = self.receipt_shards[receipt_index].lock().await;
        Self::claim_operation(&mut receipts, &request.operation_id, "multi")?;
        let fingerprint = MultiTransactionFingerprint::from_request(&request);
        if let Some(receipt) = receipts.multi_transactions.get(&request.operation_id) {
            if receipt.fingerprint != fingerprint || receipt.effects != effects {
                return Err(StoreError::OperationIdConflict {
                    operation_id: request.operation_id,
                }
                .into());
            }
            return Ok(MultiRecordTransactionalWriteOutcome::Duplicate {
                records: receipt.records.clone(),
                result: receipt.result.clone(),
            });
        }

        let mut identifiers = if effects.is_empty() {
            None
        } else {
            Some(self.trade_identifiers.lock().await)
        };
        if let Some(ids) = &identifiers {
            for append in &effects.appends {
                if ids.appends.contains_key(&append.record) {
                    return Err(StoreError::AppendRecordConflict {
                        record: append.record.clone(),
                    }
                    .into());
                }
            }
            for event in &effects.outbox_events {
                if ids.outbox_event_ids.contains(&event.event_id) {
                    return Err(StoreError::OutboxEventConflict {
                        event_id: event.event_id.clone(),
                    }
                    .into());
                }
            }
        }
        let mut data = self.lock_data_shards(&request.writes).await;
        let mut committed = Vec::with_capacity(request.writes.len());
        for write in &request.writes {
            let index = self.data_index(&write.record);
            let shard = &data
                .iter()
                .find(|(candidate, _)| *candidate == index)
                .expect("locked data shard missing")
                .1;
            let actual = shard
                .snapshots
                .get(&write.record)
                .map(|snapshot| snapshot.revision)
                .unwrap_or(Revision::ZERO);
            if actual != write.expected_revision {
                return Err(StoreError::RevisionConflict {
                    record: write.record.clone(),
                    expected: Some(write.expected_revision),
                    actual,
                }
                .into());
            }
            let new_revision =
                Revision(
                    actual
                        .0
                        .checked_add(1)
                        .ok_or_else(|| StoreError::RevisionExhausted {
                            record: write.record.clone(),
                        })?,
                );
            committed.push(TransactionRecordReceipt {
                record: write.record.clone(),
                new_revision,
            });
        }
        for (write, receipt) in request.writes.iter().zip(&committed) {
            let index = self.data_index(&write.record);
            let shard = &mut data
                .iter_mut()
                .find(|(candidate, _)| *candidate == index)
                .expect("locked data shard missing")
                .1;
            shard.snapshots.insert(
                write.record.clone(),
                SnapshotEnvelope {
                    record: write.record.clone(),
                    schema: write.schema.clone(),
                    schema_version: write.schema_version,
                    revision: receipt.new_revision,
                    payload: write.payload.clone(),
                    updated_at_unix_ms: write.updated_at_unix_ms,
                },
            );
        }
        receipts
            .operation_kinds
            .insert(request.operation_id.clone(), "multi");
        if let Some(ids) = &mut identifiers {
            for append in &effects.appends {
                ids.appends.insert(append.record.clone(), append.clone());
            }
            for event in &effects.outbox_events {
                ids.outbox_event_ids.insert(event.event_id.clone());
            }
        }
        receipts.multi_transactions.insert(
            request.operation_id,
            StoredMultiTransactionReceipt {
                effects,
                fingerprint,
                records: committed.clone(),
                result: request.result.clone(),
            },
        );
        Ok(MultiRecordTransactionalWriteOutcome::Applied {
            records: committed,
            result: request.result,
        })
    }

    async fn load_multi_transaction(
        &self,
        operation_id: &str,
        records: &[RecordKey],
    ) -> Result<Option<MultiRecordTransactionReceipt>, BackendError> {
        tiangz_dbproxy_core::validate_persisted_text(
            operation_id,
            StoreError::EmptyOperationId,
            "operation_id contains NUL",
        )?;
        reject_reserved_producer_operation_id(operation_id)?;
        for record in records {
            record.validate()?;
        }
        let mut expected = records.to_vec();
        expected.sort_by(|left, right| {
            left.namespace
                .cmp(&right.namespace)
                .then_with(|| left.key.cmp(&right.key))
        });
        let receipts = self.receipt_shards[self.receipt_index(operation_id)]
            .lock()
            .await;
        if receipts.retired_multi_operations.contains(operation_id) {
            return Err(StoreError::OperationExpired {
                operation_id: operation_id.to_string(),
            }
            .into());
        }
        let Some(receipt) = receipts.multi_transactions.get(operation_id) else {
            return Ok(None);
        };
        let actual = receipt
            .records
            .iter()
            .map(|record| record.record.clone())
            .collect::<Vec<_>>();
        if actual != expected {
            return Err(StoreError::OperationIdConflict {
                operation_id: operation_id.to_string(),
            }
            .into());
        }
        Ok(Some(MultiRecordTransactionReceipt {
            operation_id: operation_id.to_string(),
            records: receipt.records.clone(),
            result: receipt.result.clone(),
        }))
    }

    async fn load_trade(&self, trade_id: &str) -> Result<Option<TradeEnvelope>, BackendError> {
        tiangz_dbproxy_core::validate_persisted_text(
            trade_id,
            StoreError::EmptyTradeId,
            "trade_id contains NUL",
        )?;
        let shard = self.trade_shards[self.trade_index(trade_id)].lock().await;
        Ok(shard.trades.get(trade_id).cloned())
    }

    async fn apply_trade_transaction(
        &self,
        request: TradeTransaction,
    ) -> Result<TradeTransactionOutcome, BackendError> {
        let request = normalize_trade_transaction(request)?;
        reject_reserved_producer_operation_id(&request.operation_id)?;
        let receipt_index = self.receipt_index(&request.operation_id);
        let mut receipts = self.receipt_shards[receipt_index].lock().await;
        Self::claim_operation(&mut receipts, &request.operation_id, "trade")?;
        if let Some(stored) = receipts.trade_transactions.get(&request.operation_id) {
            if stored.request != request {
                return Err(StoreError::OperationIdConflict {
                    operation_id: request.operation_id,
                }
                .into());
            }
            return Ok(TradeTransactionOutcome::Duplicate(stored.receipt.clone()));
        }

        // PostgreSQL gives posting_id and event_id global primary keys. Keep the volatile backend
        // behavior identical even when two trades hash to different trade shards.
        let mut identifiers = self.trade_identifiers.lock().await;
        let trade_index = self.trade_index(&request.transition.trade_id);
        let mut trades = self.trade_shards[trade_index].lock().await;
        let current = trades.trades.get(&request.transition.trade_id);
        let actual_version = current.map_or(Revision::ZERO, |trade| trade.version);
        let actual_state = current.map(|trade| trade.state);
        if actual_version != request.transition.expected_version {
            return Err(StoreError::TradeVersionConflict {
                trade_id: request.transition.trade_id,
                expected: request.transition.expected_version,
                actual: actual_version,
            }
            .into());
        }
        if actual_state != request.transition.expected_state {
            return Err(StoreError::TradeStateConflict {
                trade_id: request.transition.trade_id,
                expected: request.transition.expected_state,
                actual: actual_state,
            }
            .into());
        }
        for posting in &request.ledger_postings {
            if identifiers.ledger_posting_ids.contains(&posting.posting_id) {
                return Err(StoreError::LedgerPostingConflict {
                    posting_id: posting.posting_id.clone(),
                }
                .into());
            }
        }
        for event in &request.outbox_events {
            if identifiers.outbox_event_ids.contains(&event.event_id) {
                return Err(StoreError::OutboxEventConflict {
                    event_id: event.event_id.clone(),
                }
                .into());
            }
        }

        let mut data = self.lock_data_shards(&request.writes).await;
        let mut committed = Vec::with_capacity(request.writes.len());
        for write in &request.writes {
            let index = self.data_index(&write.record);
            let shard = &data
                .iter()
                .find(|(candidate, _)| *candidate == index)
                .expect("locked data shard missing")
                .1;
            let actual = shard
                .snapshots
                .get(&write.record)
                .map_or(Revision::ZERO, |snapshot| snapshot.revision);
            if actual != write.expected_revision {
                return Err(StoreError::RevisionConflict {
                    record: write.record.clone(),
                    expected: Some(write.expected_revision),
                    actual,
                }
                .into());
            }
            committed.push(TransactionRecordReceipt {
                record: write.record.clone(),
                new_revision: Revision(actual.0.checked_add(1).ok_or_else(|| {
                    StoreError::RevisionExhausted {
                        record: write.record.clone(),
                    }
                })?),
            });
        }
        let new_trade_version = Revision(actual_version.0.checked_add(1).ok_or_else(|| {
            StoreError::TradeVersionExhausted {
                trade_id: request.transition.trade_id.clone(),
            }
        })?);

        for (write, receipt) in request.writes.iter().zip(&committed) {
            let index = self.data_index(&write.record);
            let shard = &mut data
                .iter_mut()
                .find(|(candidate, _)| *candidate == index)
                .expect("locked data shard missing")
                .1;
            shard.snapshots.insert(
                write.record.clone(),
                SnapshotEnvelope {
                    record: write.record.clone(),
                    schema: write.schema.clone(),
                    schema_version: write.schema_version,
                    revision: receipt.new_revision,
                    payload: write.payload.clone(),
                    updated_at_unix_ms: write.updated_at_unix_ms,
                },
            );
        }
        trades.trades.insert(
            request.transition.trade_id.clone(),
            TradeEnvelope {
                trade_id: request.transition.trade_id.clone(),
                version: new_trade_version,
                state: request.transition.next_state,
                payload: request.transition.payload.clone(),
                updated_at_unix_ms: request.transition.updated_at_unix_ms,
            },
        );
        identifiers.ledger_posting_ids.extend(
            request
                .ledger_postings
                .iter()
                .map(|posting| posting.posting_id.clone()),
        );
        identifiers.outbox_event_ids.extend(
            request
                .outbox_events
                .iter()
                .map(|event| event.event_id.clone()),
        );
        let receipt = TradeReceipt {
            operation_id: request.operation_id.clone(),
            trade_id: request.transition.trade_id.clone(),
            new_trade_version,
            state: request.transition.next_state,
            records: committed,
            ledger_posting_ids: request
                .ledger_postings
                .iter()
                .map(|posting| posting.posting_id.clone())
                .collect(),
            outbox_event_ids: request
                .outbox_events
                .iter()
                .map(|event| event.event_id.clone())
                .collect(),
            result: request.result.clone(),
        };
        receipts
            .operation_kinds
            .insert(request.operation_id.clone(), "trade");
        receipts.trade_transactions.insert(
            request.operation_id.clone(),
            StoredTradeTransactionReceipt {
                request,
                receipt: receipt.clone(),
            },
        );
        Ok(TradeTransactionOutcome::Applied(receipt))
    }

    async fn load_trade_transaction(
        &self,
        operation_id: &str,
        trade_id: &str,
    ) -> Result<Option<TradeReceipt>, BackendError> {
        tiangz_dbproxy_core::validate_persisted_text(
            operation_id,
            StoreError::EmptyOperationId,
            "operation_id contains NUL",
        )?;
        reject_reserved_producer_operation_id(operation_id)?;
        tiangz_dbproxy_core::validate_persisted_text(
            trade_id,
            StoreError::EmptyTradeId,
            "trade_id contains NUL",
        )?;
        let receipts = self.receipt_shards[self.receipt_index(operation_id)]
            .lock()
            .await;
        let Some(stored) = receipts.trade_transactions.get(operation_id) else {
            return Ok(None);
        };
        if stored.receipt.trade_id != trade_id {
            return Err(StoreError::OperationIdConflict {
                operation_id: operation_id.to_string(),
            }
            .into());
        }
        Ok(Some(stored.receipt.clone()))
    }

    fn supports_producer_watermark(&self) -> bool {
        self.producer_watermark_enabled
    }

    async fn open_producer_stream(
        &self,
        tenant_id: &str,
        request: OpenProducerStreamRequest,
    ) -> Result<ProducerStreamState, BackendError> {
        self.require_producer_watermark_enabled()?;
        Self::validate_tenant(tenant_id)?;
        request.validate_persisted()?;
        let mut state = self.producer_state.lock().await;
        let authority_era = state.authority_era(tenant_id);
        // 省略 stream_era 按 1 判定：未旋转（== 1）保持向后兼容；旋转后（>= 2）在任何插入或修改前拒绝省略或过期代次。
        // Treat omitted stream_era as 1: backward-compatible when unrotated (== 1); once rotated (>= 2),
        // reject every omitted or mismatched open before inserting or mutating any stream state.
        let effective_era = request.stream_era.unwrap_or(1);
        if effective_era != authority_era {
            return Err(StoreError::ProducerStreamEraStale {
                producer_id: request.producer_id,
                expected: effective_era,
                actual: authority_era,
            }
            .into());
        }
        state.authorities.entry(tenant_id.to_string()).or_default();
        let key = (tenant_id.to_string(), request.producer_id.clone());
        let stream = state
            .streams
            .entry(key)
            .or_insert_with(|| MemoryProducerStream {
                stream_era: authority_era,
                owner_epoch: request.owner_epoch,
                active_epoch: 1,
                retired_through: 0,
                observed_retired_through: 0,
                sealed_max_epoch: 0,
                sealed_last_seq: 0,
                max_unacked_window: request
                    .max_unacked_window
                    .unwrap_or(DEFAULT_MAX_UNACKED_WINDOW),
                enforcement_mode: request
                    .enforcement_mode
                    .unwrap_or(ProducerEnforcementMode::Enforce),
                sealed_epochs: BTreeMap::new(),
                results: BTreeMap::new(),
            });
        if request.owner_epoch < stream.owner_epoch {
            return Err(StoreError::ProducerOwnerEpochStale {
                producer_id: request.producer_id,
                expected: request.owner_epoch,
                actual: stream.owner_epoch,
            }
            .into());
        }
        let target_mode = request.enforcement_mode.unwrap_or(stream.enforcement_mode);
        if target_mode == ProducerEnforcementMode::ObserveOnly
            && (stream.retired_through > 0 || stream.sealed_max_epoch > 0)
        {
            return Err(StoreError::ProducerEnforcementDowngrade {
                producer_id: request.producer_id,
                retired_through: stream.retired_through,
                sealed_max_epoch: stream.sealed_max_epoch,
            }
            .into());
        }
        let target_window = validate_max_unacked_window(
            request
                .max_unacked_window
                .unwrap_or(stream.max_unacked_window),
        )?;
        if stream.active_epoch <= stream.sealed_max_epoch {
            let next_epoch = stream
                .sealed_max_epoch
                .checked_add(1)
                .ok_or(StoreError::InvalidField("active_epoch overflow"))?;
            tiangz_dbproxy_core::validate_positive_persisted_u64(next_epoch, "active_epoch")?;
            stream.active_epoch = next_epoch;
            stream.retired_through = 0;
            stream.observed_retired_through = 0;
        } else if stream.enforcement_mode == ProducerEnforcementMode::ObserveOnly
            && target_mode == ProducerEnforcementMode::Enforce
            && stream.observed_retired_through > stream.retired_through
        {
            for seq in (stream.retired_through + 1)..=stream.observed_retired_through {
                if !stream.results.contains_key(&(stream.active_epoch, seq)) {
                    return Err(StoreError::ProducerWatermarkGap {
                        producer_id: request.producer_id,
                        epoch: stream.active_epoch,
                        first_missing_seq: seq,
                        requested_w: stream.observed_retired_through,
                    }
                    .into());
                }
            }
            stream.retired_through = stream.observed_retired_through;
        }
        stream.stream_era = authority_era;
        stream.owner_epoch = request.owner_epoch;
        stream.max_unacked_window = target_window;
        stream.enforcement_mode = target_mode;
        let highest_recorded_seq = stream
            .results
            .range((stream.active_epoch, 1)..=(stream.active_epoch, u64::MAX))
            .next_back()
            .map_or(0, |((_, seq), _)| *seq)
            .max(stream.retired_through);
        Ok(ProducerStreamState {
            producer_id: request.producer_id,
            owner_epoch: stream.owner_epoch,
            active_epoch: stream.active_epoch,
            retired_through: stream.retired_through,
            observed_retired_through: stream.observed_retired_through,
            sealed_max_epoch: stream.sealed_max_epoch,
            max_unacked_window: stream.max_unacked_window,
            enforcement_mode: stream.enforcement_mode,
            highest_recorded_seq,
            stream_era: stream.stream_era,
        })
    }

    async fn write_producer_multi_transaction(
        &self,
        tenant_id: &str,
        request: ProducerMultiTransactionalWrite,
    ) -> Result<(ProducerMultiTransactionOutcome, ProducerStreamObservation), BackendError> {
        self.write_producer_multi_transaction_with_lease_fences(tenant_id, request, &[])
            .await
    }

    async fn write_producer_multi_transaction_with_lease_fences(
        &self,
        tenant_id: &str,
        request: ProducerMultiTransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<(ProducerMultiTransactionOutcome, ProducerStreamObservation), BackendError> {
        self.require_producer_watermark_enabled()?;
        Self::validate_tenant(tenant_id)?;
        let normalized_writes = request.validate_persisted()?;
        let operation_id = request.operation_id()?;
        // 固定全局锁序：先锁租约权威，再锁流元数据、操作号占位分片，最后按序锁业务数据分片。
        let _lease_guard = if !lease_fences.is_empty() {
            require_lease_fencing_enabled(self.lease_fencing_enabled)?;
            let normalized = normalize_write_fences(lease_fences)?;
            let guard = self.lease_store.lock_state().await;
            guard.verify_fences(
                tenant_id,
                &normalized,
                self.lease_store.is_writable(),
                self.lease_store.now_unix_ms(),
            )?;
            Some(guard)
        } else {
            None
        };
        let mut state = self.producer_state.lock().await;
        let key = (tenant_id.to_string(), request.producer_id.clone());
        let stream_era = state
            .streams
            .get(&key)
            .ok_or_else(|| StoreError::ProducerStreamNotFound {
                producer_id: request.producer_id.clone(),
            })?
            .stream_era;
        state.verify_writer_era(
            tenant_id,
            &request.producer_id,
            stream_era,
            request.stream_era,
        )?;
        let stream = state
            .streams
            .get_mut(&key)
            .expect("stream existence checked above");
        if request.owner_epoch != stream.owner_epoch {
            return Err(StoreError::ProducerOwnerEpochStale {
                producer_id: request.producer_id,
                expected: request.owner_epoch,
                actual: stream.owner_epoch,
            }
            .into());
        }
        if request.epoch <= stream.sealed_max_epoch {
            return Err(StoreError::OperationExpired { operation_id }.into());
        }
        if request.epoch > stream.active_epoch {
            return Err(StoreError::ProducerEpochNotAllocated {
                producer_id: request.producer_id,
                epoch: request.epoch,
                active_epoch: stream.active_epoch,
            }
            .into());
        }
        if request.seq <= stream.retired_through {
            return Err(StoreError::OperationExpired { operation_id }.into());
        }
        let observation = ProducerStreamObservation {
            observed_expired_prediction: stream.enforcement_mode
                == ProducerEnforcementMode::ObserveOnly
                && request.seq <= stream.observed_retired_through,
        };
        if let Some(existing) = stream.results.get(&(request.epoch, request.seq)) {
            return match &existing.outcome {
                ProducerStreamResultOutcome::Skipped { reason } => Ok((
                    ProducerMultiTransactionOutcome::Skipped {
                        operation_id,
                        reason: reason.clone(),
                    },
                    observation,
                )),
                ProducerStreamResultOutcome::Applied { records, result } => {
                    if existing.op_kind != PRODUCER_MULTI_TRANSACTION_OP_KIND
                        || existing.request_digest != request.request_digest
                    {
                        return Err(StoreError::OperationIdConflict { operation_id }.into());
                    }
                    Ok((
                        ProducerMultiTransactionOutcome::Duplicate {
                            operation_id,
                            records: records.clone(),
                            result: result.clone(),
                        },
                        observation,
                    ))
                }
            };
        }
        let window_base = stream.effective_window_watermark();
        let window_limit = window_base.saturating_add(stream.max_unacked_window);
        if request.seq > window_limit {
            return Err(StoreError::ProducerWindowExceeded {
                producer_id: request.producer_id,
                epoch: request.epoch,
                seq: request.seq,
                retired_through: window_base,
                max_unacked_window: stream.max_unacked_window,
            }
            .into());
        }

        let receipt_index = self.receipt_index(&operation_id);
        let mut receipts = self.receipt_shards[receipt_index].lock().await;
        Self::claim_operation(&mut receipts, &operation_id, "multi")?;
        let mut data = self.lock_data_shards(&normalized_writes).await;
        let mut committed = Vec::with_capacity(normalized_writes.len());
        for write in &normalized_writes {
            let index = self.data_index(&write.record);
            let shard = &data
                .iter()
                .find(|(candidate, _)| *candidate == index)
                .expect("locked data shard missing")
                .1;
            let actual = shard
                .snapshots
                .get(&write.record)
                .map(|snapshot| snapshot.revision)
                .unwrap_or(Revision::ZERO);
            if actual != write.expected_revision {
                return Err(StoreError::RevisionConflict {
                    record: write.record.clone(),
                    expected: Some(write.expected_revision),
                    actual,
                }
                .into());
            }
            let new_revision =
                Revision(
                    actual
                        .0
                        .checked_add(1)
                        .ok_or_else(|| StoreError::RevisionExhausted {
                            record: write.record.clone(),
                        })?,
                );
            committed.push(TransactionRecordReceipt {
                record: write.record.clone(),
                new_revision,
            });
        }
        for (write, receipt) in normalized_writes.iter().zip(&committed) {
            let index = self.data_index(&write.record);
            let shard = &mut data
                .iter_mut()
                .find(|(candidate, _)| *candidate == index)
                .expect("locked data shard missing")
                .1;
            shard.snapshots.insert(
                write.record.clone(),
                SnapshotEnvelope {
                    record: write.record.clone(),
                    schema: write.schema.clone(),
                    schema_version: write.schema_version,
                    revision: receipt.new_revision,
                    payload: write.payload.clone(),
                    updated_at_unix_ms: write.updated_at_unix_ms,
                },
            );
        }
        receipts
            .operation_kinds
            .insert(operation_id.clone(), "multi");
        stream.results.insert(
            (request.epoch, request.seq),
            MemoryProducerResult {
                operation_id: operation_id.clone(),
                op_kind: PRODUCER_MULTI_TRANSACTION_OP_KIND.to_string(),
                request_digest: request.request_digest,
                outcome: ProducerStreamResultOutcome::Applied {
                    records: committed.clone(),
                    result: request.result.clone(),
                },
                created_at: Instant::now(),
            },
        );
        Ok((
            ProducerMultiTransactionOutcome::Applied {
                operation_id,
                records: committed,
                result: request.result,
            },
            observation,
        ))
    }

    async fn get_producer_stream_result(
        &self,
        tenant_id: &str,
        request: GetProducerStreamResultRequest,
    ) -> Result<
        (
            Option<ProducerStreamResultRecord>,
            ProducerStreamObservation,
        ),
        BackendError,
    > {
        self.require_producer_watermark_enabled()?;
        Self::validate_tenant(tenant_id)?;
        request.validate_persisted()?;
        let operation_id =
            format_producer_operation_id(&request.producer_id, request.epoch, request.seq)?;
        let state = self.producer_state.lock().await;
        let authority_era = state.authority_era(tenant_id);
        let stream = state
            .streams
            .get(&(tenant_id.to_string(), request.producer_id.clone()))
            .ok_or_else(|| StoreError::ProducerStreamNotFound {
                producer_id: request.producer_id.clone(),
            })?;
        if let Some(expected_era) = request.stream_era
            && (expected_era != authority_era || expected_era != stream.stream_era)
        {
            return Err(StoreError::ProducerStreamEraStale {
                producer_id: request.producer_id,
                expected: expected_era,
                actual: authority_era,
            }
            .into());
        }
        if let Some(expected_owner) = request.owner_epoch
            && expected_owner != stream.owner_epoch
        {
            return Err(StoreError::ProducerOwnerEpochStale {
                producer_id: request.producer_id,
                expected: expected_owner,
                actual: stream.owner_epoch,
            }
            .into());
        }
        if request.epoch <= stream.sealed_max_epoch {
            return Err(StoreError::OperationExpired { operation_id }.into());
        }
        if request.epoch > stream.active_epoch {
            return Err(StoreError::ProducerEpochNotAllocated {
                producer_id: request.producer_id,
                epoch: request.epoch,
                active_epoch: stream.active_epoch,
            }
            .into());
        }
        if request.seq <= stream.retired_through {
            return Err(StoreError::OperationExpired { operation_id }.into());
        }
        let observation = ProducerStreamObservation {
            observed_expired_prediction: stream.enforcement_mode
                == ProducerEnforcementMode::ObserveOnly
                && request.seq <= stream.observed_retired_through,
        };
        let Some(existing) = stream.results.get(&(request.epoch, request.seq)) else {
            let window_base = stream.effective_window_watermark();
            let window_limit = window_base.saturating_add(stream.max_unacked_window);
            if request.seq > window_limit {
                return Err(StoreError::ProducerWindowExceeded {
                    producer_id: request.producer_id,
                    epoch: request.epoch,
                    seq: request.seq,
                    retired_through: window_base,
                    max_unacked_window: stream.max_unacked_window,
                }
                .into());
            }
            return Ok((None, observation));
        };
        Ok((
            Some(ProducerStreamResultRecord {
                operation_id: existing.operation_id.clone(),
                producer_id: request.producer_id,
                epoch: request.epoch,
                seq: request.seq,
                op_kind: existing.op_kind.clone(),
                request_digest: existing.request_digest,
                outcome: existing.outcome.clone(),
            }),
            observation,
        ))
    }

    async fn skip_producer_stream_seq(
        &self,
        tenant_id: &str,
        request: SkipProducerStreamSeqRequest,
    ) -> Result<SkipProducerSeqOutcome, BackendError> {
        self.require_producer_watermark_enabled()?;
        Self::validate_tenant(tenant_id)?;
        request.validate_persisted()?;
        let operation_id =
            format_producer_operation_id(&request.producer_id, request.epoch, request.seq)?;
        let mut state = self.producer_state.lock().await;
        let key = (tenant_id.to_string(), request.producer_id.clone());
        let stream_era = state
            .streams
            .get(&key)
            .ok_or_else(|| StoreError::ProducerStreamNotFound {
                producer_id: request.producer_id.clone(),
            })?
            .stream_era;
        state.verify_writer_era(
            tenant_id,
            &request.producer_id,
            stream_era,
            request.stream_era,
        )?;
        let stream = state
            .streams
            .get_mut(&key)
            .expect("stream existence checked above");
        if request.owner_epoch != stream.owner_epoch {
            return Err(StoreError::ProducerOwnerEpochStale {
                producer_id: request.producer_id,
                expected: request.owner_epoch,
                actual: stream.owner_epoch,
            }
            .into());
        }
        if request.epoch <= stream.sealed_max_epoch {
            return Err(StoreError::OperationExpired { operation_id }.into());
        }
        if request.epoch > stream.active_epoch {
            return Err(StoreError::ProducerEpochNotAllocated {
                producer_id: request.producer_id,
                epoch: request.epoch,
                active_epoch: stream.active_epoch,
            }
            .into());
        }
        if request.seq <= stream.retired_through {
            return Err(StoreError::OperationExpired { operation_id }.into());
        }
        if let Some(existing) = stream.results.get(&(request.epoch, request.seq)) {
            return Ok(match &existing.outcome {
                ProducerStreamResultOutcome::Applied { records, result } => {
                    SkipProducerSeqOutcome::AlreadyApplied {
                        operation_id,
                        request_digest: existing.request_digest,
                        records: records.clone(),
                        result: result.clone(),
                    }
                }
                ProducerStreamResultOutcome::Skipped { reason } => {
                    SkipProducerSeqOutcome::AlreadySkipped {
                        operation_id,
                        reason: reason.clone(),
                    }
                }
            });
        }
        let window_base = stream.effective_window_watermark();
        let window_limit = window_base.saturating_add(stream.max_unacked_window);
        if request.seq > window_limit {
            return Err(StoreError::ProducerWindowExceeded {
                producer_id: request.producer_id,
                epoch: request.epoch,
                seq: request.seq,
                retired_through: window_base,
                max_unacked_window: stream.max_unacked_window,
            }
            .into());
        }
        let receipt_index = self.receipt_index(&operation_id);
        let mut receipts = self.receipt_shards[receipt_index].lock().await;
        Self::claim_operation(&mut receipts, &operation_id, "multi")?;
        let skip_digest = compute_producer_skip_digest(&request.reason)?;
        receipts
            .operation_kinds
            .insert(operation_id.clone(), "multi");
        stream.results.insert(
            (request.epoch, request.seq),
            MemoryProducerResult {
                operation_id: operation_id.clone(),
                op_kind: PRODUCER_SKIP_OP_KIND.to_string(),
                request_digest: skip_digest,
                outcome: ProducerStreamResultOutcome::Skipped {
                    reason: request.reason.clone(),
                },
                created_at: Instant::now(),
            },
        );
        Ok(SkipProducerSeqOutcome::Skipped {
            operation_id,
            reason: request.reason,
        })
    }

    async fn advance_producer_watermark(
        &self,
        tenant_id: &str,
        request: AdvanceProducerWatermarkRequest,
    ) -> Result<ProducerWatermarkAdvanceOutcome, BackendError> {
        self.require_producer_watermark_enabled()?;
        Self::validate_tenant(tenant_id)?;
        request.validate_persisted()?;
        let mut state = self.producer_state.lock().await;
        let key = (tenant_id.to_string(), request.producer_id.clone());
        let stream_era = state
            .streams
            .get(&key)
            .ok_or_else(|| StoreError::ProducerStreamNotFound {
                producer_id: request.producer_id.clone(),
            })?
            .stream_era;
        state.verify_writer_era(
            tenant_id,
            &request.producer_id,
            stream_era,
            request.stream_era,
        )?;
        let stream = state
            .streams
            .get_mut(&key)
            .expect("stream existence checked above");
        if request.owner_epoch != stream.owner_epoch {
            return Err(StoreError::ProducerOwnerEpochStale {
                producer_id: request.producer_id,
                expected: request.owner_epoch,
                actual: stream.owner_epoch,
            }
            .into());
        }
        if request.epoch <= stream.sealed_max_epoch {
            return Err(StoreError::OperationExpired {
                operation_id: format!(
                    "{}{}:{}:advance",
                    tiangz_dbproxy_core::PRODUCER_OPERATION_ID_PREFIX,
                    request.producer_id,
                    request.epoch
                ),
            }
            .into());
        }
        if request.epoch > stream.active_epoch {
            return Err(StoreError::ProducerEpochNotAllocated {
                producer_id: request.producer_id,
                epoch: request.epoch,
                active_epoch: stream.active_epoch,
            }
            .into());
        }
        let current_w = match stream.enforcement_mode {
            ProducerEnforcementMode::Enforce => stream.retired_through,
            ProducerEnforcementMode::ObserveOnly => stream.observed_retired_through,
        };
        if (request.expected_w == current_w && request.new_w == current_w)
            || (request.expected_w < current_w && request.new_w <= current_w)
        {
            return Ok(ProducerWatermarkAdvanceOutcome {
                retired_through: stream.retired_through,
                observed_retired_through: stream.observed_retired_through,
                advanced: false,
            });
        }
        if request.expected_w != current_w {
            return Err(StoreError::ProducerWatermarkConflict {
                producer_id: request.producer_id,
                epoch: request.epoch,
                expected_w: request.expected_w,
                actual_w: current_w,
            }
            .into());
        }
        for seq in (current_w + 1)..=request.new_w {
            if !stream.results.contains_key(&(request.epoch, seq)) {
                return Err(StoreError::ProducerWatermarkGap {
                    producer_id: request.producer_id,
                    epoch: request.epoch,
                    first_missing_seq: seq,
                    requested_w: request.new_w,
                }
                .into());
            }
        }
        match stream.enforcement_mode {
            ProducerEnforcementMode::Enforce => {
                stream.retired_through = request.new_w;
                stream.observed_retired_through =
                    stream.observed_retired_through.max(request.new_w);
            }
            ProducerEnforcementMode::ObserveOnly => {
                stream.observed_retired_through = request.new_w;
            }
        }
        Ok(ProducerWatermarkAdvanceOutcome {
            retired_through: stream.retired_through,
            observed_retired_through: stream.observed_retired_through,
            advanced: true,
        })
    }

    async fn seal_producer_epoch(
        &self,
        tenant_id: &str,
        request: SealProducerEpochRequest,
    ) -> Result<ProducerEpochSealOutcome, BackendError> {
        self.require_producer_watermark_enabled()?;
        Self::validate_tenant(tenant_id)?;
        request.validate_persisted()?;
        let mut state = self.producer_state.lock().await;
        let key = (tenant_id.to_string(), request.producer_id.clone());
        let stream_era = state
            .streams
            .get(&key)
            .ok_or_else(|| StoreError::ProducerStreamNotFound {
                producer_id: request.producer_id.clone(),
            })?
            .stream_era;
        state.verify_writer_era(
            tenant_id,
            &request.producer_id,
            stream_era,
            request.stream_era,
        )?;
        let stream = state
            .streams
            .get_mut(&key)
            .expect("stream existence checked above");
        if request.owner_epoch != stream.owner_epoch {
            return Err(StoreError::ProducerOwnerEpochStale {
                producer_id: request.producer_id,
                expected: request.owner_epoch,
                actual: stream.owner_epoch,
            }
            .into());
        }
        if request.epoch <= stream.sealed_max_epoch {
            if let Some(recorded) = stream.sealed_epochs.get(&request.epoch) {
                if recorded.last_seq == request.last_seq {
                    return Ok(ProducerEpochSealOutcome {
                        sealed_max_epoch: stream.sealed_max_epoch,
                        retired_through: recorded.last_seq,
                        already_sealed: true,
                    });
                }
                return Err(StoreError::ProducerSealedEpochConflict {
                    producer_id: request.producer_id,
                    epoch: request.epoch,
                    requested_last_seq: request.last_seq,
                    sealed_last_seq: recorded.last_seq,
                }
                .into());
            }
            if request.epoch == stream.sealed_max_epoch {
                if request.last_seq == stream.sealed_last_seq {
                    return Ok(ProducerEpochSealOutcome {
                        sealed_max_epoch: stream.sealed_max_epoch,
                        retired_through: stream.sealed_last_seq,
                        already_sealed: true,
                    });
                }
                return Err(StoreError::ProducerSealedEpochConflict {
                    producer_id: request.producer_id,
                    epoch: request.epoch,
                    requested_last_seq: request.last_seq,
                    sealed_last_seq: stream.sealed_last_seq,
                }
                .into());
            }
            return Err(StoreError::OperationExpired {
                operation_id: format!(
                    "{}{}:{}:seal",
                    tiangz_dbproxy_core::PRODUCER_OPERATION_ID_PREFIX,
                    request.producer_id,
                    request.epoch
                ),
            }
            .into());
        }
        if request.epoch > stream.active_epoch {
            return Err(StoreError::ProducerEpochNotAllocated {
                producer_id: request.producer_id,
                epoch: request.epoch,
                active_epoch: stream.active_epoch,
            }
            .into());
        }
        if stream.enforcement_mode == ProducerEnforcementMode::ObserveOnly {
            return Err(StoreError::InvalidField(
                "cannot seal producer epoch while stream is in observe_only mode",
            )
            .into());
        }
        if request.last_seq < stream.retired_through {
            return Err(StoreError::ProducerSealExceedsLastSeq {
                producer_id: request.producer_id,
                epoch: request.epoch,
                last_seq: request.last_seq,
                highest_recorded_seq: stream.retired_through,
            }
            .into());
        }
        let highest_recorded = stream
            .results
            .range((request.epoch, 1)..=(request.epoch, u64::MAX))
            .next_back()
            .map_or(0, |((_, seq), _)| *seq);
        if highest_recorded > request.last_seq {
            return Err(StoreError::ProducerSealExceedsLastSeq {
                producer_id: request.producer_id,
                epoch: request.epoch,
                last_seq: request.last_seq,
                highest_recorded_seq: highest_recorded,
            }
            .into());
        }
        for seq in (stream.retired_through + 1)..=request.last_seq {
            if !stream.results.contains_key(&(request.epoch, seq)) {
                return Err(StoreError::ProducerWatermarkGap {
                    producer_id: request.producer_id,
                    epoch: request.epoch,
                    first_missing_seq: seq,
                    requested_w: request.last_seq,
                }
                .into());
            }
        }
        stream.sealed_epochs.insert(
            request.epoch,
            ProducerSealedEpochRecord {
                producer_id: request.producer_id,
                epoch: request.epoch,
                owner_epoch: request.owner_epoch,
                last_seq: request.last_seq,
                sealed_at_unix_ms: self.producer_now_unix_ms(),
            },
        );
        stream.sealed_max_epoch = request.epoch;
        stream.sealed_last_seq = request.last_seq;
        stream.retired_through = request.last_seq;
        stream.observed_retired_through = stream.observed_retired_through.max(request.last_seq);
        Ok(ProducerEpochSealOutcome {
            sealed_max_epoch: request.epoch,
            retired_through: request.last_seq,
            already_sealed: false,
        })
    }

    async fn rotate_producer_stream_era(
        &self,
        tenant_id: &str,
        request: RotateProducerStreamEraRequest,
    ) -> Result<RotateProducerStreamEraOutcome, BackendError> {
        self.require_producer_watermark_enabled()?;
        Self::validate_tenant(tenant_id)?;
        request.validate_persisted()?;
        let mut state = self.producer_state.lock().await;
        let now_unix_ms = self.producer_now_unix_ms();
        let (previous_stream_era, new_stream_era) = {
            let authority = state.authorities.entry(tenant_id.to_string()).or_default();
            let previous = authority.stream_era;
            let next =
                previous
                    .checked_add(1)
                    .ok_or_else(|| StoreError::ProducerStreamEraExhausted {
                        tenant_id: tenant_id.to_string(),
                    })?;
            if i64::try_from(next).is_err() {
                return Err(StoreError::ProducerStreamEraExhausted {
                    tenant_id: tenant_id.to_string(),
                }
                .into());
            }
            authority.stream_era = next;
            authority.last_rotation_reason = request.reason;
            authority.last_rotated_at_unix_ms = now_unix_ms;
            (previous, next)
        };
        let isolated_streams = state
            .streams
            .iter()
            .filter(|((stream_tenant, _), stream)| {
                stream_tenant == tenant_id && stream.stream_era < new_stream_era
            })
            .count() as u64;
        Ok(RotateProducerStreamEraOutcome {
            previous_stream_era,
            new_stream_era,
            isolated_streams,
            rotated_at_unix_ms: now_unix_ms,
        })
    }

    async fn producer_watermark_stats(&self) -> Result<ProducerWatermarkStats, BackendError> {
        let state = self.producer_state.lock().await;
        let streams = &state.streams;
        let mut stats = ProducerWatermarkStats {
            stream_count: streams.len() as u64,
            ..Default::default()
        };
        for stream in streams.values() {
            let effective_w = stream.effective_window_watermark();
            let mut max_active_seq = effective_w;
            for (&(epoch, seq), entry) in &stream.results {
                if epoch <= stream.sealed_max_epoch
                    || (epoch == stream.active_epoch && seq <= stream.retired_through)
                {
                    stats.purgeable_results += 1;
                } else if epoch == stream.active_epoch
                    && epoch > stream.sealed_max_epoch
                    && seq > effective_w
                {
                    stats.total_unacked_results += 1;
                    max_active_seq = max_active_seq.max(seq);
                    let stall_ms = entry
                        .created_at
                        .elapsed()
                        .as_millis()
                        .min(u128::from(u64::MAX)) as u64;
                    stats.max_watermark_stall_ms = stats.max_watermark_stall_ms.max(stall_ms);
                }
            }
            let width = max_active_seq.saturating_sub(effective_w);
            stats.max_unacked_window_width = stats.max_unacked_window_width.max(width);
        }
        Ok(stats)
    }

    fn supports_lease_fencing(&self) -> bool {
        self.lease_fencing_enabled
    }

    async fn acquire_lease(
        &self,
        tenant_id: &str,
        request: AcquireLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        if !self.lease_fencing_enabled {
            return Err(BackendError::UnsupportedCapability(
                LEASE_FENCING_CAPABILITY,
            ));
        }
        Ok(self.lease_store.acquire_lease(tenant_id, request).await?)
    }

    async fn activate_lease(
        &self,
        tenant_id: &str,
        request: ActivateLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        if !self.lease_fencing_enabled {
            return Err(BackendError::UnsupportedCapability(
                LEASE_FENCING_CAPABILITY,
            ));
        }
        Ok(self.lease_store.activate_lease(tenant_id, request).await?)
    }

    async fn renew_lease(
        &self,
        tenant_id: &str,
        request: RenewLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        if !self.lease_fencing_enabled {
            return Err(BackendError::UnsupportedCapability(
                LEASE_FENCING_CAPABILITY,
            ));
        }
        Ok(self.lease_store.renew_lease(tenant_id, request).await?)
    }

    async fn release_lease(
        &self,
        tenant_id: &str,
        request: ReleaseLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        if !self.lease_fencing_enabled {
            return Err(BackendError::UnsupportedCapability(
                LEASE_FENCING_CAPABILITY,
            ));
        }
        Ok(self.lease_store.release_lease(tenant_id, request).await?)
    }

    async fn get_lease(
        &self,
        tenant_id: &str,
        request: GetLeaseRequest,
    ) -> Result<GetLeaseOutcome, BackendError> {
        if !self.lease_fencing_enabled {
            return Err(BackendError::UnsupportedCapability(
                LEASE_FENCING_CAPABILITY,
            ));
        }
        Ok(self.lease_store.get_lease(tenant_id, request).await?)
    }

    async fn rotate_lease_authority_era(
        &self,
        tenant_id: &str,
        request: RotateLeaseAuthorityEraRequest,
    ) -> Result<RotateLeaseAuthorityEraOutcome, BackendError> {
        if !self.lease_fencing_enabled {
            return Err(BackendError::UnsupportedCapability(
                LEASE_FENCING_CAPABILITY,
            ));
        }
        Ok(self
            .lease_store
            .rotate_lease_authority_era(tenant_id, request)
            .await?)
    }
}

#[async_trait]
impl ProducerWatermarkPurger for MemoryBackend {
    async fn purge_retired_producer_results(&self, limit: u64) -> Result<u64, BackendError> {
        Self::purge_retired_producer_results(self, limit).await
    }

    async fn purge_expired_producer_sealed_epochs(
        &self,
        cutoff_ms: u64,
        limit: u64,
    ) -> Result<u64, BackendError> {
        Self::purge_expired_producer_sealed_epochs(self, cutoff_ms, limit).await
    }

    fn current_unix_ms(&self) -> u64 {
        self.producer_now_unix_ms()
    }
}
