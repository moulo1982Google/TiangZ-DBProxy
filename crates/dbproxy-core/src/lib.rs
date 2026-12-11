//! DBProxy 的稳定核心契约。
//!
//! 本 crate 只定义与游戏无关的快照、Revision、CAS、幂等和交易持久化原语，
//! 不依赖 TiangZ Runtime、TypeScript、Redis 或具体数据库。
//! Adapters and the network service are intentionally kept outside this crate.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

mod commit;
mod fact_archive;
mod flush;
mod lease_authority;
mod multi_transaction;
mod producer_watermark;
mod relay;
mod trade;
mod transaction;

pub use commit::{AppendRecord, CommitEffects, OutboxEvent};
pub use fact_archive::{
    AppendFactOutcome, ArchivePartitionKey, DEFAULT_COLD_READ_PROBE_SAMPLES,
    DEFAULT_MIN_HOT_RETENTION_MS, DetachPartitionOutcome, FACT_ARCHIVE_DIGEST_BYTES,
    FACT_ARCHIVE_MANIFEST_SCHEMA_VERSION, FactArchiveDetachPolicy, FactArchiveIndexEntry,
    FactArchiveIndexRebuildReport, FactArchiveManifest, FactArchiveManifestEntry,
    FactArchivePartitionMetadata, FactArchivePartitionState, FactArchiveRecord, FactArchiveStats,
    FactArchiveVerificationInput, FactStorageTier, LegacyBackfillReport,
    MAX_ARCHIVE_PARTITION_ID_BYTES, MAX_ARCHIVE_URI_BYTES, ReattachPartitionOutcome,
    SealPartitionOutcome, VerifyColdPartitionOutcome, compute_fact_archive_digest,
    decode_cold_fact_frame, encode_cold_fact_frame, sha256_hex, validate_archive_partition_id,
    validate_archive_uri,
};
pub use flush::{
    DEFAULT_MAX_QUEUED_SNAPSHOTS, SnapshotFlushError, SnapshotFlushQueue, SnapshotFlushReport,
};
pub use lease_authority::{
    AcquireLeaseRequest, ActivateLeaseRequest, GetLeaseOutcome, GetLeaseRequest,
    LEASE_FENCING_CAPABILITY, LEASE_REQUEST_DIGEST_BYTES, LeaseFenceToken, LeaseMutationOutcome,
    LeaseRecord, LeaseRequestKind, LeaseState, MAX_LEASE_FENCES, MAX_LEASE_OWNER_INSTANCE_BYTES,
    MAX_LEASE_REQUEST_ID_BYTES, MAX_LEASE_RESOURCE_ID_BYTES, MAX_LEASE_RESOURCE_TYPE_BYTES,
    MAX_LEASE_ROTATION_REASON_BYTES, MAX_LEASE_TTL_MS, ReleaseLeaseRequest, RenewLeaseRequest,
    RotateLeaseAuthorityEraOutcome, RotateLeaseAuthorityEraRequest, normalize_lease_fences,
    validate_lease_owner_instance, validate_lease_request_id, validate_lease_resource_id,
    validate_lease_resource_type, validate_lease_rotation_reason, validate_lease_ttl_ms,
    validate_positive_lease_u64,
};
pub use multi_transaction::{
    AsyncMultiRecordTransactionStore, InMemoryMultiRecordTransactionStore,
    MultiRecordTransactionReceipt, MultiRecordTransactionalWrite,
    MultiRecordTransactionalWriteOutcome, TransactionRecordReceipt, TransactionalRecordWrite,
};
pub use producer_watermark::{
    AdvanceProducerWatermarkRequest, DEFAULT_MAX_UNACKED_WINDOW, GetProducerStreamResultRequest,
    MAX_CONFIGURED_UNACKED_WINDOW, MAX_PRODUCER_ERA_ROTATION_REASON_BYTES, MAX_PRODUCER_ID_BYTES,
    MAX_PRODUCER_SKIP_REASON_BYTES, OpenProducerStreamRequest, PRODUCER_DIGEST_BYTES,
    PRODUCER_MULTI_TRANSACTION_OP_KIND, PRODUCER_OPERATION_ID_PREFIX, PRODUCER_SKIP_OP_KIND,
    PRODUCER_WATERMARK_CAPABILITY, ProducerEnforcementMode, ProducerEpochSealOutcome,
    ProducerMultiTransactionOutcome, ProducerMultiTransactionalWrite, ProducerSealedEpochRecord,
    ProducerStreamResultOutcome, ProducerStreamResultRecord, ProducerStreamState,
    ProducerWatermarkAdvanceOutcome, ProducerWatermarkStats, RotateProducerStreamEraOutcome,
    RotateProducerStreamEraRequest, SealProducerEpochRequest, SkipProducerSeqOutcome,
    SkipProducerStreamSeqRequest, compute_producer_multi_transaction_digest,
    compute_producer_skip_digest, decode_producer_result_outcome, encode_producer_result_outcome,
    format_digest_hex, format_producer_operation_id, is_reserved_producer_operation_id,
    normalize_producer_writes, parse_digest_hex, parse_producer_operation_id,
    reject_reserved_producer_operation_id, validate_max_unacked_window,
    validate_positive_persisted_u64, validate_producer_id, validate_producer_skip_reason,
};
pub use relay::{EventEnvelope, RELAY_TOPIC_PREFIX};
pub use trade::{
    AsyncTradeStore, LedgerPosting, TradeEnvelope, TradeReceipt, TradeState, TradeTransaction,
    TradeTransactionOutcome, TradeTransition, normalize_trade_transaction,
};
pub use transaction::{
    AsyncTransactionalStore, InMemoryTransactionalStore, TransactionReceipt, TransactionStore,
    TransactionalWrite, TransactionalWriteOutcome,
};

/// 持久化记录的逻辑地址；同一个 namespace 下的 key 必须唯一。
/// Logical address of one persisted record; keys are unique within a namespace.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct RecordKey {
    pub namespace: String,
    pub key: String,
}

impl RecordKey {
    /// 创建并校验一个记录地址。
    /// Creates and validates a record address.
    pub fn new(namespace: impl Into<String>, key: impl Into<String>) -> Result<Self, StoreError> {
        let address = Self {
            namespace: namespace.into(),
            key: key.into(),
        };
        address.validate()?;
        Ok(address)
    }

    /// 校验已构造的记录地址满足持久化文本约束（非空且不含 NUL）。
    /// Validates that a record address is non-empty and free of NUL bytes.
    pub fn validate(&self) -> Result<(), StoreError> {
        if self.namespace.trim().is_empty() {
            return Err(StoreError::InvalidKey("namespace is empty"));
        }
        if self.namespace.contains('\0') {
            return Err(StoreError::InvalidKey("namespace contains NUL"));
        }
        if self.key.trim().is_empty() {
            return Err(StoreError::InvalidKey("key is empty"));
        }
        if self.key.contains('\0') {
            return Err(StoreError::InvalidKey("key contains NUL"));
        }
        Ok(())
    }
}

/// 校验写入 PostgreSQL `TEXT` 的字符串字段：非空且不含 NUL。
/// Validates a string persisted into PostgreSQL `TEXT`: non-empty and free of NUL.
pub fn validate_persisted_text(
    value: &str,
    empty_error: StoreError,
    nul_field: &'static str,
) -> Result<(), StoreError> {
    if value.trim().is_empty() {
        return Err(empty_error);
    }
    if value.contains('\0') {
        return Err(StoreError::InvalidField(nul_field));
    }
    Ok(())
}

/// 校验映射到 PostgreSQL `BIGINT` 的 `u64` 字段不超过 `i64::MAX`。
/// Validates that a `u64` persisted into PostgreSQL `BIGINT` fits within `0..=i64::MAX`.
pub fn validate_persisted_i64(value: u64, field: &'static str) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::InvalidField(field))
}

/// 单调递增的持久化版本号；Revision 只由 DBProxy 生成。
/// Monotonic persistence version; DBProxy is the only component that allocates it.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct Revision(pub u64);

impl Revision {
    pub const ZERO: Self = Self(0);
}

/// DBProxy 返回给业务侧的完整快照。
/// Complete snapshot returned by DBProxy to a business service.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotEnvelope {
    pub record: RecordKey,
    pub schema: String,
    pub schema_version: u32,
    pub revision: Revision,
    pub payload: Vec<u8>,
    pub updated_at_unix_ms: u64,
}

/// 一次快照写入请求。
/// One snapshot write request.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotWrite {
    /// 调用方生成并在重试时保持不变的幂等请求号。
    /// Caller-generated idempotency key; retries must reuse the same value.
    pub request_id: String,
    pub record: RecordKey,
    pub schema: String,
    pub schema_version: u32,
    pub payload: Vec<u8>,
    /// `None` 表示不做版本条件；`Some(0)` 表示只允许创建，`Some(n)` 表示 CAS 更新。
    /// `None` skips version matching; `Some(0)` means create-only and `Some(n)` is a CAS update.
    pub expected_revision: Option<Revision>,
    pub updated_at_unix_ms: u64,
}

impl SnapshotWrite {
    /// 校验普通快照写入满足 PostgreSQL 持久化文本与数值上界约束；二进制 `payload` 允许零字节。
    /// Validates persisted text and `BIGINT` bounds for a snapshot write; binary `payload` may contain zero bytes.
    pub fn validate_persisted(&self) -> Result<(), StoreError> {
        validate_persisted_text(
            &self.request_id,
            StoreError::EmptyRequestId,
            "request_id contains NUL",
        )?;
        self.record.validate()?;
        validate_persisted_text(
            &self.schema,
            StoreError::InvalidField("schema is empty"),
            "schema contains NUL",
        )?;
        if let Some(expected) = self.expected_revision {
            validate_persisted_i64(expected.0, "expected_revision exceeds i64::MAX")?;
        }
        validate_persisted_i64(
            self.updated_at_unix_ms,
            "updated_at_unix_ms exceeds i64::MAX",
        )?;
        Ok(())
    }
}

/// 写入结果；Duplicate 不会再次修改记录版本。
/// Write result; Duplicate never applies the record a second time.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotWriteOutcome {
    Applied { revision: Revision },
    Duplicate { revision: Revision },
}

#[derive(Debug, Error, Eq, PartialEq)]
pub enum StoreError {
    #[error("append record already exists: {record:?}")]
    AppendRecordConflict { record: RecordKey },
    #[error("invalid record key: {0}")]
    InvalidKey(&'static str),
    #[error("invalid persisted field: {0}")]
    InvalidField(&'static str),
    #[error("idempotency request is empty")]
    EmptyRequestId,
    #[error("transaction operation id is empty")]
    EmptyOperationId,
    #[error("idempotency request {request_id} was already used for another record")]
    IdempotencyConflict { request_id: String },
    #[error("transaction operation {operation_id} was already used for another request")]
    OperationIdConflict { operation_id: String },
    /// 操作号用过，但回执已过保留期被回收：结果无法再查询或重放，不代表没执行。
    /// The operation id was used and its receipt retired; the outcome is unknown, not absent.
    #[error(
        "transaction operation {operation_id} receipt has expired; its outcome can no longer be read or replayed"
    )]
    OperationExpired { operation_id: String },
    #[error("operation {operation_id} uses reserved producer watermark namespace")]
    ReservedOperationIdNamespace { operation_id: String },
    #[error("producer stream {producer_id} does not exist")]
    ProducerStreamNotFound { producer_id: String },
    #[error(
        "producer {producer_id} owner epoch {expected} is fenced by active owner epoch {actual}"
    )]
    ProducerOwnerEpochStale {
        producer_id: String,
        expected: u64,
        actual: u64,
    },
    #[error(
        "producer {producer_id} stream_era {expected} is isolated by authoritative stream_era {actual}; re-open stream after recovery"
    )]
    ProducerStreamEraStale {
        producer_id: String,
        expected: u64,
        actual: u64,
    },
    #[error("producer stream_era exhausted for tenant {tenant_id}")]
    ProducerStreamEraExhausted { tenant_id: String },
    #[error(
        "producer {producer_id} epoch {epoch} has not been allocated (active epoch {active_epoch})"
    )]
    ProducerEpochNotAllocated {
        producer_id: String,
        epoch: u64,
        active_epoch: u64,
    },
    #[error(
        "producer {producer_id} epoch {epoch} seq {seq} exceeds unacked window ({retired_through} + {max_unacked_window})"
    )]
    ProducerWindowExceeded {
        producer_id: String,
        epoch: u64,
        seq: u64,
        retired_through: u64,
        max_unacked_window: u64,
    },
    #[error(
        "producer {producer_id} epoch {epoch} watermark conflict: expected {expected_w}, actual {actual_w}"
    )]
    ProducerWatermarkConflict {
        producer_id: String,
        epoch: u64,
        expected_w: u64,
        actual_w: u64,
    },
    #[error(
        "producer {producer_id} epoch {epoch} cannot advance to {requested_w}: seq {first_missing_seq} is not terminal"
    )]
    ProducerWatermarkGap {
        producer_id: String,
        epoch: u64,
        first_missing_seq: u64,
        requested_w: u64,
    },
    #[error(
        "producer {producer_id} epoch {epoch} cannot seal at {last_seq}: seq {highest_recorded_seq} is already recorded"
    )]
    ProducerSealExceedsLastSeq {
        producer_id: String,
        epoch: u64,
        last_seq: u64,
        highest_recorded_seq: u64,
    },
    #[error(
        "producer {producer_id} epoch {epoch} was already sealed at last_seq {sealed_last_seq}, conflicting with requested last_seq {requested_last_seq}"
    )]
    ProducerSealedEpochConflict {
        producer_id: String,
        epoch: u64,
        requested_last_seq: u64,
        sealed_last_seq: u64,
    },
    #[error(
        "producer {producer_id} cannot switch to observe_only after committing watermark {retired_through} or sealed epoch {sealed_max_epoch}"
    )]
    ProducerEnforcementDowngrade {
        producer_id: String,
        retired_through: u64,
        sealed_max_epoch: u64,
    },
    #[error("fact archive partition {partition_id} generation {partition_generation} not found")]
    FactArchivePartitionNotFound {
        partition_id: String,
        partition_generation: u64,
    },
    #[error(
        "fact archive partition {partition_id} generation {partition_generation} cannot transition from {from} to {to}"
    )]
    FactArchiveInvalidTransition {
        partition_id: String,
        partition_generation: u64,
        from: &'static str,
        to: &'static str,
    },
    #[error(
        "fact archive partition {partition_id} generation {partition_generation} is not open for hot writes (state {state})"
    )]
    FactArchivePartitionClosed {
        partition_id: String,
        partition_generation: u64,
        state: &'static str,
    },
    #[error("fact archive integrity verification failed: {detail}")]
    FactArchiveIntegrityError { detail: String },
    #[error(
        "fact archive permanent index incomplete for partition {partition_id} generation {partition_generation}: expected {expected_rows}, indexed {indexed_rows}"
    )]
    FactArchiveIndexMissing {
        partition_id: String,
        partition_generation: u64,
        expected_rows: u64,
        indexed_rows: u64,
    },
    #[error(
        "fact archive physical detach blocked for partition {partition_id} generation {partition_generation}: {reason}"
    )]
    FactArchiveDetachBlocked {
        partition_id: String,
        partition_generation: u64,
        reason: &'static str,
    },
    #[error("queued snapshot {record:?} must not carry an expected revision")]
    QueuedSnapshotRequiresUnconditionalWrite { record: RecordKey },
    #[error("snapshot flush queue is full (capacity {capacity})")]
    FlushQueueFull { capacity: usize },
    #[error("revision conflict for {record:?}: expected {expected:?}, actual {actual:?}")]
    RevisionConflict {
        record: RecordKey,
        expected: Option<Revision>,
        actual: Revision,
    },
    #[error("revision exhausted for {record:?}")]
    RevisionExhausted { record: RecordKey },
    #[error("multi-record transaction must contain at least one record")]
    EmptyTransactionRecords,
    #[error("multi-record transaction contains duplicate record {record:?}")]
    DuplicateTransactionRecord { record: RecordKey },
    #[error("trade id is empty")]
    EmptyTradeId,
    #[error("trade transaction has no snapshot records")]
    EmptyTradeRecords,
    #[error("trade {trade_id} version conflict: expected {expected:?}, actual {actual:?}")]
    TradeVersionConflict {
        trade_id: String,
        expected: Revision,
        actual: Revision,
    },
    #[error("trade {trade_id} state conflict: expected {expected:?}, actual {actual:?}")]
    TradeStateConflict {
        trade_id: String,
        expected: Option<TradeState>,
        actual: Option<TradeState>,
    },
    #[error("trade version exhausted for {trade_id}")]
    TradeVersionExhausted { trade_id: String },
    #[error("invalid trade state transition from {from:?} to {to:?}")]
    InvalidTradeStateTransition {
        from: Option<TradeState>,
        to: TradeState,
    },
    #[error("invalid ledger posting: {0}")]
    InvalidLedgerPosting(&'static str),
    #[error("duplicate ledger posting id: {posting_id}")]
    DuplicateLedgerPosting { posting_id: String },
    #[error("ledger posting id was already used: {posting_id}")]
    LedgerPostingConflict { posting_id: String },
    #[error("ledger postings for asset {asset} are not balanced")]
    UnbalancedLedger { asset: String },
    #[error("invalid outbox event: {0}")]
    InvalidOutboxEvent(&'static str),
    #[error("duplicate outbox event id: {event_id}")]
    DuplicateOutboxEvent { event_id: String },
    #[error("outbox event id was already used: {event_id}")]
    OutboxEventConflict { event_id: String },
    /// 租约写入凭证或租约操作代次已过期、非活跃、已到期、所有者/era 不匹配。
    /// Lease credential or operation is fenced because era/epoch/owner/state/expiry does not match.
    #[error("lease fenced for {resource_type}/{resource_id}: {reason}")]
    LeaseFenced {
        resource_type: String,
        resource_id: String,
        reason: String,
    },
    /// 资源当前仍由未过期租约持有，不能被其他所有者接管。
    /// Resource is currently held by an unexpired lease and cannot be acquired yet.
    #[error(
        "lease for {resource_type}/{resource_id} is currently held by {holder_owner} at epoch {holder_epoch}"
    )]
    LeaseHeldByOther {
        resource_type: String,
        resource_id: String,
        holder_owner: String,
        holder_epoch: u64,
    },
    /// 同一 `request_id` 携带了不同操作种类或参数摘要（幂等参数冲突）。
    /// The same lease `request_id` was reused with a different operation kind or parameter digest.
    #[error("lease request {request_id} conflicts with a prior request digest")]
    LeaseRequestConflict { request_id: String },
    /// 租约权威失去可写主或仲裁多数派，严禁降级为本地授予。
    /// Lease authority lost writable primary/quorum; local fallback grants are forbidden.
    #[error("lease authority is unavailable: {reason}")]
    LeaseAuthorityUnavailable { reason: String },
    #[error("lease epoch exhausted for {resource_type}/{resource_id}")]
    LeaseEpochExhausted {
        resource_type: String,
        resource_id: String,
    },
    #[error("lease revision exhausted for {resource_type}/{resource_id}")]
    LeaseRevisionExhausted {
        resource_type: String,
        resource_id: String,
    },
    #[error("lease authority era exhausted for tenant {tenant_id}")]
    LeaseEraExhausted { tenant_id: String },
}

/// DBProxy 适配器必须实现的最小快照接口。
/// Minimal snapshot interface implemented by DBProxy adapters.
pub trait SnapshotStore {
    fn load(&self, record: &RecordKey) -> Result<Option<SnapshotEnvelope>, StoreError>;

    fn save(&mut self, request: SnapshotWrite) -> Result<SnapshotWriteOutcome, StoreError>;
}

/// 真实存储适配器使用的异步快照接口。
/// Async snapshot contract used by real storage adapters.
///
/// `SnapshotStore` 保留给同步测试和纯内存实现；网络或数据库适配器必须使用本接口，
/// 避免把阻塞 I/O 带入 TiangZ 的业务线程。
/// `SnapshotStore` remains for synchronous tests and memory-only implementations;
/// network and database adapters use this contract so blocking I/O stays out of the game thread.
#[async_trait::async_trait]
pub trait AsyncSnapshotStore {
    type Error: std::error::Error + Send + Sync + 'static;

    async fn load(&self, record: &RecordKey) -> Result<Option<SnapshotEnvelope>, Self::Error>;

    async fn save(&mut self, request: SnapshotWrite) -> Result<SnapshotWriteOutcome, Self::Error>;
}

#[derive(Clone, Debug)]
struct IdempotencyReceipt {
    record: RecordKey,
    fingerprint: RequestFingerprint,
    revision: Revision,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct RequestFingerprint {
    schema: String,
    schema_version: u32,
    payload: Vec<u8>,
    expected_revision: Option<Revision>,
}

impl RequestFingerprint {
    fn from_request(request: &SnapshotWrite) -> Self {
        Self {
            schema: request.schema.clone(),
            schema_version: request.schema_version,
            payload: request.payload.clone(),
            expected_revision: request.expected_revision,
        }
    }
}

/// 仅用于契约测试和本地开发的内存实现，不提供进程重启后的持久性。
/// In-memory implementation for contract tests and local development; it is not restart durable.
#[derive(Default)]
pub struct InMemorySnapshotStore {
    snapshots: HashMap<RecordKey, SnapshotEnvelope>,
    receipts: HashMap<String, IdempotencyReceipt>,
}

impl InMemorySnapshotStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl SnapshotStore for InMemorySnapshotStore {
    fn load(&self, record: &RecordKey) -> Result<Option<SnapshotEnvelope>, StoreError> {
        Ok(self.snapshots.get(record).cloned())
    }

    fn save(&mut self, request: SnapshotWrite) -> Result<SnapshotWriteOutcome, StoreError> {
        request.validate_persisted()?;

        if let Some(receipt) = self.receipts.get(&request.request_id) {
            if receipt.record != request.record
                || receipt.fingerprint != RequestFingerprint::from_request(&request)
            {
                return Err(StoreError::IdempotencyConflict {
                    request_id: request.request_id,
                });
            }
            return Ok(SnapshotWriteOutcome::Duplicate {
                revision: receipt.revision,
            });
        }

        let actual_revision = self
            .snapshots
            .get(&request.record)
            .map(|snapshot| snapshot.revision)
            .unwrap_or(Revision::ZERO);
        if request
            .expected_revision
            .is_some_and(|expected| expected != actual_revision)
        {
            return Err(StoreError::RevisionConflict {
                record: request.record,
                expected: request.expected_revision,
                actual: actual_revision,
            });
        }

        let revision = Revision(actual_revision.0.checked_add(1).ok_or_else(|| {
            StoreError::RevisionExhausted {
                record: request.record.clone(),
            }
        })?);
        let fingerprint = RequestFingerprint::from_request(&request);
        let envelope = SnapshotEnvelope {
            record: request.record.clone(),
            schema: request.schema,
            schema_version: request.schema_version,
            revision,
            payload: request.payload,
            updated_at_unix_ms: request.updated_at_unix_ms,
        };
        self.snapshots.insert(request.record.clone(), envelope);
        self.receipts.insert(
            request.request_id,
            IdempotencyReceipt {
                record: request.record,
                fingerprint,
                revision,
            },
        );
        Ok(SnapshotWriteOutcome::Applied { revision })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> RecordKey {
        RecordKey::new("player", "1001").unwrap()
    }

    fn write(
        request_id: &str,
        expected_revision: Option<Revision>,
        payload: &[u8],
    ) -> SnapshotWrite {
        SnapshotWrite {
            request_id: request_id.to_string(),
            record: key(),
            schema: "player.snapshot".to_string(),
            schema_version: 1,
            payload: payload.to_vec(),
            expected_revision,
            updated_at_unix_ms: 1,
        }
    }

    #[test]
    fn first_write_allocates_revision_one() {
        let mut store = InMemorySnapshotStore::new();
        let result = store
            .save(write("req-1", Some(Revision::ZERO), b"v1"))
            .unwrap();
        assert_eq!(
            result,
            SnapshotWriteOutcome::Applied {
                revision: Revision(1)
            }
        );
        assert_eq!(store.load(&key()).unwrap().unwrap().payload, b"v1");
    }

    #[test]
    fn compare_and_swap_rejects_stale_revision() {
        let mut store = InMemorySnapshotStore::new();
        store
            .save(write("req-1", Some(Revision::ZERO), b"v1"))
            .unwrap();
        let error = store
            .save(write("req-2", Some(Revision::ZERO), b"stale"))
            .unwrap_err();
        assert!(matches!(
            error,
            StoreError::RevisionConflict {
                actual: Revision(1),
                ..
            }
        ));
        assert_eq!(store.load(&key()).unwrap().unwrap().payload, b"v1");
    }

    #[test]
    fn retry_is_idempotent_and_does_not_increment_revision() {
        let mut store = InMemorySnapshotStore::new();
        let request = write("req-1", Some(Revision::ZERO), b"v1");
        assert_eq!(
            store.save(request.clone()).unwrap(),
            SnapshotWriteOutcome::Applied {
                revision: Revision(1)
            }
        );
        assert_eq!(
            store.save(request).unwrap(),
            SnapshotWriteOutcome::Duplicate {
                revision: Revision(1)
            }
        );
        assert_eq!(store.load(&key()).unwrap().unwrap().revision, Revision(1));
    }

    #[test]
    fn request_id_cannot_be_reused_for_another_record() {
        let mut store = InMemorySnapshotStore::new();
        store
            .save(write("req-1", Some(Revision::ZERO), b"v1"))
            .unwrap();
        let mut request = write("req-1", Some(Revision(1)), b"v2");
        request.record = RecordKey::new("player", "1002").unwrap();
        assert!(matches!(
            store.save(request),
            Err(StoreError::IdempotencyConflict { .. })
        ));
    }

    #[test]
    fn request_id_cannot_be_reused_with_different_payload() {
        let mut store = InMemorySnapshotStore::new();
        store
            .save(write("req-1", Some(Revision::ZERO), b"v1"))
            .unwrap();
        assert!(matches!(
            store.save(write("req-1", Some(Revision::ZERO), b"v2")),
            Err(StoreError::IdempotencyConflict { .. })
        ));
        assert_eq!(store.load(&key()).unwrap().unwrap().payload, b"v1");
    }

    #[test]
    fn persisted_validation_rejects_nul_text_and_overflow_timestamps_while_allowing_binary_zeroes()
    {
        assert!(RecordKey::new("player\0bad", "1001").is_err());
        assert!(RecordKey::new("player", "1001\0bad").is_err());

        let mut store = InMemorySnapshotStore::new();
        let mut with_zero_payload = write("req-bin-0", Some(Revision::ZERO), &[0, 1, 0, 255]);
        assert!(store.save(with_zero_payload.clone()).is_ok());

        with_zero_payload.request_id = "req\0nul".to_string();
        assert!(matches!(
            store.save(with_zero_payload),
            Err(StoreError::InvalidField("request_id contains NUL"))
        ));

        let mut empty_schema = write("req-empty-schema", None, b"v");
        empty_schema.schema = "   ".to_string();
        assert!(matches!(
            store.save(empty_schema),
            Err(StoreError::InvalidField("schema is empty"))
        ));

        let mut nul_schema = write("req-nul-schema", None, b"v");
        nul_schema.schema = "player\0snapshot".to_string();
        assert!(matches!(
            store.save(nul_schema),
            Err(StoreError::InvalidField("schema contains NUL"))
        ));

        let mut overflow_ts = write("req-overflow-ts", None, b"v");
        overflow_ts.updated_at_unix_ms = (i64::MAX as u64) + 1;
        assert!(matches!(
            store.save(overflow_ts),
            Err(StoreError::InvalidField(
                "updated_at_unix_ms exceeds i64::MAX"
            ))
        ));
    }
}
