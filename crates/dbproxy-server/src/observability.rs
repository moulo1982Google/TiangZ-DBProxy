//! DBProxy 的低基数 Prometheus 指标与独立 HTTP 探针。 / Low-cardinality Prometheus metrics and independent HTTP probes for DBProxy.

use std::{
    fmt::Write as _,
    io,
    net::SocketAddr,
    sync::Arc,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::{Duration, Instant},
};

use tiangz_dbproxy_protocol::wire;
use tiangz_dbproxy_storage::{
    STORAGE_LATENCY_BOUNDS_MS, StorageMetricsSnapshot, StorageStageSnapshot,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

const MAX_HTTP_REQUEST_BYTES: usize = 8 * 1024;
const MAX_OBSERVABILITY_CONNECTIONS: usize = 64;
const OBSERVABILITY_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const OBSERVABILITY_SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
// 故障恢复可能超过一秒；保留原桶并扩展尾部，避免秒级样本全部进入 +Inf。
// Keep existing buckets and distinguish multi-second recovery latency before +Inf.
const DURATION_BUCKETS_SECONDS: [f64; 14] = [
    0.0005, 0.001, 0.0025, 0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 1.0, 2.0, 5.0, 15.0, 30.0,
];

#[derive(Clone, Copy, Debug)]
pub(crate) enum RpcOperation {
    LoadSnapshot,
    LoadMultiSnapshot,
    SaveSnapshot,
    SaveMultiSnapshot,
    EnqueueSnapshot,
    EnqueueMultiSnapshot,
    ApplyTransaction,
    LoadTransaction,
    ApplyMultiTransaction,
    LoadMultiTransaction,
    ApplyTradeTransaction,
    LoadTrade,
    LoadTradeTransaction,
    CommitRecords,
    OpenProducerStream,
    WriteProducerMultiTransaction,
    GetProducerStreamResult,
    SkipProducerStreamSeq,
    AdvanceProducerWatermark,
    SealProducerEpoch,
    RotateProducerStreamEra,
    AcquireLease,
    ActivateLease,
    RenewLease,
    ReleaseLease,
    GetLease,
    RotateLeaseAuthorityEra,
    Invalid,
}

impl RpcOperation {
    pub(crate) const ALL: [Self; 28] = [
        Self::LoadSnapshot,
        Self::LoadMultiSnapshot,
        Self::SaveSnapshot,
        Self::SaveMultiSnapshot,
        Self::EnqueueSnapshot,
        Self::EnqueueMultiSnapshot,
        Self::ApplyTransaction,
        Self::LoadTransaction,
        Self::ApplyMultiTransaction,
        Self::LoadMultiTransaction,
        Self::ApplyTradeTransaction,
        Self::LoadTrade,
        Self::LoadTradeTransaction,
        Self::CommitRecords,
        Self::OpenProducerStream,
        Self::WriteProducerMultiTransaction,
        Self::GetProducerStreamResult,
        Self::SkipProducerStreamSeq,
        Self::AdvanceProducerWatermark,
        Self::SealProducerEpoch,
        Self::RotateProducerStreamEra,
        Self::AcquireLease,
        Self::ActivateLease,
        Self::RenewLease,
        Self::ReleaseLease,
        Self::GetLease,
        Self::RotateLeaseAuthorityEra,
        Self::Invalid,
    ];

    const fn index(self) -> usize {
        self as usize
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::LoadSnapshot => "load_snapshot",
            Self::LoadMultiSnapshot => "load_multi_snapshot",
            Self::SaveSnapshot => "save_snapshot",
            Self::SaveMultiSnapshot => "save_multi_snapshot",
            Self::EnqueueSnapshot => "enqueue_snapshot",
            Self::EnqueueMultiSnapshot => "enqueue_multi_snapshot",
            Self::ApplyTransaction => "apply_transaction",
            Self::LoadTransaction => "load_transaction",
            Self::ApplyMultiTransaction => "apply_multi_transaction",
            Self::LoadMultiTransaction => "load_multi_transaction",
            Self::ApplyTradeTransaction => "apply_trade_transaction",
            Self::LoadTrade => "load_trade",
            Self::LoadTradeTransaction => "load_trade_transaction",
            Self::CommitRecords => "commit_records",
            Self::OpenProducerStream => "open_producer_stream",
            Self::WriteProducerMultiTransaction => "write_producer_multi_transaction",
            Self::GetProducerStreamResult => "get_producer_stream_result",
            Self::SkipProducerStreamSeq => "skip_producer_stream_seq",
            Self::AdvanceProducerWatermark => "advance_producer_watermark",
            Self::SealProducerEpoch => "seal_producer_epoch",
            Self::RotateProducerStreamEra => "rotate_producer_stream_era",
            Self::AcquireLease => "acquire_lease",
            Self::ActivateLease => "activate_lease",
            Self::RenewLease => "renew_lease",
            Self::ReleaseLease => "release_lease",
            Self::GetLease => "get_lease",
            Self::RotateLeaseAuthorityEra => "rotate_lease_authority_era",
            Self::Invalid => "invalid",
        }
    }

    pub(crate) fn from_body(body: Option<&wire::request_envelope::Body>) -> Self {
        match body {
            Some(wire::request_envelope::Body::CommitRecords(_)) => Self::CommitRecords,
            Some(wire::request_envelope::Body::LoadSnapshot(_)) => Self::LoadSnapshot,
            Some(wire::request_envelope::Body::LoadMultiSnapshot(_)) => Self::LoadMultiSnapshot,
            Some(wire::request_envelope::Body::SaveSnapshot(_)) => Self::SaveSnapshot,
            Some(wire::request_envelope::Body::SaveMultiSnapshot(_)) => Self::SaveMultiSnapshot,
            Some(wire::request_envelope::Body::EnqueueSnapshot(_)) => Self::EnqueueSnapshot,
            Some(wire::request_envelope::Body::EnqueueMultiSnapshot(_)) => {
                Self::EnqueueMultiSnapshot
            }
            Some(wire::request_envelope::Body::ApplyTransaction(_)) => Self::ApplyTransaction,
            Some(wire::request_envelope::Body::LoadTransaction(_)) => Self::LoadTransaction,
            Some(wire::request_envelope::Body::ApplyMultiTransaction(_)) => {
                Self::ApplyMultiTransaction
            }
            Some(wire::request_envelope::Body::LoadMultiTransaction(_)) => {
                Self::LoadMultiTransaction
            }
            Some(wire::request_envelope::Body::ApplyTradeTransaction(_)) => {
                Self::ApplyTradeTransaction
            }
            Some(wire::request_envelope::Body::LoadTrade(_)) => Self::LoadTrade,
            Some(wire::request_envelope::Body::LoadTradeTransaction(_)) => {
                Self::LoadTradeTransaction
            }
            Some(wire::request_envelope::Body::OpenProducerStream(_)) => Self::OpenProducerStream,
            Some(wire::request_envelope::Body::WriteProducerMultiTransaction(_)) => {
                Self::WriteProducerMultiTransaction
            }
            Some(wire::request_envelope::Body::GetProducerStreamResult(_)) => {
                Self::GetProducerStreamResult
            }
            Some(wire::request_envelope::Body::SkipProducerStreamSeq(_)) => {
                Self::SkipProducerStreamSeq
            }
            Some(wire::request_envelope::Body::AdvanceProducerWatermark(_)) => {
                Self::AdvanceProducerWatermark
            }
            Some(wire::request_envelope::Body::SealProducerEpoch(_)) => Self::SealProducerEpoch,
            Some(wire::request_envelope::Body::RotateProducerStreamEra(_)) => {
                Self::RotateProducerStreamEra
            }
            Some(wire::request_envelope::Body::AcquireLease(_)) => Self::AcquireLease,
            Some(wire::request_envelope::Body::ActivateLease(_)) => Self::ActivateLease,
            Some(wire::request_envelope::Body::RenewLease(_)) => Self::RenewLease,
            Some(wire::request_envelope::Body::ReleaseLease(_)) => Self::ReleaseLease,
            Some(wire::request_envelope::Body::GetLease(_)) => Self::GetLease,
            Some(wire::request_envelope::Body::RotateLeaseAuthorityEra(_)) => {
                Self::RotateLeaseAuthorityEra
            }
            None => Self::Invalid,
        }
    }

    pub(crate) fn record_count(body: Option<&wire::request_envelope::Body>) -> u64 {
        match body {
            Some(wire::request_envelope::Body::CommitRecords(r)) => {
                (r.writes.len() + r.appends.len()) as u64
            }
            Some(wire::request_envelope::Body::LoadMultiSnapshot(request)) => {
                request.records.len() as u64
            }
            Some(wire::request_envelope::Body::SaveMultiSnapshot(request)) => {
                request.writes.len() as u64
            }
            Some(wire::request_envelope::Body::EnqueueMultiSnapshot(request)) => {
                request.writes.len() as u64
            }
            Some(wire::request_envelope::Body::ApplyMultiTransaction(request)) => {
                request.writes.len() as u64
            }
            Some(wire::request_envelope::Body::LoadMultiTransaction(request)) => {
                request.records.len() as u64
            }
            Some(wire::request_envelope::Body::ApplyTradeTransaction(request)) => {
                request.writes.len() as u64
            }
            Some(wire::request_envelope::Body::WriteProducerMultiTransaction(request)) => {
                request.writes.len() as u64
            }
            Some(_) => 1,
            None => 0,
        }
    }

    pub(crate) fn payload_bytes(body: Option<&wire::request_envelope::Body>) -> u64 {
        fn bytes(length: usize) -> u64 {
            u64::try_from(length).unwrap_or(u64::MAX)
        }

        match body {
            Some(wire::request_envelope::Body::SaveSnapshot(request)) => {
                bytes(request.payload.len())
            }
            Some(wire::request_envelope::Body::SaveMultiSnapshot(request)) => request
                .writes
                .iter()
                .map(|write| bytes(write.payload.len()))
                .sum(),
            Some(wire::request_envelope::Body::EnqueueSnapshot(request)) => request
                .write
                .as_ref()
                .map_or(0, |write| bytes(write.payload.len())),
            Some(wire::request_envelope::Body::EnqueueMultiSnapshot(request)) => request
                .writes
                .iter()
                .map(|write| bytes(write.payload.len()))
                .sum(),
            Some(wire::request_envelope::Body::ApplyTransaction(request)) => {
                bytes(request.payload.len().saturating_add(request.result.len()))
            }
            Some(wire::request_envelope::Body::CommitRecords(r)) => r
                .writes
                .iter()
                .map(|w| bytes(w.payload.len()))
                .chain(r.appends.iter().map(|a| bytes(a.payload.len())))
                .chain(r.outbox_events.iter().map(|e| bytes(e.payload.len())))
                .fold(bytes(r.result.len()), u64::saturating_add),
            Some(wire::request_envelope::Body::ApplyMultiTransaction(request)) => request
                .writes
                .iter()
                .map(|write| bytes(write.payload.len()))
                .fold(bytes(request.result.len()), u64::saturating_add),
            Some(wire::request_envelope::Body::WriteProducerMultiTransaction(request)) => request
                .writes
                .iter()
                .map(|write| bytes(write.payload.len()))
                .fold(bytes(request.result.len()), u64::saturating_add),
            Some(wire::request_envelope::Body::ApplyTradeTransaction(request)) => {
                let transition = request
                    .transition
                    .as_ref()
                    .map_or(0, |transition| bytes(transition.payload.len()));
                request
                    .writes
                    .iter()
                    .map(|write| bytes(write.payload.len()))
                    .chain(
                        request
                            .ledger_postings
                            .iter()
                            .map(|posting| bytes(posting.metadata.len())),
                    )
                    .chain(
                        request
                            .outbox_events
                            .iter()
                            .map(|event| bytes(event.payload.len())),
                    )
                    .fold(
                        transition.saturating_add(bytes(request.result.len())),
                        u64::saturating_add,
                    )
            }
            _ => 0,
        }
    }
}

#[derive(Default)]
struct OperationMetrics {
    requests: AtomicU64,
    failures: AtomicU64,
    records: AtomicU64,
    payload_bytes: AtomicU64,
    duration_micros: AtomicU64,
    duration_buckets: [AtomicU64; DURATION_BUCKETS_SECONDS.len()],
    error_codes: [AtomicU64; ERROR_CODE_NAMES.len()],
}

/// 指标只按固定操作名、错误码和实例维度聚合，禁止加入 RecordKey 或业务幂等ID。
/// Metrics aggregate only by bounded operation/error dimensions; never add RecordKey or idempotency IDs.
pub struct DbProxyMetrics {
    started_at: Instant,
    live: AtomicBool,
    ready: AtomicBool,
    dependency_readiness_required: AtomicBool,
    postgres_dependency_up: AtomicBool,
    redis_dependency_up: AtomicBool,
    accepted_connections: AtomicU64,
    active_connections: AtomicU64,
    rejected_connections: AtomicU64,
    connection_limit: AtomicU64,
    connection_errors: AtomicU64,
    handshake_rejections: [AtomicU64; 4],
    requests_in_flight: AtomicU64,
    operations: [OperationMetrics; RpcOperation::ALL.len()],
    pub(crate) request_timings: crate::request_timing::RequestTimings,
    receipt_cleanup_batches: AtomicU64,
    receipt_cleanup_deleted: AtomicU64,
    receipt_cleanup_failures: AtomicU64,
    operation_retirement_batches: AtomicU64,
    operation_retirement_retired: AtomicU64,
    operation_retirement_failures: AtomicU64,
    operation_marker_purge_batches: AtomicU64,
    operation_marker_purge_deleted: AtomicU64,
    operation_marker_purge_failures: AtomicU64,
    producer_streams_active: AtomicU64,
    producer_max_unacked_window_width: AtomicU64,
    producer_unacked_results: AtomicU64,
    producer_purgeable_results: AtomicU64,
    producer_max_watermark_stall_ms: AtomicU64,
    producer_expired_rejections: AtomicU64,
    producer_digest_conflicts: AtomicU64,
    producer_fenced_rejections: AtomicU64,
    producer_window_rejections: AtomicU64,
    producer_observed_expired_predictions: AtomicU64,
    producer_result_purge_batches: AtomicU64,
    producer_result_purge_deleted: AtomicU64,
    producer_result_purge_failures: AtomicU64,
    producer_sealed_epoch_purge_batches: AtomicU64,
    producer_sealed_epoch_purge_deleted: AtomicU64,
    producer_sealed_epoch_purge_failures: AtomicU64,
    fact_archive_verified_cold_partitions: AtomicU64,
    fact_archive_detached_cold_partitions: AtomicU64,
    fact_archive_hot_table_bytes: AtomicU64,
    fact_archive_hot_index_bytes: AtomicU64,
    fact_archive_cold_copy_bytes: AtomicU64,
    lease_grants_initial: AtomicU64,
    lease_grants_takeover: AtomicU64,
    lease_activations: AtomicU64,
    lease_renews: AtomicU64,
    lease_releases: AtomicU64,
    lease_era_rotations: AtomicU64,
    lease_fenced: AtomicU64,
    lease_conflicts: AtomicU64,
    lease_authority_unavailable: AtomicU64,
    lease_result_unknown: AtomicU64,
    lease_request_purge_batches: AtomicU64,
    lease_request_purge_deleted: AtomicU64,
    lease_request_purge_failures: AtomicU64,
    lease_grant_duration_micros: AtomicU64,
    lease_grant_duration_count: AtomicU64,
    lease_grant_duration_buckets: [AtomicU64; DURATION_BUCKETS_SECONDS.len()],
    lease_takeover_duration_micros: AtomicU64,
    lease_takeover_duration_count: AtomicU64,
    lease_takeover_duration_buckets: [AtomicU64; DURATION_BUCKETS_SECONDS.len()],
    backlog_committed: AtomicU64,
    backlog_quarantined_polls: AtomicU64,
    backlog_quarantined_items: AtomicU64,
    backlog_empty_polls: AtomicU64,
    backlog_failures: AtomicU64,
    backlog_duration_micros: AtomicU64,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    cache_read_errors: AtomicU64,
    cache_writes: AtomicU64,
    cache_write_errors: AtomicU64,
    cache_negative_hits: AtomicU64,
    cache_stale_hits: AtomicU64,
    cache_negative_writes: AtomicU64,
    cache_refresh_started: AtomicU64,
    cache_refresh_completed: AtomicU64,
    cache_refresh_errors: AtomicU64,
    postgres_fallbacks: AtomicU64,
    postgres_fallback_errors: AtomicU64,
    postgres_fallback_timeouts: AtomicU64,
    postgres_fallback_circuit_open: AtomicU64,
    cache_fallback_lock_acquired: AtomicU64,
    cache_fallback_lock_contention: AtomicU64,
    cache_fallback_lock_timeouts: AtomicU64,
    cache_fallback_lock_errors: AtomicU64,
    cache_fallback_lock_release_errors: AtomicU64,
    backlog_pending: AtomicU64,
    backlog_processing: AtomicU64,
    backlog_quarantined: AtomicU64,
    backlog_oldest_pending_age_ms: AtomicU64,
    cache_repair_results: [AtomicU64; DURABLE_QUEUE_RESULT_NAMES.len()],
    cache_repair_pending: AtomicU64,
    cache_repair_processing: AtomicU64,
    cache_repair_dead_lettered: AtomicU64,
    cache_repair_oldest_age_ms: AtomicU64,
    outbox_results: [AtomicU64; DURABLE_QUEUE_RESULT_NAMES.len()],
    outbox_pending: AtomicU64,
    outbox_processing: AtomicU64,
    outbox_dead_lettered: AtomicU64,
    outbox_oldest_age_ms: AtomicU64,
    pub outbox_relay: std::sync::Mutex<Option<Arc<crate::relay_metrics::RelayMetrics>>>,
    storage_latencies: std::sync::Mutex<Vec<StorageStageSnapshot>>,
    postgres_read_pool_capacity: AtomicU64,
    postgres_read_pool_in_use: AtomicU64,
}

impl Default for DbProxyMetrics {
    fn default() -> Self {
        Self {
            started_at: Instant::now(),
            request_timings: Default::default(),
            live: AtomicBool::new(true),
            ready: AtomicBool::new(false),
            dependency_readiness_required: AtomicBool::new(false),
            postgres_dependency_up: AtomicBool::new(true),
            redis_dependency_up: AtomicBool::new(true),
            accepted_connections: AtomicU64::new(0),
            active_connections: AtomicU64::new(0),
            rejected_connections: AtomicU64::new(0),
            connection_limit: AtomicU64::new(0),
            connection_errors: AtomicU64::new(0),
            handshake_rejections: std::array::from_fn(|_| AtomicU64::new(0)),
            requests_in_flight: AtomicU64::new(0),
            operations: std::array::from_fn(|_| OperationMetrics::default()),
            receipt_cleanup_batches: AtomicU64::new(0),
            receipt_cleanup_deleted: AtomicU64::new(0),
            receipt_cleanup_failures: AtomicU64::new(0),
            operation_retirement_batches: AtomicU64::new(0),
            operation_retirement_retired: AtomicU64::new(0),
            operation_retirement_failures: AtomicU64::new(0),
            operation_marker_purge_batches: AtomicU64::new(0),
            operation_marker_purge_deleted: AtomicU64::new(0),
            operation_marker_purge_failures: AtomicU64::new(0),
            producer_streams_active: AtomicU64::new(0),
            producer_max_unacked_window_width: AtomicU64::new(0),
            producer_unacked_results: AtomicU64::new(0),
            producer_purgeable_results: AtomicU64::new(0),
            producer_max_watermark_stall_ms: AtomicU64::new(0),
            producer_expired_rejections: AtomicU64::new(0),
            producer_digest_conflicts: AtomicU64::new(0),
            producer_fenced_rejections: AtomicU64::new(0),
            producer_window_rejections: AtomicU64::new(0),
            producer_observed_expired_predictions: AtomicU64::new(0),
            producer_result_purge_batches: AtomicU64::new(0),
            producer_result_purge_deleted: AtomicU64::new(0),
            producer_result_purge_failures: AtomicU64::new(0),
            producer_sealed_epoch_purge_batches: AtomicU64::new(0),
            producer_sealed_epoch_purge_deleted: AtomicU64::new(0),
            producer_sealed_epoch_purge_failures: AtomicU64::new(0),
            fact_archive_verified_cold_partitions: AtomicU64::new(0),
            fact_archive_detached_cold_partitions: AtomicU64::new(0),
            fact_archive_hot_table_bytes: AtomicU64::new(0),
            fact_archive_hot_index_bytes: AtomicU64::new(0),
            fact_archive_cold_copy_bytes: AtomicU64::new(0),
            lease_grants_initial: AtomicU64::new(0),
            lease_grants_takeover: AtomicU64::new(0),
            lease_activations: AtomicU64::new(0),
            lease_renews: AtomicU64::new(0),
            lease_releases: AtomicU64::new(0),
            lease_era_rotations: AtomicU64::new(0),
            lease_fenced: AtomicU64::new(0),
            lease_conflicts: AtomicU64::new(0),
            lease_authority_unavailable: AtomicU64::new(0),
            lease_result_unknown: AtomicU64::new(0),
            lease_request_purge_batches: AtomicU64::new(0),
            lease_request_purge_deleted: AtomicU64::new(0),
            lease_request_purge_failures: AtomicU64::new(0),
            lease_grant_duration_micros: AtomicU64::new(0),
            lease_grant_duration_count: AtomicU64::new(0),
            lease_grant_duration_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            lease_takeover_duration_micros: AtomicU64::new(0),
            lease_takeover_duration_count: AtomicU64::new(0),
            lease_takeover_duration_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            backlog_committed: AtomicU64::new(0),
            backlog_quarantined_polls: AtomicU64::new(0),
            backlog_quarantined_items: AtomicU64::new(0),
            backlog_empty_polls: AtomicU64::new(0),
            backlog_failures: AtomicU64::new(0),
            backlog_duration_micros: AtomicU64::new(0),
            cache_hits: AtomicU64::new(0),
            cache_misses: AtomicU64::new(0),
            cache_read_errors: AtomicU64::new(0),
            cache_writes: AtomicU64::new(0),
            cache_write_errors: AtomicU64::new(0),
            cache_negative_hits: AtomicU64::new(0),
            cache_stale_hits: AtomicU64::new(0),
            cache_negative_writes: AtomicU64::new(0),
            cache_refresh_started: AtomicU64::new(0),
            cache_refresh_completed: AtomicU64::new(0),
            cache_refresh_errors: AtomicU64::new(0),
            postgres_fallbacks: AtomicU64::new(0),
            postgres_fallback_errors: AtomicU64::new(0),
            postgres_fallback_timeouts: AtomicU64::new(0),
            postgres_fallback_circuit_open: AtomicU64::new(0),
            cache_fallback_lock_acquired: AtomicU64::new(0),
            cache_fallback_lock_contention: AtomicU64::new(0),
            cache_fallback_lock_timeouts: AtomicU64::new(0),
            cache_fallback_lock_errors: AtomicU64::new(0),
            cache_fallback_lock_release_errors: AtomicU64::new(0),
            backlog_pending: AtomicU64::new(0),
            backlog_processing: AtomicU64::new(0),
            backlog_quarantined: AtomicU64::new(0),
            backlog_oldest_pending_age_ms: AtomicU64::new(0),
            cache_repair_results: std::array::from_fn(|_| AtomicU64::new(0)),
            cache_repair_pending: AtomicU64::new(0),
            cache_repair_processing: AtomicU64::new(0),
            cache_repair_dead_lettered: AtomicU64::new(0),
            cache_repair_oldest_age_ms: AtomicU64::new(0),
            outbox_results: std::array::from_fn(|_| AtomicU64::new(0)),
            outbox_pending: AtomicU64::new(0),
            outbox_processing: AtomicU64::new(0),
            outbox_dead_lettered: AtomicU64::new(0),
            outbox_oldest_age_ms: AtomicU64::new(0),
            outbox_relay: std::sync::Mutex::new(None),
            storage_latencies: std::sync::Mutex::new(Vec::new()),
            postgres_read_pool_capacity: AtomicU64::new(0),
            postgres_read_pool_in_use: AtomicU64::new(0),
        }
    }
}

impl DbProxyMetrics {
    /// Completed scheduler, ordering and handler scopes, without request identifiers.
    pub fn request_stage_snapshot(&self) -> Vec<crate::request_timing::RequestStageSnapshot> {
        self.request_timings.snapshot()
    }

    pub fn receipt_cleanup_completed(&self, deleted: Option<u64>) {
        self.receipt_cleanup_batches.fetch_add(1, Ordering::Relaxed);
        match deleted {
            Some(count) => {
                self.receipt_cleanup_deleted
                    .fetch_add(count, Ordering::Relaxed);
            }
            None => {
                self.receipt_cleanup_failures
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// 删除退休标记一批的结果；None 表示失败。 / One retired-marker purge batch; None means it failed.
    pub fn operation_marker_purge_completed(&self, deleted: Option<u64>) {
        self.operation_marker_purge_batches
            .fetch_add(1, Ordering::Relaxed);
        match deleted {
            Some(count) => {
                self.operation_marker_purge_deleted
                    .fetch_add(count, Ordering::Relaxed);
            }
            None => {
                self.operation_marker_purge_failures
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// 多记录事务回执退休一批的结果；None 表示失败。 / One retirement batch; None means it failed.
    pub fn operation_retirement_completed(&self, retired: Option<u64>) {
        self.operation_retirement_batches
            .fetch_add(1, Ordering::Relaxed);
        match retired {
            Some(count) => {
                self.operation_retirement_retired
                    .fetch_add(count, Ordering::Relaxed);
            }
            None => {
                self.operation_retirement_failures
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// 更新低基数生产者水位线聚合指标（绝不包含 producer_id/operation_id 标签）。
    /// Updates low-cardinality aggregate producer watermark gauges (never per-ID labels).
    pub fn producer_watermark_stats_updated(
        &self,
        stats: tiangz_dbproxy_core::ProducerWatermarkStats,
    ) {
        self.producer_streams_active
            .store(stats.stream_count, Ordering::Relaxed);
        self.producer_max_unacked_window_width
            .store(stats.max_unacked_window_width, Ordering::Relaxed);
        self.producer_unacked_results
            .store(stats.total_unacked_results, Ordering::Relaxed);
        self.producer_purgeable_results
            .store(stats.purgeable_results, Ordering::Relaxed);
        self.producer_max_watermark_stall_ms
            .store(stats.max_watermark_stall_ms, Ordering::Relaxed);
    }

    /// 更新不可变事实冷热归档的低基数聚合指标（严禁分区 ID 或记录键标签）。
    /// Updates low-cardinality aggregate immutable fact archive gauges (never per-partition labels).
    pub fn fact_archive_stats_updated(&self, stats: tiangz_dbproxy_core::FactArchiveStats) {
        self.fact_archive_verified_cold_partitions
            .store(stats.verified_cold_partitions, Ordering::Relaxed);
        self.fact_archive_detached_cold_partitions
            .store(stats.detached_cold_partitions, Ordering::Relaxed);
        self.fact_archive_hot_table_bytes
            .store(stats.hot_table_bytes, Ordering::Relaxed);
        self.fact_archive_hot_index_bytes
            .store(stats.hot_index_bytes, Ordering::Relaxed);
        self.fact_archive_cold_copy_bytes
            .store(stats.cold_copy_bytes, Ordering::Relaxed);
    }

    /// 记录一批已退休生产者回执清理结果；None 表示失败。
    /// Records one bounded producer result purge batch; None indicates failure.
    pub fn producer_result_purge_completed(&self, deleted: Option<u64>) {
        self.producer_result_purge_batches
            .fetch_add(1, Ordering::Relaxed);
        match deleted {
            Some(count) => {
                self.producer_result_purge_deleted
                    .fetch_add(count, Ordering::Relaxed);
            }
            None => {
                self.producer_result_purge_failures
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// 记录一批超期已封代次记录（`dbproxy_producer_sealed_epochs`）清理结果；None 表示失败。
    /// Records one bounded expired producer sealed epoch purge batch; None indicates failure.
    pub fn producer_sealed_epoch_purge_completed(&self, deleted: Option<u64>) {
        self.producer_sealed_epoch_purge_batches
            .fetch_add(1, Ordering::Relaxed);
        match deleted {
            Some(count) => {
                self.producer_sealed_epoch_purge_deleted
                    .fetch_add(count, Ordering::Relaxed);
            }
            None => {
                self.producer_sealed_epoch_purge_failures
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    pub(crate) fn producer_expired_rejected(&self) {
        self.producer_expired_rejections
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn producer_digest_conflict(&self) {
        self.producer_digest_conflicts
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn producer_fenced_rejected(&self) {
        self.producer_fenced_rejections
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn producer_window_rejected(&self) {
        self.producer_window_rejections
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn producer_observed_expired_predicted(&self) {
        self.producer_observed_expired_predictions
            .fetch_add(1, Ordering::Relaxed);
    }

    /// 记录一次新的租约授予与授予耗时（低基数：仅区分 initial/takeover，绝不含 resource_id）。
    /// Records a fresh lease grant and its latency (low-cardinality; never includes resource_id).
    pub(crate) fn lease_granted(&self, takeover: bool, elapsed: Duration) {
        if takeover {
            self.lease_grants_takeover.fetch_add(1, Ordering::Relaxed);
        } else {
            self.lease_grants_initial.fetch_add(1, Ordering::Relaxed);
        }
        let micros = elapsed.as_micros().min(u128::from(u64::MAX)) as u64;
        self.lease_grant_duration_micros
            .fetch_add(micros, Ordering::Relaxed);
        self.lease_grant_duration_count
            .fetch_add(1, Ordering::Relaxed);
        let secs = elapsed.as_secs_f64();
        for (index, bound) in DURATION_BUCKETS_SECONDS.iter().enumerate() {
            if secs <= *bound {
                self.lease_grant_duration_buckets[index].fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// 记录一次新的租约激活及可选接管切换耗时（低基数，无业务键标签）。
    /// Records a fresh lease activation and optional takeover handover duration.
    pub(crate) fn lease_activated(&self, takeover_duration_ms: Option<u64>) {
        self.lease_activations.fetch_add(1, Ordering::Relaxed);
        if let Some(duration_ms) = takeover_duration_ms {
            let micros = duration_ms.saturating_mul(1_000);
            self.lease_takeover_duration_micros
                .fetch_add(micros, Ordering::Relaxed);
            self.lease_takeover_duration_count
                .fetch_add(1, Ordering::Relaxed);
            let secs = duration_ms as f64 / 1_000.0;
            for (index, bound) in DURATION_BUCKETS_SECONDS.iter().enumerate() {
                if secs <= *bound {
                    self.lease_takeover_duration_buckets[index].fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    pub(crate) fn lease_renewed(&self) {
        self.lease_renews.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn lease_released(&self) {
        self.lease_releases.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn lease_era_rotated(&self) {
        self.lease_era_rotations.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn lease_error_observed(&self, code: wire::ErrorCode) {
        match code {
            wire::ErrorCode::LeaseFenced => {
                self.lease_fenced.fetch_add(1, Ordering::Relaxed);
            }
            wire::ErrorCode::LeaseConflict => {
                self.lease_conflicts.fetch_add(1, Ordering::Relaxed);
            }
            wire::ErrorCode::LeaseAuthorityUnavailable => {
                self.lease_authority_unavailable
                    .fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }

    /// 记录一次租约变更或受保护写的结果未知事件（如提交后响应无法写回或后端返回不确定存储故障）。
    /// Records an ambiguous/unknown outcome for a lease mutation or lease-fenced write (low-cardinality).
    pub(crate) fn lease_result_unknown(&self) {
        self.lease_result_unknown.fetch_add(1, Ordering::Relaxed);
    }

    /// 记录一批过期租约幂等回执清理结果；None 表示失败。
    /// Records one bounded expired lease request receipt purge batch; None indicates failure.
    pub fn lease_request_purge_completed(&self, deleted: Option<u64>) {
        self.lease_request_purge_batches
            .fetch_add(1, Ordering::Relaxed);
        match deleted {
            Some(count) => {
                self.lease_request_purge_deleted
                    .fetch_add(count, Ordering::Relaxed);
            }
            None => {
                self.lease_request_purge_failures
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// 标记业务监听和存储后端已经就绪。 / Mark the business listener and storage backend ready.
    pub fn mark_ready(&self) {
        self.ready.store(true, Ordering::Release);
    }

    /// Require both durable-storage dependencies to be healthy before `/ready` returns success.
    /// Memory backends leave this disabled because they have no external dependencies.
    pub fn require_healthy_dependencies(&self) {
        self.dependency_readiness_required
            .store(true, Ordering::Release);
    }

    pub(crate) fn postgres_dependency_updated(&self, healthy: bool) {
        self.postgres_dependency_up
            .store(healthy, Ordering::Release);
    }

    pub(crate) fn redis_dependency_updated(&self, healthy: bool) {
        self.redis_dependency_up.store(healthy, Ordering::Release);
    }

    /// 停机开始后立即撤销ready。 / Withdraw readiness as soon as shutdown begins.
    pub fn mark_stopping(&self) {
        self.ready.store(false, Ordering::Release);
    }

    /// 标记进程服务循环已经停止。 / Mark the server loop stopped.
    pub fn mark_stopped(&self) {
        self.ready.store(false, Ordering::Release);
        self.live.store(false, Ordering::Release);
    }

    pub(crate) fn connection_opened(&self) {
        self.accepted_connections.fetch_add(1, Ordering::Relaxed);
        self.active_connections.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn connection_closed(&self) {
        self.active_connections.fetch_sub(1, Ordering::Relaxed);
    }

    pub(crate) fn connection_rejected(&self) {
        self.rejected_connections.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn connection_limit_updated(&self, limit: usize) {
        self.connection_limit.store(limit as u64, Ordering::Relaxed);
    }

    pub(crate) fn connection_failed(&self) {
        self.connection_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn handshake_rejected(&self, reason: HandshakeRejection) {
        self.handshake_rejections[reason as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn request_started(&self) {
        self.requests_in_flight.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn request_abandoned(&self) {
        self.requests_in_flight.fetch_sub(1, Ordering::Relaxed);
    }

    pub(crate) fn request_finished(
        &self,
        operation: RpcOperation,
        records: u64,
        payload_bytes: u64,
        elapsed: Duration,
        error: Option<wire::ErrorCode>,
    ) {
        self.requests_in_flight.fetch_sub(1, Ordering::Relaxed);
        let metric = &self.operations[operation.index()];
        metric.requests.fetch_add(1, Ordering::Relaxed);
        metric.records.fetch_add(records, Ordering::Relaxed);
        metric
            .payload_bytes
            .fetch_add(payload_bytes, Ordering::Relaxed);
        let micros = elapsed.as_micros().min(u128::from(u64::MAX)) as u64;
        metric.duration_micros.fetch_add(micros, Ordering::Relaxed);
        for (index, bound) in DURATION_BUCKETS_SECONDS.iter().enumerate() {
            if elapsed.as_secs_f64() <= *bound {
                metric.duration_buckets[index].fetch_add(1, Ordering::Relaxed);
            }
        }
        if let Some(code) = error {
            metric.failures.fetch_add(1, Ordering::Relaxed);
            metric.error_codes[error_code_index(code)].fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn backlog_finished(&self, result: BacklogMetricResult, elapsed: Duration) {
        match result {
            BacklogMetricResult::Committed => &self.backlog_committed,
            BacklogMetricResult::Quarantined => &self.backlog_quarantined_polls,
            BacklogMetricResult::Empty => &self.backlog_empty_polls,
            BacklogMetricResult::Failure => &self.backlog_failures,
        }
        .fetch_add(1, Ordering::Relaxed);
        self.backlog_duration_micros.fetch_add(
            elapsed.as_micros().min(u128::from(u64::MAX)) as u64,
            Ordering::Relaxed,
        );
    }

    pub(crate) fn backlog_quarantined_items(&self, count: u64) {
        self.backlog_quarantined_items
            .fetch_add(count, Ordering::Relaxed);
    }

    pub(crate) fn storage_metrics_updated(&self, snapshot: StorageMetricsSnapshot) {
        self.cache_hits
            .store(snapshot.cache_hits, Ordering::Relaxed);
        self.cache_misses
            .store(snapshot.cache_misses, Ordering::Relaxed);
        self.cache_read_errors
            .store(snapshot.cache_read_errors, Ordering::Relaxed);
        self.cache_writes
            .store(snapshot.cache_writes, Ordering::Relaxed);
        self.cache_write_errors
            .store(snapshot.cache_write_errors, Ordering::Relaxed);
        self.cache_negative_hits
            .store(snapshot.cache_negative_hits, Ordering::Relaxed);
        self.cache_stale_hits
            .store(snapshot.cache_stale_hits, Ordering::Relaxed);
        self.cache_negative_writes
            .store(snapshot.cache_negative_writes, Ordering::Relaxed);
        self.cache_refresh_started
            .store(snapshot.cache_refresh_started, Ordering::Relaxed);
        self.cache_refresh_completed
            .store(snapshot.cache_refresh_completed, Ordering::Relaxed);
        self.cache_refresh_errors
            .store(snapshot.cache_refresh_errors, Ordering::Relaxed);
        self.postgres_fallbacks
            .store(snapshot.postgres_fallbacks, Ordering::Relaxed);
        self.postgres_fallback_errors
            .store(snapshot.postgres_fallback_errors, Ordering::Relaxed);
        self.postgres_fallback_timeouts
            .store(snapshot.postgres_fallback_timeouts, Ordering::Relaxed);
        self.postgres_fallback_circuit_open
            .store(snapshot.postgres_fallback_circuit_open, Ordering::Relaxed);
        self.cache_fallback_lock_acquired
            .store(snapshot.cache_fallback_lock_acquired, Ordering::Relaxed);
        self.cache_fallback_lock_contention
            .store(snapshot.cache_fallback_lock_contention, Ordering::Relaxed);
        self.cache_fallback_lock_timeouts
            .store(snapshot.cache_fallback_lock_timeouts, Ordering::Relaxed);
        self.cache_fallback_lock_errors
            .store(snapshot.cache_fallback_lock_errors, Ordering::Relaxed);
        self.cache_fallback_lock_release_errors.store(
            snapshot.cache_fallback_lock_release_errors,
            Ordering::Relaxed,
        );
    }

    pub(crate) fn storage_latencies_updated(&self, snapshot: Vec<StorageStageSnapshot>) {
        *self
            .storage_latencies
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = snapshot;
    }

    /// Sampled at the storage poll; `None` (no pool) exports capacity 0.
    pub(crate) fn read_pool_usage_updated(
        &self,
        usage: Option<tiangz_dbproxy_storage::ReadPoolUsage>,
    ) {
        let usage = usage.unwrap_or(tiangz_dbproxy_storage::ReadPoolUsage {
            capacity: 0,
            in_use: 0,
        });
        self.postgres_read_pool_capacity
            .store(usage.capacity, Ordering::Relaxed);
        self.postgres_read_pool_in_use
            .store(usage.in_use, Ordering::Relaxed);
    }

    fn append_read_pool_usage(&self, output: &mut String) {
        write_atomic_metric(
            output,
            "dbproxy_postgres_read_pool_capacity",
            "Configured primary read pool connections per tenant; 0 means reads share write connections",
            "gauge",
            &self.postgres_read_pool_capacity,
        );
        write_atomic_metric(
            output,
            "dbproxy_postgres_read_pool_in_use",
            "Leased read pool connections at the last storage poll, including holders still reconnecting; waiters are not counted",
            "gauge",
            &self.postgres_read_pool_in_use,
        );
    }

    /// Completed request stages per operation: task scheduling, same-record ordering wait and
    /// handler execution. Cumulative since process start; buckets are fixed and hold no keys.
    fn append_request_stages(&self, output: &mut String) {
        writeln!(output, "# HELP dbproxy_request_stage_seconds Completed request stages: task_schedule (parse to task start), record_order_wait (same-connection same-record predecessors) and handler (backend call); excludes socket receive and response send").unwrap();
        writeln!(output, "# TYPE dbproxy_request_stage_seconds histogram").unwrap();
        writeln!(output, "# HELP dbproxy_request_stage_max_seconds Slowest completed request stage since process start; never resets").unwrap();
        writeln!(output, "# TYPE dbproxy_request_stage_max_seconds gauge").unwrap();
        for sample in self.request_timings.snapshot() {
            let (operation, stage) = (sample.operation, sample.stage);
            let mut cumulative = 0_u64;
            for (bound, count) in sample.bounds_us.iter().zip(sample.buckets) {
                cumulative += count;
                writeln!(output, "dbproxy_request_stage_seconds_bucket{{operation=\"{operation}\",stage=\"{stage}\",le=\"{}\"}} {cumulative}", *bound as f64 / 1_000_000.0).unwrap();
            }
            let count = sample.buckets.iter().sum::<u64>();
            writeln!(output, "dbproxy_request_stage_seconds_bucket{{operation=\"{operation}\",stage=\"{stage}\",le=\"+Inf\"}} {count}").unwrap();
            writeln!(output, "dbproxy_request_stage_seconds_count{{operation=\"{operation}\",stage=\"{stage}\"}} {count}").unwrap();
            writeln!(
                output,
                "dbproxy_request_stage_seconds_sum{{operation=\"{operation}\",stage=\"{stage}\"}} {:.6}",
                sample.sum_us as f64 / 1_000_000.0
            )
            .unwrap();
            writeln!(
                output,
                "dbproxy_request_stage_max_seconds{{operation=\"{operation}\",stage=\"{stage}\"}} {:.6}",
                sample.max_us as f64 / 1_000_000.0
            )
            .unwrap();
        }
    }

    fn append_storage_latencies(&self, output: &mut String) {
        writeln!(output, "# HELP dbproxy_storage_stage_seconds Elapsed storage scopes including errors and cancellation, not successful SQL execution").unwrap();
        writeln!(output, "# TYPE dbproxy_storage_stage_seconds histogram").unwrap();
        writeln!(
            output,
            "# HELP dbproxy_storage_stage_in_flight Active storage scopes at the last storage poll"
        )
        .unwrap();
        writeln!(output, "# TYPE dbproxy_storage_stage_in_flight gauge").unwrap();
        writeln!(output, "# HELP dbproxy_storage_stage_timeouts_total Explicitly observed stage timeouts, not all errors or cancellations").unwrap();
        writeln!(
            output,
            "# TYPE dbproxy_storage_stage_timeouts_total counter"
        )
        .unwrap();
        let snapshot = self
            .storage_latencies
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        for sample in snapshot.iter() {
            let stage = sample.stage;
            writeln!(
                output,
                "dbproxy_storage_stage_timeouts_total{{stage=\"{stage}\"}} {}",
                sample.timeouts
            )
            .unwrap();
            let mut cumulative = 0_u64;
            for (bound, count) in STORAGE_LATENCY_BOUNDS_MS.iter().zip(sample.buckets) {
                cumulative += count;
                writeln!(output, "dbproxy_storage_stage_seconds_bucket{{stage=\"{stage}\",le=\"{}\"}} {cumulative}", *bound as f64 / 1_000.0).unwrap();
            }
            let count = sample.buckets.iter().sum::<u64>();
            writeln!(
                output,
                "dbproxy_storage_stage_seconds_bucket{{stage=\"{stage}\",le=\"+Inf\"}} {count}"
            )
            .unwrap();
            writeln!(
                output,
                "dbproxy_storage_stage_seconds_count{{stage=\"{stage}\"}} {count}"
            )
            .unwrap();
            writeln!(
                output,
                "dbproxy_storage_stage_seconds_sum{{stage=\"{stage}\"}} {:.6}",
                sample.sum_micros as f64 / 1_000_000.0
            )
            .unwrap();
            writeln!(
                output,
                "dbproxy_storage_stage_in_flight{{stage=\"{stage}\"}} {}",
                sample.in_flight
            )
            .unwrap();
        }
    }

    pub(crate) fn backlog_depth_updated(
        &self,
        pending: u64,
        processing: u64,
        quarantined: u64,
        oldest_pending_age_ms: Option<u64>,
    ) {
        self.backlog_pending.store(pending, Ordering::Relaxed);
        self.backlog_processing.store(processing, Ordering::Relaxed);
        self.backlog_quarantined
            .store(quarantined, Ordering::Relaxed);
        self.backlog_oldest_pending_age_ms
            .store(oldest_pending_age_ms.unwrap_or(0), Ordering::Relaxed);
    }

    pub(crate) fn durable_queue_finished(
        &self,
        queue: DurableQueueMetricKind,
        result: DurableQueueMetricResult,
    ) {
        let counters = match queue {
            DurableQueueMetricKind::CacheRepair => &self.cache_repair_results,
            DurableQueueMetricKind::Outbox => &self.outbox_results,
        };
        counters[result as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn cache_repair_depth_updated(
        &self,
        pending: u64,
        processing: u64,
        dead_lettered: u64,
        oldest_age_ms: Option<u64>,
    ) {
        self.cache_repair_pending.store(pending, Ordering::Relaxed);
        self.cache_repair_processing
            .store(processing, Ordering::Relaxed);
        self.cache_repair_dead_lettered
            .store(dead_lettered, Ordering::Relaxed);
        self.cache_repair_oldest_age_ms
            .store(oldest_age_ms.unwrap_or(0), Ordering::Relaxed);
    }

    pub(crate) fn outbox_depth_updated(
        &self,
        pending: u64,
        processing: u64,
        dead_lettered: u64,
        oldest_age_ms: Option<u64>,
    ) {
        self.outbox_pending.store(pending, Ordering::Relaxed);
        self.outbox_processing.store(processing, Ordering::Relaxed);
        self.outbox_dead_lettered
            .store(dead_lettered, Ordering::Relaxed);
        self.outbox_oldest_age_ms
            .store(oldest_age_ms.unwrap_or(0), Ordering::Relaxed);
    }

    fn is_live(&self) -> bool {
        self.live.load(Ordering::Acquire)
    }

    fn is_ready(&self) -> bool {
        self.is_live() && self.ready.load(Ordering::Acquire) && self.dependencies_healthy()
    }

    fn dependencies_healthy(&self) -> bool {
        !self.dependency_readiness_required.load(Ordering::Acquire)
            || (self.postgres_dependency_up.load(Ordering::Acquire)
                && self.redis_dependency_up.load(Ordering::Acquire))
    }

    fn dependencies_json(&self) -> String {
        if !self.dependency_readiness_required.load(Ordering::Acquire) {
            return "{\"status\":\"not-configured\"}".to_string();
        }
        let postgres = if self.postgres_dependency_up.load(Ordering::Acquire) {
            "up"
        } else {
            "down"
        };
        let redis = if self.redis_dependency_up.load(Ordering::Acquire) {
            "up"
        } else {
            "down"
        };
        let status = if self.dependencies_healthy() {
            "healthy"
        } else {
            "degraded"
        };
        format!("{{\"status\":\"{status}\",\"postgresql\":\"{postgres}\",\"redis\":\"{redis}\"}}")
    }

    pub fn prometheus(&self, storage_backend: &str) -> String {
        let mut output = String::with_capacity(16 * 1024);
        self.append_storage_latencies(&mut output);
        self.append_read_pool_usage(&mut output);
        self.append_request_stages(&mut output);
        metric_header(
            &mut output,
            "dbproxy_live",
            "DBProxy process liveness",
            "gauge",
        );
        writeln!(output, "dbproxy_live {}", u8::from(self.is_live())).unwrap();
        metric_header(&mut output, "dbproxy_ready", "DBProxy readiness", "gauge");
        writeln!(output, "dbproxy_ready {}", u8::from(self.is_ready())).unwrap();
        if self.dependency_readiness_required.load(Ordering::Acquire) {
            metric_header(
                &mut output,
                "dbproxy_dependency_up",
                "Whether a required DBProxy storage dependency is reachable",
                "gauge",
            );
            writeln!(
                output,
                "dbproxy_dependency_up{{dependency=\"postgresql\"}} {}",
                u8::from(self.postgres_dependency_up.load(Ordering::Acquire))
            )
            .unwrap();
            writeln!(
                output,
                "dbproxy_dependency_up{{dependency=\"redis\"}} {}",
                u8::from(self.redis_dependency_up.load(Ordering::Acquire))
            )
            .unwrap();
        }
        metric_header(
            &mut output,
            "dbproxy_uptime_seconds",
            "DBProxy process uptime",
            "gauge",
        );
        writeln!(
            output,
            "dbproxy_uptime_seconds {:.3}",
            self.started_at.elapsed().as_secs_f64()
        )
        .unwrap();
        metric_header(
            &mut output,
            "dbproxy_build_info",
            "DBProxy build and storage information",
            "gauge",
        );
        writeln!(
            output,
            "dbproxy_build_info{{version=\"{}\",storage_backend=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION"),
            storage_backend
        )
        .unwrap();
        write_atomic_metric(
            &mut output,
            "dbproxy_connections_total",
            "Admitted DBProxy TCP connections including handshakes",
            "counter",
            &self.accepted_connections,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_connections_active",
            "Current DBProxy TCP connections",
            "gauge",
            &self.active_connections,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_connection_errors_total",
            "DBProxy TCP connections closed with an error",
            "counter",
            &self.connection_errors,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_connections_rejected_total",
            "Connections closed before handshake because all slots are occupied",
            "counter",
            &self.rejected_connections,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_connections_limit",
            "Configured maximum admitted TCP connections including handshakes",
            "gauge",
            &self.connection_limit,
        );
        metric_header(
            &mut output,
            "dbproxy_handshake_rejections_total",
            "Rejected DBProxy handshakes by bounded reason",
            "counter",
        );
        for (index, reason) in [
            "protocol_mismatch",
            "unauthorized",
            "invalid_client",
            "unsupported_capability",
        ]
        .iter()
        .enumerate()
        {
            writeln!(
                output,
                "dbproxy_handshake_rejections_total{{reason=\"{reason}\"}} {}",
                self.handshake_rejections[index].load(Ordering::Relaxed)
            )
            .unwrap();
        }
        write_atomic_metric(
            &mut output,
            "dbproxy_requests_in_flight",
            "Current DBProxy RPC requests",
            "gauge",
            &self.requests_in_flight,
        );

        write_atomic_metric(
            &mut output,
            "dbproxy_cache_hits_total",
            "Redis cache results served without waiting for an authoritative lookup",
            "counter",
            &self.cache_hits,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_misses_total",
            "Initial Redis snapshot cache misses",
            "counter",
            &self.cache_misses,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_read_errors_total",
            "Redis snapshot cache read or decode errors",
            "counter",
            &self.cache_read_errors,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_writes_total",
            "Successful Redis snapshot cache writes",
            "counter",
            &self.cache_writes,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_write_errors_total",
            "Redis snapshot cache write or delete errors",
            "counter",
            &self.cache_write_errors,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_negative_hits_total",
            "Redis negative cache hits",
            "counter",
            &self.cache_negative_hits,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_stale_hits_total",
            "Stale Redis snapshot cache entries served while refreshing",
            "counter",
            &self.cache_stale_hits,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_negative_writes_total",
            "Negative cache entries written to Redis",
            "counter",
            &self.cache_negative_writes,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_refresh_started_total",
            "Background cache refreshes started",
            "counter",
            &self.cache_refresh_started,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_refresh_completed_total",
            "Background cache refreshes completed successfully",
            "counter",
            &self.cache_refresh_completed,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_refresh_errors_total",
            "Background cache refresh errors",
            "counter",
            &self.cache_refresh_errors,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_postgres_fallbacks_total",
            "PostgreSQL fallback attempts after a Redis cache miss",
            "counter",
            &self.postgres_fallbacks,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_postgres_fallback_errors_total",
            "PostgreSQL fallback read errors",
            "counter",
            &self.postgres_fallback_errors,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_postgres_fallback_timeouts_total",
            "PostgreSQL fallback reads that exceeded the configured timeout",
            "counter",
            &self.postgres_fallback_timeouts,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_postgres_fallback_circuit_open_total",
            "PostgreSQL fallback requests rejected while the circuit was open",
            "counter",
            &self.postgres_fallback_circuit_open,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_fallback_lock_acquired_total",
            "Redis distributed locks acquired for PostgreSQL cache fallbacks",
            "counter",
            &self.cache_fallback_lock_acquired,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_fallback_lock_contention_total",
            "Redis distributed lock acquisition contentions",
            "counter",
            &self.cache_fallback_lock_contention,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_fallback_lock_timeouts_total",
            "Redis distributed lock waits that expired before acquisition",
            "counter",
            &self.cache_fallback_lock_timeouts,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_fallback_lock_errors_total",
            "Redis distributed lock command or recheck errors",
            "counter",
            &self.cache_fallback_lock_errors,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_cache_fallback_lock_release_errors_total",
            "Redis distributed lock release errors",
            "counter",
            &self.cache_fallback_lock_release_errors,
        );

        metric_header(
            &mut output,
            "dbproxy_rpc_requests_total",
            "DBProxy RPC requests by operation",
            "counter",
        );
        metric_header(
            &mut output,
            "dbproxy_rpc_failures_total",
            "DBProxy RPC failures by operation",
            "counter",
        );
        metric_header(
            &mut output,
            "dbproxy_rpc_records_total",
            "Logical records processed by DBProxy RPC operations",
            "counter",
        );
        metric_header(
            &mut output,
            "dbproxy_rpc_payload_bytes_total",
            "Binary request payload and transaction result bytes by operation",
            "counter",
        );
        metric_header(
            &mut output,
            "dbproxy_rpc_duration_seconds",
            "DBProxy RPC duration by operation",
            "histogram",
        );
        metric_header(
            &mut output,
            "dbproxy_rpc_errors_total",
            "DBProxy RPC errors by operation and bounded error code",
            "counter",
        );
        for operation in RpcOperation::ALL {
            let name = operation.name();
            let metric = &self.operations[operation.index()];
            let requests = metric.requests.load(Ordering::Relaxed);
            writeln!(
                output,
                "dbproxy_rpc_requests_total{{operation=\"{name}\"}} {requests}"
            )
            .unwrap();
            writeln!(
                output,
                "dbproxy_rpc_failures_total{{operation=\"{name}\"}} {}",
                metric.failures.load(Ordering::Relaxed)
            )
            .unwrap();
            writeln!(
                output,
                "dbproxy_rpc_records_total{{operation=\"{name}\"}} {}",
                metric.records.load(Ordering::Relaxed)
            )
            .unwrap();
            writeln!(
                output,
                "dbproxy_rpc_payload_bytes_total{{operation=\"{name}\"}} {}",
                metric.payload_bytes.load(Ordering::Relaxed)
            )
            .unwrap();
            for (index, bound) in DURATION_BUCKETS_SECONDS.iter().enumerate() {
                writeln!(
                    output,
                    "dbproxy_rpc_duration_seconds_bucket{{operation=\"{name}\",le=\"{bound}\"}} {}",
                    metric.duration_buckets[index].load(Ordering::Relaxed)
                )
                .unwrap();
            }
            writeln!(
                output,
                "dbproxy_rpc_duration_seconds_bucket{{operation=\"{name}\",le=\"+Inf\"}} {requests}"
            )
            .unwrap();
            writeln!(
                output,
                "dbproxy_rpc_duration_seconds_sum{{operation=\"{name}\"}} {:.6}",
                metric.duration_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0
            )
            .unwrap();
            writeln!(
                output,
                "dbproxy_rpc_duration_seconds_count{{operation=\"{name}\"}} {requests}"
            )
            .unwrap();
            for (index, code) in ERROR_CODE_NAMES.iter().enumerate() {
                writeln!(
                    output,
                    "dbproxy_rpc_errors_total{{operation=\"{name}\",code=\"{code}\"}} {}",
                    metric.error_codes[index].load(Ordering::Relaxed)
                )
                .unwrap();
            }
        }
        write_atomic_metric(
            &mut output,
            "dbproxy_receipt_cleanup_batches_total",
            "Ordinary receipt cleanup batches",
            "counter",
            &self.receipt_cleanup_batches,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_receipt_cleanup_deleted_total",
            "Ordinary receipt cleanup deleted",
            "counter",
            &self.receipt_cleanup_deleted,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_receipt_cleanup_failures_total",
            "Ordinary receipt cleanup failures",
            "counter",
            &self.receipt_cleanup_failures,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_operation_retirement_batches_total",
            "Multi-record transaction receipt retirement batches",
            "counter",
            &self.operation_retirement_batches,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_operation_retirement_retired_total",
            "Multi-record transaction receipts retired",
            "counter",
            &self.operation_retirement_retired,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_operation_retirement_failures_total",
            "Multi-record transaction receipt retirement failures",
            "counter",
            &self.operation_retirement_failures,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_operation_marker_purge_batches_total",
            "Retired operation marker purge batches",
            "counter",
            &self.operation_marker_purge_batches,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_operation_marker_purge_deleted_total",
            "Retired operation markers deleted after their retention",
            "counter",
            &self.operation_marker_purge_deleted,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_operation_marker_purge_failures_total",
            "Retired operation marker purge failures",
            "counter",
            &self.operation_marker_purge_failures,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_streams_active",
            "Active producer watermark streams across this tenant",
            "gauge",
            &self.producer_streams_active,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_max_unacked_window_width",
            "Maximum unacknowledged sequence window width across producer streams",
            "gauge",
            &self.producer_max_unacked_window_width,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_unacked_results",
            "Total active unacknowledged producer stream results",
            "gauge",
            &self.producer_unacked_results,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_purgeable_results",
            "Committed retired producer stream results eligible for bounded purge",
            "gauge",
            &self.producer_purgeable_results,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_max_watermark_stall_seconds",
            "Maximum age of the oldest unacknowledged producer stream result across active streams",
            "gauge",
            &AtomicMilliseconds(&self.producer_max_watermark_stall_ms),
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_expired_rejections_total",
            "Producer stream requests rejected with OPERATION_EXPIRED",
            "counter",
            &self.producer_expired_rejections,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_digest_conflicts_total",
            "Producer stream writes rejected due to canonical request_digest conflict",
            "counter",
            &self.producer_digest_conflicts,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_fenced_rejections_total",
            "Producer stream requests rejected due to stale or unauthorized owner_epoch",
            "counter",
            &self.producer_fenced_rejections,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_window_rejections_total",
            "Producer stream requests rejected for exceeding max_unacked_window or unallocated epoch",
            "counter",
            &self.producer_window_rejections,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_observed_expired_predictions_total",
            "Observe-only producer stream requests hitting predicted watermark without rejection",
            "counter",
            &self.producer_observed_expired_predictions,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_result_purge_batches_total",
            "Retired producer result purge batches",
            "counter",
            &self.producer_result_purge_batches,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_result_purge_deleted_total",
            "Retired producer results physically deleted",
            "counter",
            &self.producer_result_purge_deleted,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_result_purge_failures_total",
            "Retired producer result purge batch failures",
            "counter",
            &self.producer_result_purge_failures,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_sealed_epoch_purge_batches_total",
            "Expired producer sealed epoch purge batches",
            "counter",
            &self.producer_sealed_epoch_purge_batches,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_sealed_epoch_purge_deleted_total",
            "Expired producer sealed epoch history rows physically deleted",
            "counter",
            &self.producer_sealed_epoch_purge_deleted,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_producer_sealed_epoch_purge_failures_total",
            "Expired producer sealed epoch purge batch failures",
            "counter",
            &self.producer_sealed_epoch_purge_failures,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_fact_archive_verified_cold_partitions",
            "Verified cold archive partitions (verified and detached)",
            "gauge",
            &self.fact_archive_verified_cold_partitions,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_fact_archive_detached_cold_partitions",
            "Detached cold archive partitions whose hot copies have been released",
            "gauge",
            &self.fact_archive_detached_cold_partitions,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_fact_archive_hot_table_bytes",
            "Physical hot table bytes occupied by archive-managed append facts",
            "gauge",
            &self.fact_archive_hot_table_bytes,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_fact_archive_hot_index_bytes",
            "Physical hot index bytes occupied by archive-managed append facts and permanent index",
            "gauge",
            &self.fact_archive_hot_index_bytes,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_fact_archive_cold_copy_bytes",
            "Cold archive copy bytes stored outside the hot database",
            "gauge",
            &self.fact_archive_cold_copy_bytes,
        );
        metric_header(
            &mut output,
            "dbproxy_lease_grants_total",
            "Fresh authoritative lease grants by bounded kind (initial or takeover)",
            "counter",
        );
        writeln!(
            output,
            "dbproxy_lease_grants_total{{kind=\"initial\"}} {}",
            self.lease_grants_initial.load(Ordering::Relaxed)
        )
        .unwrap();
        writeln!(
            output,
            "dbproxy_lease_grants_total{{kind=\"takeover\"}} {}",
            self.lease_grants_takeover.load(Ordering::Relaxed)
        )
        .unwrap();
        write_atomic_metric(
            &mut output,
            "dbproxy_lease_takeovers_total",
            "Authoritative lease takeovers that advanced a resource epoch beyond 1",
            "counter",
            &self.lease_grants_takeover,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_lease_activations_total",
            "Fresh lease activations transitioning pending to active",
            "counter",
            &self.lease_activations,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_lease_renews_total",
            "Fresh authoritative lease renewals",
            "counter",
            &self.lease_renews,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_lease_releases_total",
            "Fresh authoritative lease releases",
            "counter",
            &self.lease_releases,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_lease_era_rotations_total",
            "Lease authority era rotations completed",
            "counter",
            &self.lease_era_rotations,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_lease_fenced_total",
            "Lease operations and protected writes rejected with LEASE_FENCED",
            "counter",
            &self.lease_fenced,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_lease_conflict_total",
            "Lease requests rejected with LEASE_CONFLICT",
            "counter",
            &self.lease_conflicts,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_lease_request_purge_batches_total",
            "Expired lease request receipt purge batches",
            "counter",
            &self.lease_request_purge_batches,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_lease_request_purge_deleted_total",
            "Expired lease request receipts physically deleted",
            "counter",
            &self.lease_request_purge_deleted,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_lease_request_purge_failures_total",
            "Expired lease request receipt purge batch failures",
            "counter",
            &self.lease_request_purge_failures,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_lease_authority_unavailable_total",
            "Lease operations and protected writes rejected because lease authority is unavailable",
            "counter",
            &self.lease_authority_unavailable,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_lease_result_unknown_total",
            "Lease mutations and lease-fenced writes whose outcome became unknown to the caller",
            "counter",
            &self.lease_result_unknown,
        );
        metric_header(
            &mut output,
            "dbproxy_lease_grant_duration_seconds",
            "Latency of fresh authoritative lease grants",
            "histogram",
        );
        let grant_count = self.lease_grant_duration_count.load(Ordering::Relaxed);
        for (index, bound) in DURATION_BUCKETS_SECONDS.iter().enumerate() {
            writeln!(
                output,
                "dbproxy_lease_grant_duration_seconds_bucket{{le=\"{bound}\"}} {}",
                self.lease_grant_duration_buckets[index].load(Ordering::Relaxed)
            )
            .unwrap();
        }
        writeln!(
            output,
            "dbproxy_lease_grant_duration_seconds_bucket{{le=\"+Inf\"}} {grant_count}"
        )
        .unwrap();
        writeln!(
            output,
            "dbproxy_lease_grant_duration_seconds_sum {:.6}",
            self.lease_grant_duration_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0
        )
        .unwrap();
        writeln!(
            output,
            "dbproxy_lease_grant_duration_seconds_count {grant_count}"
        )
        .unwrap();
        metric_header(
            &mut output,
            "dbproxy_lease_takeover_duration_seconds",
            "Elapsed time from takeover AcquireLease to ActivateLease",
            "histogram",
        );
        let takeover_count = self.lease_takeover_duration_count.load(Ordering::Relaxed);
        for (index, bound) in DURATION_BUCKETS_SECONDS.iter().enumerate() {
            writeln!(
                output,
                "dbproxy_lease_takeover_duration_seconds_bucket{{le=\"{bound}\"}} {}",
                self.lease_takeover_duration_buckets[index].load(Ordering::Relaxed)
            )
            .unwrap();
        }
        writeln!(
            output,
            "dbproxy_lease_takeover_duration_seconds_bucket{{le=\"+Inf\"}} {takeover_count}"
        )
        .unwrap();
        writeln!(
            output,
            "dbproxy_lease_takeover_duration_seconds_sum {:.6}",
            self.lease_takeover_duration_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0
        )
        .unwrap();
        writeln!(
            output,
            "dbproxy_lease_takeover_duration_seconds_count {takeover_count}"
        )
        .unwrap();
        metric_header(
            &mut output,
            "dbproxy_backlog_polls_total",
            "Snapshot backlog worker outcomes",
            "counter",
        );
        writeln!(
            output,
            "dbproxy_backlog_polls_total{{result=\"committed\"}} {}",
            self.backlog_committed.load(Ordering::Relaxed)
        )
        .unwrap();
        writeln!(
            output,
            "dbproxy_backlog_polls_total{{result=\"quarantined\"}} {}",
            self.backlog_quarantined_polls.load(Ordering::Relaxed)
        )
        .unwrap();
        writeln!(
            output,
            "dbproxy_backlog_polls_total{{result=\"empty\"}} {}",
            self.backlog_empty_polls.load(Ordering::Relaxed)
        )
        .unwrap();
        writeln!(
            output,
            "dbproxy_backlog_polls_total{{result=\"failure\"}} {}",
            self.backlog_failures.load(Ordering::Relaxed)
        )
        .unwrap();
        write_atomic_metric(
            &mut output,
            "dbproxy_backlog_quarantined_items_total",
            "Total snapshot backlog items isolated into quarantine by workers",
            "counter",
            &self.backlog_quarantined_items,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_backlog_processing_seconds_total",
            "Total time spent polling and committing snapshot backlog work",
            "counter",
            &AtomicSeconds(&self.backlog_duration_micros),
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_backlog_pending",
            "Current Redis snapshot backlog items waiting for PostgreSQL",
            "gauge",
            &self.backlog_pending,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_backlog_processing",
            "Current Redis snapshot backlog items leased by workers",
            "gauge",
            &self.backlog_processing,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_backlog_quarantined",
            "Current quarantined Redis snapshot backlog items",
            "gauge",
            &self.backlog_quarantined,
        );
        write_atomic_metric(
            &mut output,
            "dbproxy_backlog_oldest_pending_age_seconds",
            "Age of the oldest pending Redis snapshot backlog item",
            "gauge",
            &AtomicMilliseconds(&self.backlog_oldest_pending_age_ms),
        );
        write_queue_metrics(
            &mut output,
            "cache_repair",
            "PostgreSQL durable cache repair queue",
            DurableQueueMetricRefs {
                results: &self.cache_repair_results,
                pending: &self.cache_repair_pending,
                processing: &self.cache_repair_processing,
                dead_lettered: &self.cache_repair_dead_lettered,
                oldest_age_ms: &self.cache_repair_oldest_age_ms,
            },
        );
        write_queue_metrics(
            &mut output,
            "outbox",
            "PostgreSQL transactional outbox",
            DurableQueueMetricRefs {
                results: &self.outbox_results,
                pending: &self.outbox_pending,
                processing: &self.outbox_processing,
                dead_lettered: &self.outbox_dead_lettered,
                oldest_age_ms: &self.outbox_oldest_age_ms,
            },
        );
        if let Some(relay) = self
            .outbox_relay
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            output.push_str(&relay.render());
        }
        output
    }
}

pub(crate) enum BacklogMetricResult {
    Committed,
    Quarantined,
    Empty,
    Failure,
}

#[derive(Clone, Copy)]
pub(crate) enum DurableQueueMetricKind {
    CacheRepair,
    Outbox,
}

#[derive(Clone, Copy)]
pub(crate) enum DurableQueueMetricResult {
    Committed,
    RetryScheduled,
    DeadLettered,
    LeaseLost,
    Empty,
    Failure,
    /// PostgreSQL 死锁或序列化冲突回滚了本轮，按失败退避重试；与 `Failure` 分开计数以便告警。
    /// A deadlock/serialization rollback retried with the failure backoff, counted apart from
    /// `Failure` so alerts can still see it after the log moved to WARN.
    RetryableConflict,
}

pub(crate) enum HandshakeRejection {
    ProtocolMismatch,
    Unauthorized,
    InvalidClient,
    UnsupportedCapability,
}

const ERROR_CODE_NAMES: [&str; 19] = [
    "invalid_request",
    "unauthorized",
    "protocol_mismatch",
    "revision_conflict",
    "idempotency_conflict",
    "operation_conflict",
    "trade_conflict",
    "ledger_conflict",
    "outbox_conflict",
    "storage_unavailable",
    "internal",
    "operation_expired",
    "unsupported_capability",
    "producer_fenced",
    "producer_watermark_conflict",
    "producer_window_exceeded",
    "lease_fenced",
    "lease_conflict",
    "lease_authority_unavailable",
];

// 顺序与 `DurableQueueMetricResult` 的判别值一致。 / Order matches `DurableQueueMetricResult`.
const DURABLE_QUEUE_RESULT_NAMES: [&str; 7] = [
    "committed",
    "retry_scheduled",
    "dead_lettered",
    "lease_lost",
    "empty",
    "failure",
    "retryable_conflict",
];

struct DurableQueueMetricRefs<'a> {
    results: &'a [AtomicU64; DURABLE_QUEUE_RESULT_NAMES.len()],
    pending: &'a AtomicU64,
    processing: &'a AtomicU64,
    dead_lettered: &'a AtomicU64,
    oldest_age_ms: &'a AtomicU64,
}

fn write_queue_metrics(
    output: &mut String,
    prefix: &str,
    help_prefix: &str,
    metrics: DurableQueueMetricRefs<'_>,
) {
    let attempts = format!("dbproxy_{prefix}_worker_polls_total");
    metric_header(
        output,
        &attempts,
        &format!("{help_prefix} worker outcomes"),
        "counter",
    );
    for (index, result) in DURABLE_QUEUE_RESULT_NAMES.iter().enumerate() {
        writeln!(
            output,
            "{attempts}{{result=\"{result}\"}} {}",
            metrics.results[index].load(Ordering::Relaxed)
        )
        .unwrap();
    }
    write_atomic_metric(
        output,
        &format!("dbproxy_{prefix}_pending"),
        &format!("{help_prefix} items ready or waiting for retry"),
        "gauge",
        metrics.pending,
    );
    write_atomic_metric(
        output,
        &format!("dbproxy_{prefix}_processing"),
        &format!("{help_prefix} items currently leased"),
        "gauge",
        metrics.processing,
    );
    write_atomic_metric(
        output,
        &format!("dbproxy_{prefix}_dead_lettered"),
        &format!("{help_prefix} dead-letter items"),
        "gauge",
        metrics.dead_lettered,
    );
    write_atomic_metric(
        output,
        &format!("dbproxy_{prefix}_oldest_age_seconds"),
        &format!("Age of the oldest active {help_prefix} item"),
        "gauge",
        &AtomicMilliseconds(metrics.oldest_age_ms),
    );
}

fn error_code_index(code: wire::ErrorCode) -> usize {
    match code {
        wire::ErrorCode::InvalidRequest => 0,
        wire::ErrorCode::Unauthorized => 1,
        wire::ErrorCode::ProtocolMismatch => 2,
        wire::ErrorCode::RevisionConflict => 3,
        wire::ErrorCode::IdempotencyConflict => 4,
        wire::ErrorCode::OperationConflict => 5,
        wire::ErrorCode::TradeConflict => 6,
        wire::ErrorCode::LedgerConflict => 7,
        wire::ErrorCode::OutboxConflict => 8,
        wire::ErrorCode::StorageUnavailable => 9,
        wire::ErrorCode::Internal | wire::ErrorCode::Unspecified => 10,
        wire::ErrorCode::OperationExpired => 11,
        wire::ErrorCode::UnsupportedCapability => 12,
        wire::ErrorCode::ProducerFenced => 13,
        wire::ErrorCode::ProducerWatermarkConflict => 14,
        wire::ErrorCode::ProducerWindowExceeded => 15,
        wire::ErrorCode::LeaseFenced => 16,
        wire::ErrorCode::LeaseConflict => 17,
        wire::ErrorCode::LeaseAuthorityUnavailable => 18,
    }
}

fn metric_header(output: &mut String, name: &str, help: &str, kind: &str) {
    writeln!(output, "# HELP {name} {help}").unwrap();
    writeln!(output, "# TYPE {name} {kind}").unwrap();
}

fn write_atomic_metric(
    output: &mut String,
    name: &str,
    help: &str,
    kind: &str,
    value: &impl AtomicMetricValue,
) {
    metric_header(output, name, help, kind);
    writeln!(output, "{name} {}", value.metric_value()).unwrap();
}

trait AtomicMetricValue {
    fn metric_value(&self) -> String;
}

impl AtomicMetricValue for AtomicU64 {
    fn metric_value(&self) -> String {
        self.load(Ordering::Relaxed).to_string()
    }
}

struct AtomicSeconds<'a>(&'a AtomicU64);

impl AtomicMetricValue for AtomicSeconds<'_> {
    fn metric_value(&self) -> String {
        format!("{:.6}", self.0.load(Ordering::Relaxed) as f64 / 1_000_000.0)
    }
}

struct AtomicMilliseconds<'a>(&'a AtomicU64);

impl AtomicMetricValue for AtomicMilliseconds<'_> {
    fn metric_value(&self) -> String {
        format!("{:.3}", self.0.load(Ordering::Relaxed) as f64 / 1_000.0)
    }
}

pub struct ObservabilityServer {
    local_addr: SocketAddr,
    task: JoinHandle<()>,
}

pub(crate) fn validate_binding(address: SocketAddr, allow_non_loopback: bool) -> io::Result<()> {
    let ip = match address.ip() {
        std::net::IpAddr::V6(ip) => ip
            .to_ipv4_mapped()
            .map_or(std::net::IpAddr::V6(ip), std::net::IpAddr::V4),
        ip => ip,
    };
    if ip.is_loopback() {
        return Ok(());
    }
    if !allow_non_loopback {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "observability.listenAddr requires allowNonLoopback=true for a protected non-loopback binding",
        ));
    }
    let allowed = match ip {
        std::net::IpAddr::V4(ip) => ip.is_private() || ip.is_link_local() || ip.is_unspecified(),
        std::net::IpAddr::V6(ip) => {
            ip.is_unique_local() || ip.is_unicast_link_local() || ip.is_unspecified()
        }
    };
    if !allowed {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "observability.listenAddr must be loopback, a private management address, or an explicitly protected wildcard binding",
        ));
    }
    Ok(())
}

impl ObservabilityServer {
    pub async fn start(
        listen_addr: SocketAddr,
        metrics: Arc<DbProxyMetrics>,
        storage_backend: &'static str,
        shutdown: watch::Receiver<bool>,
    ) -> io::Result<Self> {
        Self::start_with_binding_policy(listen_addr, false, metrics, storage_backend, shutdown)
            .await
    }

    pub async fn start_with_binding_policy(
        listen_addr: SocketAddr,
        allow_non_loopback: bool,
        metrics: Arc<DbProxyMetrics>,
        storage_backend: &'static str,
        mut shutdown: watch::Receiver<bool>,
    ) -> io::Result<Self> {
        validate_binding(listen_addr, allow_non_loopback)?;
        let listener = TcpListener::bind(listen_addr).await?;
        let local_addr = listener.local_addr()?;
        let task = tokio::spawn(async move {
            let slots = Arc::new(Semaphore::new(MAX_OBSERVABILITY_CONNECTIONS));
            let mut connections = JoinSet::new();
            loop {
                while connections.try_join_next().is_some() {}
                tokio::select! {
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() { break; }
                    }
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _)) => {
                                let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
                                    drop(stream);
                                    continue;
                                };
                                let metrics = Arc::clone(&metrics);
                                connections.spawn(async move {
                                    let _permit = permit;
                                    match timeout(
                                        OBSERVABILITY_REQUEST_TIMEOUT,
                                        serve_http(stream, &metrics, storage_backend),
                                    )
                                    .await
                                    {
                                        Ok(Ok(())) => {}
                                        Ok(Err(error)) => {
                                            tracing::debug!(%error, "DBProxy observability connection failed");
                                        }
                                        Err(_) => {
                                            tracing::debug!("DBProxy observability request timed out");
                                        }
                                    }
                                });
                            }
                            Err(error) => match crate::classify_accept_error(&error) {
                                crate::AcceptErrorAction::RetryImmediately => {
                                    tracing::debug!(%error, "DBProxy observability listener discarded transient peer accept error");
                                    continue;
                                }
                                crate::AcceptErrorAction::Backoff => {
                                    tracing::warn!(%error, "DBProxy observability listener resource-constrained on accept; backing off");
                                    tokio::select! {
                                        changed = shutdown.changed() => {
                                            if changed.is_err() || *shutdown.borrow() { break; }
                                        }
                                        _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                                    }
                                    continue;
                                }
                                crate::AcceptErrorAction::Permanent => {
                                    tracing::error!(%error, "DBProxy observability listener failed");
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            if timeout(OBSERVABILITY_SHUTDOWN_GRACE, async {
                while connections.join_next().await.is_some() {}
            })
            .await
            .is_err()
            {
                connections.abort_all();
                while connections.join_next().await.is_some() {}
            }
        });
        Ok(Self { local_addr, task })
    }

    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn stop(self) {
        let _ = self.task.await;
    }
}

async fn serve_http(
    mut stream: TcpStream,
    metrics: &DbProxyMetrics,
    storage_backend: &str,
) -> io::Result<()> {
    let path = read_path(&mut stream).await?;
    let (status, content_type, body) = match path.as_str() {
        "/live" if metrics.is_live() => (
            "200 OK",
            "application/json",
            "{\"status\":\"live\"}".to_string(),
        ),
        "/live" => (
            "503 Service Unavailable",
            "application/json",
            "{\"status\":\"stopped\"}".to_string(),
        ),
        "/ready" if metrics.is_ready() => (
            "200 OK",
            "application/json",
            "{\"status\":\"ready\"}".to_string(),
        ),
        "/ready" => (
            "503 Service Unavailable",
            "application/json",
            "{\"status\":\"not-ready\"}".to_string(),
        ),
        "/dependencies" if metrics.dependencies_healthy() => {
            ("200 OK", "application/json", metrics.dependencies_json())
        }
        "/dependencies" => (
            "503 Service Unavailable",
            "application/json",
            metrics.dependencies_json(),
        ),
        "/metrics" => (
            "200 OK",
            "text/plain; version=0.0.4",
            metrics.prometheus(storage_backend),
        ),
        _ => (
            "404 Not Found",
            "application/json",
            "{\"status\":\"not-found\"}".to_string(),
        ),
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nCache-Control: no-store\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}

async fn read_path(stream: &mut TcpStream) -> io::Result<String> {
    let mut bytes = Vec::with_capacity(512);
    loop {
        if bytes.len() > MAX_HTTP_REQUEST_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "HTTP request is too large",
            ));
        }
        let remaining = (MAX_HTTP_REQUEST_BYTES + 1).saturating_sub(bytes.len());
        let mut chunk = [0_u8; 512];
        let to_read = remaining.min(chunk.len());
        let length = stream.read(&mut chunk[..to_read]).await?;
        if length == 0 {
            break;
        }
        bytes.extend_from_slice(&chunk[..length]);
        if bytes.len() > MAX_HTTP_REQUEST_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "HTTP request is too large",
            ));
        }
        if bytes.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    let header = std::str::from_utf8(&bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "HTTP header is not UTF-8"))?;
    let mut request = header.lines().next().unwrap_or_default().split_whitespace();
    if request.next() != Some("GET") {
        return Ok(String::new());
    }
    Ok(request.next().unwrap_or_default().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prometheus_output_uses_bounded_labels_and_histograms() {
        let metrics = DbProxyMetrics::default();
        metrics.mark_ready();
        metrics.request_started();
        metrics.request_finished(
            RpcOperation::LoadMultiSnapshot,
            30,
            4,
            Duration::from_millis(4),
            Some(wire::ErrorCode::StorageUnavailable),
        );
        metrics.storage_metrics_updated(StorageMetricsSnapshot {
            cache_hits: 7,
            cache_misses: 3,
            cache_read_errors: 1,
            cache_writes: 5,
            cache_write_errors: 2,
            cache_negative_hits: 8,
            cache_stale_hits: 9,
            cache_negative_writes: 10,
            cache_refresh_started: 11,
            cache_refresh_completed: 12,
            cache_refresh_errors: 13,
            postgres_fallbacks: 3,
            postgres_fallback_errors: 1,
            postgres_fallback_timeouts: 1,
            postgres_fallback_circuit_open: 2,
            cache_fallback_lock_acquired: 3,
            cache_fallback_lock_contention: 4,
            cache_fallback_lock_timeouts: 5,
            cache_fallback_lock_errors: 6,
            cache_fallback_lock_release_errors: 7,
        });
        metrics.backlog_depth_updated(4, 2, 1, Some(2_500));
        metrics.durable_queue_finished(
            DurableQueueMetricKind::CacheRepair,
            DurableQueueMetricResult::RetryScheduled,
        );
        metrics.cache_repair_depth_updated(5, 1, 2, Some(3_500));
        metrics.durable_queue_finished(
            DurableQueueMetricKind::Outbox,
            DurableQueueMetricResult::Committed,
        );
        for _ in 0..2 {
            metrics.durable_queue_finished(
                DurableQueueMetricKind::Outbox,
                DurableQueueMetricResult::RetryableConflict,
            );
        }
        metrics.durable_queue_finished(
            DurableQueueMetricKind::Outbox,
            DurableQueueMetricResult::Failure,
        );
        metrics.outbox_depth_updated(6, 2, 1, Some(4_500));
        let output = metrics.prometheus("memory");
        assert!(output.contains("dbproxy_ready 1"));
        assert!(output.contains("dbproxy_rpc_records_total{operation=\"load_multi_snapshot\"} 30"));
        assert!(
            output.contains("dbproxy_rpc_payload_bytes_total{operation=\"load_multi_snapshot\"} 4")
        );
        assert!(output.contains("dbproxy_rpc_errors_total{operation=\"load_multi_snapshot\",code=\"storage_unavailable\"} 1"));
        assert!(output.contains(
            "dbproxy_rpc_duration_seconds_bucket{operation=\"load_multi_snapshot\",le=\"0.005\"} 1"
        ));
        assert!(output.contains("dbproxy_cache_hits_total 7"));
        assert!(output.contains("dbproxy_cache_read_errors_total 1"));
        assert!(output.contains("dbproxy_cache_negative_hits_total 8"));
        assert!(output.contains("dbproxy_cache_stale_hits_total 9"));
        assert!(output.contains("dbproxy_cache_negative_writes_total 10"));
        assert!(output.contains("dbproxy_cache_refresh_started_total 11"));
        assert!(output.contains("dbproxy_cache_refresh_completed_total 12"));
        assert!(output.contains("dbproxy_cache_refresh_errors_total 13"));
        assert!(output.contains("dbproxy_postgres_fallback_timeouts_total 1"));
        assert!(output.contains("dbproxy_postgres_fallback_circuit_open_total 2"));
        assert!(output.contains("dbproxy_cache_fallback_lock_acquired_total 3"));
        assert!(output.contains("dbproxy_cache_fallback_lock_contention_total 4"));
        assert!(output.contains("dbproxy_backlog_pending 4"));
        assert!(output.contains("dbproxy_backlog_quarantined 1"));
        assert!(output.contains("dbproxy_backlog_oldest_pending_age_seconds 2.500"));
        assert!(
            output
                .contains("dbproxy_cache_repair_worker_polls_total{result=\"retry_scheduled\"} 1")
        );
        assert!(output.contains("dbproxy_cache_repair_pending 5"));
        assert!(output.contains("dbproxy_cache_repair_dead_lettered 2"));
        assert!(output.contains("dbproxy_cache_repair_oldest_age_seconds 3.500"));
        assert!(output.contains("dbproxy_outbox_worker_polls_total{result=\"committed\"} 1"));
        // 可重试冲突与普通失败分开计数。 / Retryable conflicts are counted apart from failures.
        assert!(
            output.contains("dbproxy_outbox_worker_polls_total{result=\"retryable_conflict\"} 2")
        );
        assert!(output.contains("dbproxy_outbox_worker_polls_total{result=\"failure\"} 1"));
        assert!(
            output.contains(
                "dbproxy_cache_repair_worker_polls_total{result=\"retryable_conflict\"} 0"
            )
        );
        assert!(output.contains("dbproxy_outbox_pending 6"));
        assert!(output.contains("dbproxy_outbox_dead_lettered 1"));
        assert!(output.contains("dbproxy_outbox_oldest_age_seconds 4.500"));
        assert!(!output.contains("hot-key"));
    }

    #[tokio::test]
    async fn direct_observability_api_rejects_wildcard_without_opt_in() {
        let (_shutdown, receiver) = watch::channel(false);
        let result = ObservabilityServer::start(
            "0.0.0.0:0".parse().unwrap(),
            Arc::new(DbProxyMetrics::default()),
            "memory",
            receiver,
        )
        .await;
        assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::InvalidInput));
    }

    #[test]
    fn rpc_tail_buckets_distinguish_slow_failures_and_keep_overflow() {
        let metrics = DbProxyMetrics::default();
        for seconds in [1, 2, 3, 5, 15, 30, 31] {
            metrics.request_started();
            metrics.request_finished(
                RpcOperation::SaveSnapshot,
                1,
                0,
                Duration::from_secs(seconds),
                Some(wire::ErrorCode::StorageUnavailable),
            );
        }
        let output = metrics.prometheus("memory");
        for (bound, count) in [
            ("1", 1),
            ("2", 2),
            ("5", 4),
            ("15", 5),
            ("30", 6),
            ("+Inf", 7),
        ] {
            assert!(output.contains(&format!("dbproxy_rpc_duration_seconds_bucket{{operation=\"save_snapshot\",le=\"{bound}\"}} {count}")));
        }
        assert!(
            output.contains("dbproxy_rpc_duration_seconds_count{operation=\"save_snapshot\"} 7")
        );
        assert!(output.contains(
            "dbproxy_rpc_errors_total{operation=\"save_snapshot\",code=\"storage_unavailable\"} 7"
        ));
    }

    #[test]
    fn read_pool_usage_and_request_stages_export_with_fixed_labels() {
        use crate::request_timing::RequestStage;
        use std::time::Duration;
        let metrics = DbProxyMetrics::default();
        let output = metrics.prometheus("memory");
        assert!(output.contains("dbproxy_postgres_read_pool_capacity 0\n"));
        assert!(output.contains("dbproxy_postgres_read_pool_in_use 0\n"));
        metrics.read_pool_usage_updated(Some(tiangz_dbproxy_storage::ReadPoolUsage {
            capacity: 2,
            in_use: 1,
        }));
        metrics.request_timings.record(
            RpcOperation::LoadSnapshot,
            RequestStage::Order,
            Duration::from_millis(80),
        );
        metrics.request_timings.record(
            RpcOperation::LoadSnapshot,
            RequestStage::Handler,
            Duration::from_millis(3),
        );
        let output = metrics.prometheus("memory");
        assert!(output.contains("dbproxy_postgres_read_pool_capacity 2\n"));
        assert!(output.contains("dbproxy_postgres_read_pool_in_use 1\n"));
        assert!(output.contains(
            "dbproxy_request_stage_seconds_bucket{operation=\"load_snapshot\",stage=\"record_order_wait\",le=\"0.05\"} 0"
        ));
        assert!(output.contains(
            "dbproxy_request_stage_seconds_bucket{operation=\"load_snapshot\",stage=\"record_order_wait\",le=\"0.1\"} 1"
        ));
        assert!(output.contains(
            "dbproxy_request_stage_seconds_bucket{operation=\"load_snapshot\",stage=\"record_order_wait\",le=\"+Inf\"} 1"
        ));
        assert!(output.contains(
            "dbproxy_request_stage_seconds_count{operation=\"load_snapshot\",stage=\"record_order_wait\"} 1"
        ));
        assert!(output.contains(
            "dbproxy_request_stage_seconds_sum{operation=\"load_snapshot\",stage=\"handler\"} 0.003000"
        ));
        assert!(output.contains(
            "dbproxy_request_stage_max_seconds{operation=\"load_snapshot\",stage=\"record_order_wait\"} 0.080000"
        ));
        assert!(output.contains(
            "dbproxy_request_stage_seconds_count{operation=\"save_snapshot\",stage=\"handler\"} 0"
        ));
        // Fixed cardinality: every operation and stage is present, with no business keys.
        assert_eq!(
            output
                .matches("dbproxy_request_stage_seconds_count{")
                .count(),
            RpcOperation::ALL.len() * 3
        );
        assert_eq!(
            output.matches("dbproxy_request_stage_max_seconds{").count(),
            RpcOperation::ALL.len() * 3
        );
        metrics.read_pool_usage_updated(None);
        assert!(
            metrics
                .prometheus("memory")
                .contains("dbproxy_postgres_read_pool_capacity 0\n")
        );
    }

    #[test]
    fn storage_latency_poll_replaces_cumulative_samples_and_exports_overflow() {
        let metrics = DbProxyMetrics::default();
        let mut sample = StorageStageSnapshot {
            stage: "postgres_operation",
            buckets: [0; STORAGE_LATENCY_BOUNDS_MS.len() + 1],
            sum_micros: 31_002_000,
            in_flight: 2,
            timeouts: 3,
        };
        sample.buckets[0] = 2;
        sample.buckets[STORAGE_LATENCY_BOUNDS_MS.len()] = 1;
        metrics.storage_latencies_updated(vec![sample.clone()]);
        metrics.storage_latencies_updated(vec![sample]);
        let output = metrics.prometheus("memory");
        assert!(output.contains(
            "dbproxy_storage_stage_seconds_bucket{stage=\"postgres_operation\",le=\"0.001\"} 2"
        ));
        assert!(output.contains(
            "dbproxy_storage_stage_seconds_bucket{stage=\"postgres_operation\",le=\"+Inf\"} 3"
        ));
        assert!(
            output.contains("dbproxy_storage_stage_seconds_count{stage=\"postgres_operation\"} 3")
        );
        assert!(
            output.contains(
                "dbproxy_storage_stage_seconds_sum{stage=\"postgres_operation\"} 31.002000"
            )
        );
        assert!(output.contains("dbproxy_storage_stage_in_flight{stage=\"postgres_operation\"} 2"));
        assert!(
            output.contains("dbproxy_storage_stage_timeouts_total{stage=\"postgres_operation\"} 3")
        );
        metrics.storage_latencies_updated(Vec::new());
        assert!(
            !metrics
                .prometheus("memory")
                .contains("stage=\"postgres_operation\"")
        );
    }

    #[test]
    fn required_dependency_health_controls_readiness_and_metrics() {
        let metrics = DbProxyMetrics::default();
        metrics.require_healthy_dependencies();
        metrics.mark_ready();
        assert!(metrics.is_ready());

        metrics.redis_dependency_updated(false);
        assert!(!metrics.is_ready());
        assert_eq!(
            metrics.dependencies_json(),
            "{\"status\":\"degraded\",\"postgresql\":\"up\",\"redis\":\"down\"}"
        );
        let output = metrics.prometheus("postgresRedis");
        assert!(output.contains("dbproxy_ready 0"));
        assert!(output.contains("dbproxy_dependency_up{dependency=\"postgresql\"} 1"));
        assert!(output.contains("dbproxy_dependency_up{dependency=\"redis\"} 0"));

        metrics.redis_dependency_updated(true);
        metrics.postgres_dependency_updated(false);
        assert!(!metrics.is_ready());
        metrics.postgres_dependency_updated(true);
        assert!(metrics.is_ready());
    }

    #[tokio::test]
    async fn http_server_exposes_ready_and_prometheus_routes() {
        let metrics = Arc::new(DbProxyMetrics::default());
        metrics.mark_ready();
        let (shutdown, receiver) = watch::channel(false);
        let server = ObservabilityServer::start(
            "127.0.0.1:0".parse().unwrap(),
            Arc::clone(&metrics),
            "memory",
            receiver,
        )
        .await
        .unwrap();

        let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        let response = String::from_utf8(response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK"));
        assert!(response.contains("dbproxy_ready 1"));

        metrics.require_healthy_dependencies();
        metrics.redis_dependency_updated(false);
        let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
        stream
            .write_all(b"GET /dependencies HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        let response = String::from_utf8(response).unwrap();
        assert!(response.starts_with("HTTP/1.1 503 Service Unavailable"));
        assert!(
            response.contains("{\"status\":\"degraded\",\"postgresql\":\"up\",\"redis\":\"down\"}")
        );

        shutdown.send(true).unwrap();
        server.stop().await;
    }

    #[tokio::test]
    async fn http_server_rejects_oversized_headers_and_drains_stalled_client_on_shutdown() {
        let metrics = Arc::new(DbProxyMetrics::default());
        metrics.mark_ready();
        let (shutdown, receiver) = watch::channel(false);
        let server = ObservabilityServer::start(
            "127.0.0.1:0".parse().unwrap(),
            Arc::clone(&metrics),
            "memory",
            receiver,
        )
        .await
        .unwrap();

        // Oversized header (> 8 KiB without CRLFCRLF) should be dropped promptly.
        let mut oversized = TcpStream::connect(server.local_addr()).await.unwrap();
        let junk = vec![b'A'; 10 * 1024];
        let _ = oversized.write_all(&junk).await;
        let mut response = Vec::new();
        let read_outcome = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            oversized.read_to_end(&mut response),
        )
        .await
        .expect("oversized observability request must close promptly");
        // Server closes the socket with unread client bytes; peer sees EOF or TCP RST.
        assert!(matches!(read_outcome, Ok(0) | Err(_)));
        assert!(response.is_empty());

        // A stalled slowloris client must not hang ObservabilityServer::stop().
        let mut stalled = TcpStream::connect(server.local_addr()).await.unwrap();
        stalled.write_all(b"GET /met").await.unwrap();
        shutdown.send(true).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), server.stop())
            .await
            .expect("observability server must stop within grace even with stalled client");
        drop(stalled);
    }

    #[tokio::test]
    async fn http_server_drops_connections_beyond_concurrency_limit() {
        let metrics = Arc::new(DbProxyMetrics::default());
        metrics.mark_ready();
        let (shutdown, receiver) = watch::channel(false);
        let server = ObservabilityServer::start(
            "127.0.0.1:0".parse().unwrap(),
            Arc::clone(&metrics),
            "memory",
            receiver,
        )
        .await
        .unwrap();

        let mut held = Vec::with_capacity(super::MAX_OBSERVABILITY_CONNECTIONS);
        for _ in 0..super::MAX_OBSERVABILITY_CONNECTIONS {
            held.push(TcpStream::connect(server.local_addr()).await.unwrap());
        }
        // Yield briefly so the accept loop acquires all 64 semaphore permits.
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;

        let mut rejected = TcpStream::connect(server.local_addr()).await.unwrap();
        let _ = rejected
            .write_all(b"GET /ready HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await;
        let mut buf = Vec::new();
        let res = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            rejected.read_to_end(&mut buf),
        )
        .await
        .expect("excess observability connection must be closed promptly");
        assert!(matches!(res, Ok(0) | Err(_)));
        assert!(buf.is_empty());

        drop(held);
        shutdown.send(true).unwrap();
        server.stop().await;
    }
}
#[cfg(test)]
#[test]
fn receipt_cleanup_metrics_distinguish_deleted_empty_and_failed_batches() {
    let metrics = DbProxyMetrics::default();
    metrics.receipt_cleanup_completed(Some(500));
    metrics.receipt_cleanup_completed(Some(0));
    metrics.receipt_cleanup_completed(None);
    let text = metrics.prometheus("postgres");
    assert!(text.contains("dbproxy_receipt_cleanup_batches_total 3"));
    assert!(text.contains("dbproxy_receipt_cleanup_deleted_total 500"));
    assert!(text.contains("dbproxy_receipt_cleanup_failures_total 1"));
}

#[test]
fn operation_retirement_metrics_distinguish_retired_empty_and_failed_batches() {
    let metrics = DbProxyMetrics::default();
    metrics.operation_retirement_completed(Some(500));
    metrics.operation_retirement_completed(Some(0));
    metrics.operation_retirement_completed(None);
    let text = metrics.prometheus("postgresRedis");
    assert!(text.contains("dbproxy_operation_retirement_batches_total 3"));
    assert!(text.contains("dbproxy_operation_retirement_retired_total 500"));
    assert!(text.contains("dbproxy_operation_retirement_failures_total 1"));
}

#[test]
fn operation_marker_purge_metrics_distinguish_deleted_empty_and_failed_batches() {
    let metrics = DbProxyMetrics::default();
    metrics.operation_marker_purge_completed(Some(500));
    metrics.operation_marker_purge_completed(Some(0));
    metrics.operation_marker_purge_completed(None);
    let text = metrics.prometheus("postgresRedis");
    assert!(text.contains("dbproxy_operation_marker_purge_batches_total 3"));
    assert!(text.contains("dbproxy_operation_marker_purge_deleted_total 500"));
    assert!(text.contains("dbproxy_operation_marker_purge_failures_total 1"));
}

#[test]
fn producer_sealed_epoch_purge_metrics_distinguish_deleted_empty_and_failed_batches() {
    let metrics = DbProxyMetrics::default();
    metrics.producer_sealed_epoch_purge_completed(Some(42));
    metrics.producer_sealed_epoch_purge_completed(Some(0));
    metrics.producer_sealed_epoch_purge_completed(None);
    let text = metrics.prometheus("postgresRedis");
    assert!(text.contains("dbproxy_producer_sealed_epoch_purge_batches_total 3\n"));
    assert!(text.contains("dbproxy_producer_sealed_epoch_purge_deleted_total 42\n"));
    assert!(text.contains("dbproxy_producer_sealed_epoch_purge_failures_total 1\n"));
}

#[cfg(test)]
#[test]
fn fact_archive_metrics_expose_low_cardinality_storage_gauges() {
    let metrics = DbProxyMetrics::default();
    metrics.fact_archive_stats_updated(tiangz_dbproxy_core::FactArchiveStats {
        verified_cold_partitions: 3,
        detached_cold_partitions: 2,
        hot_table_bytes: 16_384,
        hot_index_bytes: 8_192,
        cold_copy_bytes: 65_536,
    });
    let text = metrics.prometheus("postgresRedis");
    assert!(text.contains("dbproxy_fact_archive_verified_cold_partitions 3\n"));
    assert!(text.contains("dbproxy_fact_archive_detached_cold_partitions 2\n"));
    assert!(text.contains("dbproxy_fact_archive_hot_table_bytes 16384\n"));
    assert!(text.contains("dbproxy_fact_archive_hot_index_bytes 8192\n"));
    assert!(text.contains("dbproxy_fact_archive_cold_copy_bytes 65536\n"));
    assert!(!text.contains("partition_id="));
    assert!(!text.contains("record_key="));
}
