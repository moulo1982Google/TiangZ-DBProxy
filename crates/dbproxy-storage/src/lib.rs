//! DBProxy 的真实存储适配器。
//!
//! PostgreSQL 是唯一权威写入端；Redis 只保存已经提交的快照缓存。
//! PostgreSQL is the only authoritative write target; Redis caches committed snapshots only.

#[cfg(feature = "acceptance-trace")]
pub mod acceptance_trace;

use std::{
    collections::{HashMap, HashSet},
    hash::{Hash, Hasher},
    ops::{Deref, DerefMut},
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    sync::{Arc, Mutex as StdMutex, Weak},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use redis::{
    Script,
    aio::{ConnectionManager, ConnectionManagerConfig},
};
use thiserror::Error;
use tiangz_dbproxy_core::{
    AsyncMultiRecordTransactionStore, AsyncSnapshotStore, AsyncTransactionalStore, LeaseFenceToken,
    MultiRecordTransactionReceipt, MultiRecordTransactionalWrite,
    MultiRecordTransactionalWriteOutcome, RecordKey, Revision, SnapshotEnvelope, SnapshotWrite,
    SnapshotWriteOutcome, StoreError, TransactionReceipt, TransactionRecordReceipt,
    TransactionalRecordWrite, TransactionalWrite, TransactionalWriteOutcome,
    normalize_lease_fences,
};
use tokio::{
    sync::{Mutex, OwnedMutexGuard, OwnedSemaphorePermit, Semaphore},
    time::{sleep, timeout},
};
use tokio_postgres::{Client, NoTls, Row, Transaction};
use tracing::Instrument;

mod backlog;
mod cache_ack;
pub use cache_ack::CacheRepairAcknowledgements;
pub use fact_archive::{ColdArtifactLocations, FactColdStore, LocalFileColdStore};
pub use fact_archive_memory::InMemoryFactArchiveStore;
mod cache_repair;
pub mod capacity;
mod fact_archive;
mod fact_archive_memory;
mod latency;
mod lease_authority;
mod postgres_diagnostics;
mod postgres_read_pool;
mod postgres_request;
pub use postgres_diagnostics::fingerprint as postgres_operation_fingerprint;
pub use postgres_read_pool::{PostgresReadPool, ReadPoolUsage};
mod operation_retirement;
mod producer_watermark;
mod receipt_retention;
mod redis_durability;
#[cfg(test)]
mod redis_durability_fixture;
mod schema_indexes;
pub use lease_authority::{
    DEFAULT_LEASE_REQUEST_PURGE_BATCH_SIZE, DEFAULT_LEASE_REQUEST_PURGE_INTERVAL_SECS,
    DEFAULT_LEASE_REQUEST_RETENTION_SECS, MAX_LEASE_REQUEST_PURGE_BATCH_SIZE,
    MAX_LEASE_REQUEST_PURGE_INTERVAL_SECS, MAX_LEASE_REQUEST_RETENTION_SECS,
    validate_lease_request_purge_batch_size,
};
pub use operation_retirement::{
    DEFAULT_OPERATION_RECEIPT_RETENTION, DEFAULT_RETIRED_OPERATION_RETENTION,
    MAX_OPERATION_RECEIPT_RETENTION, MAX_RETIRED_OPERATION_RETENTION,
    MIN_OPERATION_RECEIPT_RETENTION, MIN_RETIRED_OPERATION_RETENTION,
    OPERATION_RETIREMENT_BATCH_SIZE, validate_operation_receipt_retention,
    validate_retired_operation_retention,
};
pub use postgres_request::{
    DEFAULT_POSTGRES_CONNECTION_WAIT_TIMEOUT_MS, DEFAULT_POSTGRES_RECONNECT_COOLDOWN_MS,
    PostgresRequestConfig,
};
pub use producer_watermark::{
    DEFAULT_PRODUCER_RESULT_PURGE_BATCH_SIZE, DEFAULT_PRODUCER_SEALED_EPOCH_RETENTION_SECS,
    MAX_PRODUCER_RESULT_PURGE_BATCH_SIZE, MAX_PRODUCER_SEALED_EPOCH_RETENTION_SECS,
    MIN_PRODUCER_SEALED_EPOCH_RETENTION_SECS, ProducerStreamObservation,
    validate_producer_purge_batch_size,
};
pub use receipt_retention::{
    DEFAULT_RECEIPT_RETENTION, MAX_RECEIPT_RETENTION, MIN_RECEIPT_RETENTION,
    RECEIPT_CLEANUP_BATCH_SIZE, validate_receipt_retention,
};
pub use redis_durability::{
    DEFAULT_REDIS_AOF_ACK_TIMEOUT_MS, DEFAULT_REDIS_RESPONSE_TIMEOUT_MS, RedisDurabilityConfig,
};
#[cfg(test)]
mod latency_path_tests;
mod outbox;
mod trade;
pub use latency::{STORAGE_LATENCY_BOUNDS_MS, StorageStageSnapshot};
use latency::{Stage, StorageLatency};

pub use backlog::{
    DEFAULT_BACKLOG_REQUEST_RETENTION_MS, EnqueueAck, EnqueueBatchConfig,
    MAX_BACKLOG_QUARANTINE_ENTRIES, MAX_BACKLOG_REQUEST_RETENTION_MS, RedisSnapshotBacklog,
    RedisSnapshotBacklogStats, SnapshotBacklogAck, SnapshotBacklogLease,
};
pub use cache_repair::{CacheRepairLease, CacheRepairStats, PostgresCacheRepairQueue};
mod outbox_publisher;
pub use outbox::{OutboxLease, OutboxStats, PostgresOutboxQueue};
pub use outbox_publisher::{RedisOutboxPublisher, RedisStreamPublisher};

const SCHEMA_MIGRATION_BOOTSTRAP: &str = include_str!("../migrations/000_schema_migrations.sql");
const SNAPSHOT_MIGRATION: &str = include_str!("../migrations/001_snapshot.sql");
const TRANSACTION_MIGRATION: &str = include_str!("../migrations/002_transactional.sql");
const MULTI_TRANSACTION_MIGRATION: &str = include_str!("../migrations/003_multi_transactional.sql");
const CACHE_REPAIR_MIGRATION: &str = include_str!("../migrations/004_cache_repair.sql");
const TRADE_OUTBOX_MIGRATION: &str = include_str!("../migrations/005_trade_outbox.sql");
const OPERATION_REGISTRY_MIGRATION: &str = include_str!("../migrations/006_operation_registry.sql");
const HARDENING_MIGRATION: &str = include_str!("../migrations/007_hardening.sql");
mod commit;
mod outbox_admin;
mod relay;
pub use outbox_admin::{OutboxInspection, OutboxSourceStats};
pub use relay::{
    OutboxRoute, PublishError, PublishMessage, PublishReceipt, Publisher,
    redis_endpoint_fingerprint,
};
use tiangz_dbproxy_core::CommitEffects;
const MIGRATION_LOCK_ID: i64 = 8_390_417_203;
pub const SNAPSHOT_PARTITION_COUNT: usize = 32;
pub const DEFAULT_CACHE_FALLBACK_CONCURRENCY: usize = 16;
pub const DEFAULT_CACHE_FALLBACK_TIMEOUT_MS: u64 = 2_000;
pub const DEFAULT_CACHE_OPERATION_TIMEOUT_MS: u64 = 200;
pub const DEFAULT_CACHE_FALLBACK_CIRCUIT_FAILURE_THRESHOLD: u32 = 5;
pub const DEFAULT_CACHE_FALLBACK_CIRCUIT_COOLDOWN_MS: u64 = 5_000;
pub const DEFAULT_CACHE_FALLBACK_LOCK_LEASE_MS: u64 = 3_000;
pub const DEFAULT_CACHE_FALLBACK_LOCK_WAIT_MS: u64 = 1_000;
pub const DEFAULT_CACHE_FALLBACK_LOCK_POLL_MS: u64 = 25;
pub const DEFAULT_CACHE_TTL_MS: u64 = 300_000;
pub const DEFAULT_CACHE_TTL_JITTER_MS: u64 = 30_000;
pub const DEFAULT_CACHE_NEGATIVE_TTL_MS: u64 = 5_000;
pub const DEFAULT_CACHE_STALE_WHILE_REVALIDATE_MS: u64 = 30_000;
pub const DEFAULT_OUTBOX_STREAM_PREFIX: &str = "dbproxy:outbox:";
pub const DEFAULT_POSTGRES_RECONNECT_TIMEOUT_MS: u64 = 2_000;

static CACHE_FALLBACK_LOCK_SEQUENCE: AtomicU64 = AtomicU64::new(0);

async fn open_redis_connection_manager(url: &str) -> Result<ConnectionManager, StorageError> {
    let client = redis::Client::open(url)?;
    let config = ConnectionManagerConfig::new().set_response_timeout(Some(Duration::from_millis(
        DEFAULT_REDIS_RESPONSE_TIMEOUT_MS,
    )));
    Ok(ConnectionManager::new_with_config(client, config).await?)
}

pub(crate) fn advisory_lock_key(scope: &str, components: &[&str]) -> String {
    let mut key = format!("{}:{scope}:", scope.len());
    for component in components {
        key.push_str(&component.len().to_string());
        key.push(':');
        key.push_str(component);
        key.push(':');
    }
    key
}

/// Cumulative storage-path counters shared by all PostgreSQL/Redis shards.
///
/// The counters deliberately have no record, player, namespace, or request labels.  They are
/// safe to expose through Prometheus without creating an unbounded time-series cardinality.
#[derive(Default)]
pub struct StorageMetrics {
    latency: StorageLatency,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    cache_read_errors: AtomicU64,
    cache_writes: AtomicU64,
    cache_write_errors: AtomicU64,
    postgres_fallbacks: AtomicU64,
    postgres_fallback_errors: AtomicU64,
    postgres_fallback_timeouts: AtomicU64,
    postgres_fallback_circuit_open: AtomicU64,
    cache_fallback_lock_acquired: AtomicU64,
    cache_fallback_lock_contention: AtomicU64,
    cache_fallback_lock_timeouts: AtomicU64,
    cache_fallback_lock_errors: AtomicU64,
    cache_fallback_lock_release_errors: AtomicU64,
    cache_negative_hits: AtomicU64,
    cache_stale_hits: AtomicU64,
    cache_negative_writes: AtomicU64,
    cache_refresh_started: AtomicU64,
    cache_refresh_completed: AtomicU64,
    cache_refresh_errors: AtomicU64,
}

/// Point-in-time copy of [`StorageMetrics`] suitable for exporting from another crate.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StorageMetricsSnapshot {
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub cache_read_errors: u64,
    pub cache_writes: u64,
    pub cache_write_errors: u64,
    pub postgres_fallbacks: u64,
    pub postgres_fallback_errors: u64,
    pub postgres_fallback_timeouts: u64,
    pub postgres_fallback_circuit_open: u64,
    pub cache_fallback_lock_acquired: u64,
    pub cache_fallback_lock_contention: u64,
    pub cache_fallback_lock_timeouts: u64,
    pub cache_fallback_lock_errors: u64,
    pub cache_fallback_lock_release_errors: u64,
    pub cache_negative_hits: u64,
    pub cache_stale_hits: u64,
    pub cache_negative_writes: u64,
    pub cache_refresh_started: u64,
    pub cache_refresh_completed: u64,
    pub cache_refresh_errors: u64,
}

impl StorageMetrics {
    /// 低频采集固定阶段；不包含记录键、操作 ID、凭据或 SQL 文本。
    /// Scrapes fixed stages without record keys, operation IDs, credentials or SQL text.
    pub fn latency_snapshot(&self) -> Vec<StorageStageSnapshot> {
        self.latency.snapshot()
    }

    pub fn snapshot(&self) -> StorageMetricsSnapshot {
        StorageMetricsSnapshot {
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            cache_read_errors: self.cache_read_errors.load(Ordering::Relaxed),
            cache_writes: self.cache_writes.load(Ordering::Relaxed),
            cache_write_errors: self.cache_write_errors.load(Ordering::Relaxed),
            postgres_fallbacks: self.postgres_fallbacks.load(Ordering::Relaxed),
            postgres_fallback_errors: self.postgres_fallback_errors.load(Ordering::Relaxed),
            postgres_fallback_timeouts: self.postgres_fallback_timeouts.load(Ordering::Relaxed),
            postgres_fallback_circuit_open: self
                .postgres_fallback_circuit_open
                .load(Ordering::Relaxed),
            cache_fallback_lock_acquired: self.cache_fallback_lock_acquired.load(Ordering::Relaxed),
            cache_fallback_lock_contention: self
                .cache_fallback_lock_contention
                .load(Ordering::Relaxed),
            cache_fallback_lock_timeouts: self.cache_fallback_lock_timeouts.load(Ordering::Relaxed),
            cache_fallback_lock_errors: self.cache_fallback_lock_errors.load(Ordering::Relaxed),
            cache_fallback_lock_release_errors: self
                .cache_fallback_lock_release_errors
                .load(Ordering::Relaxed),
            cache_negative_hits: self.cache_negative_hits.load(Ordering::Relaxed),
            cache_stale_hits: self.cache_stale_hits.load(Ordering::Relaxed),
            cache_negative_writes: self.cache_negative_writes.load(Ordering::Relaxed),
            cache_refresh_started: self.cache_refresh_started.load(Ordering::Relaxed),
            cache_refresh_completed: self.cache_refresh_completed.load(Ordering::Relaxed),
            cache_refresh_errors: self.cache_refresh_errors.load(Ordering::Relaxed),
        }
    }

    fn cache_hit(&self) {
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
    }

    fn cache_miss(&self) {
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
    }

    fn cache_read_error(&self) {
        self.cache_read_errors.fetch_add(1, Ordering::Relaxed);
    }

    fn cache_write(&self) {
        self.cache_writes.fetch_add(1, Ordering::Relaxed);
    }

    fn cache_writes(&self, count: usize) {
        self.cache_writes
            .fetch_add(u64::try_from(count).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    fn cache_write_error(&self) {
        self.cache_write_errors.fetch_add(1, Ordering::Relaxed);
    }

    fn postgres_fallback(&self) {
        self.postgres_fallbacks.fetch_add(1, Ordering::Relaxed);
    }

    fn postgres_fallback_error(&self) {
        self.postgres_fallback_errors
            .fetch_add(1, Ordering::Relaxed);
    }

    fn postgres_fallback_timeout(&self) {
        self.postgres_fallback_timeouts
            .fetch_add(1, Ordering::Relaxed);
    }

    fn postgres_fallback_circuit_open(&self) {
        self.postgres_fallback_circuit_open
            .fetch_add(1, Ordering::Relaxed);
    }

    fn cache_fallback_lock_acquired(&self) {
        self.cache_fallback_lock_acquired
            .fetch_add(1, Ordering::Relaxed);
    }

    fn cache_fallback_lock_contention(&self) {
        self.cache_fallback_lock_contention
            .fetch_add(1, Ordering::Relaxed);
    }

    fn cache_fallback_lock_timeout(&self) {
        self.cache_fallback_lock_timeouts
            .fetch_add(1, Ordering::Relaxed);
    }

    fn cache_fallback_lock_error(&self) {
        self.cache_fallback_lock_errors
            .fetch_add(1, Ordering::Relaxed);
    }

    fn cache_fallback_lock_release_error(&self) {
        self.cache_fallback_lock_release_errors
            .fetch_add(1, Ordering::Relaxed);
    }

    fn cache_negative_hit(&self) {
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
        self.cache_negative_hits.fetch_add(1, Ordering::Relaxed);
    }

    fn cache_stale_hit(&self) {
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
        self.cache_stale_hits.fetch_add(1, Ordering::Relaxed);
    }

    fn cache_negative_write(&self) {
        self.cache_negative_writes.fetch_add(1, Ordering::Relaxed);
    }

    fn cache_refresh_started(&self) {
        self.cache_refresh_started.fetch_add(1, Ordering::Relaxed);
    }

    fn cache_refresh_completed(&self) {
        self.cache_refresh_completed.fetch_add(1, Ordering::Relaxed);
    }

    fn cache_refresh_error(&self) {
        self.cache_refresh_errors.fetch_add(1, Ordering::Relaxed);
    }
}

const CACHE_VALUE_REVISION_TAG: &[u8] = b"\0R1:";
const CACHE_VALUE_REVISION_HEADER_LEN: usize = 4 + 20 + 1;

macro_rules! cache_revision_lua {
    () => {
        r#"
local function effective_revision(val_key, rev_key)
    local best = nil
    local has_val = redis.call('EXISTS', val_key) == 1
    if has_val then
        local hdr = redis.call('GETRANGE', val_key, 0, 24)
        if hdr and #hdr == 25 and string.sub(hdr, 1, 4) == '\0R1:' and string.byte(hdr, 25) == 58 then
            local embedded = string.sub(hdr, 5, 24)
            if string.match(embedded, '^%d+$') then
                best = embedded
            end
        end
    end
    local separate = redis.call('GET', rev_key)
    if separate then
        if not best
            or string.len(separate) > string.len(best)
            or (string.len(separate) == string.len(best) and separate > best)
        then
            best = separate
        end
    end
    return best, has_val
end
"#
    };
}

const REVISION_AWARE_CACHE_PUT_SCRIPT: &str = concat!(
    cache_revision_lua!(),
    r#"
local current = effective_revision(KEYS[1], KEYS[2])
if current then
    if string.len(current) > string.len(ARGV[2]) then
        return 0
    end
    if string.len(current) == string.len(ARGV[2]) and current > ARGV[2] then
        return 0
    end
end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[4])
redis.call('SET', KEYS[2], ARGV[2], 'PX', ARGV[4])
redis.call('DEL', KEYS[4])
redis.call('SET', KEYS[3], '1', 'PX', ARGV[3])
return 1
"#
);

const REVISION_AWARE_CACHE_PUT_MULTI_SCRIPT: &str = concat!(
    cache_revision_lua!(),
    r#"
local stored = 0
for index = 1, #ARGV, 4 do
    local key_index = index
    local current = effective_revision(KEYS[key_index], KEYS[key_index + 1])
    local incoming_revision = ARGV[index + 1]
    if not current
        or string.len(current) < string.len(incoming_revision)
        or (string.len(current) == string.len(incoming_revision) and current <= incoming_revision)
    then
        redis.call('SET', KEYS[key_index], ARGV[index], 'PX', ARGV[index + 3])
        redis.call('SET', KEYS[key_index + 1], incoming_revision, 'PX', ARGV[index + 3])
        redis.call('DEL', KEYS[key_index + 3])
        redis.call('SET', KEYS[key_index + 2], '1', 'PX', ARGV[index + 2])
        stored = stored + 1
    end
end
return stored
"#
);

const NEGATIVE_CACHE_PUT_SCRIPT: &str = concat!(
    cache_revision_lua!(),
    r#"
local current, has_val = effective_revision(KEYS[1], KEYS[2])
if ARGV[2] ~= '' then
    if current ~= ARGV[2] then
        return 0
    end
    redis.call('DEL', KEYS[1], KEYS[2], KEYS[3])
    redis.call('SET', KEYS[4], '1', 'PX', ARGV[1])
    return 1
end
if has_val or current then
    redis.call('DEL', KEYS[4])
    return 0
end
redis.call('DEL', KEYS[3])
redis.call('SET', KEYS[4], '1', 'PX', ARGV[1])
return 1
"#
);

const CACHE_DELETE_SCRIPT: &str = "return redis.call('DEL', KEYS[1], KEYS[2], KEYS[3], KEYS[4])";

const CACHE_FALLBACK_LOCK_RELEASE_SCRIPT: &str = r#"
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"#;

/// 存储适配器错误；PostgreSQL 错误不会被包装成“保存成功”。
/// Adapter error; PostgreSQL failures are never reported as successful writes.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error(transparent)]
    Core(#[from] StoreError),
    #[error("postgres error: {}", postgres_error_text(.0))]
    Postgres(#[from] tokio_postgres::Error),
    #[error("PostgreSQL connection attempt timed out after {timeout_ms}ms")]
    PostgresConnectTimeout { timeout_ms: u64 },
    #[error("redis error: {0}")]
    Redis(#[from] redis::RedisError),
    #[error("Redis AOF did not acknowledge the write within {timeout_ms}ms")]
    RedisAofNotDurable { timeout_ms: u64 },
    #[error("invalid reliable Redis budget: {0}")]
    InvalidRedisDurabilityBudget(&'static str),
    #[error("reliable Redis total deadline exceeded; write outcome may be unknown")]
    RedisDurabilityDeadlineExceeded,
    #[error("snapshot cache codec error: {0}")]
    Codec(String),
    #[error("snapshot cache protocol error: {0}")]
    CacheProtocol(String),
    #[error("persistence protocol error: {0}")]
    PersistenceProtocol(String),
    #[error("persisted revision is invalid for {record:?}: {value}")]
    InvalidRevision { record: RecordKey, value: i64 },
    #[error("persisted timestamp is invalid for {record:?}: {value}")]
    InvalidTimestamp { record: RecordKey, value: i64 },
    #[error("schema version is too large for {record:?}")]
    SchemaVersionTooLarge { record: RecordKey },
    #[error("revision is too large for {record:?}")]
    RevisionTooLarge { record: RecordKey },
    #[error("timestamp is too large for {record:?}")]
    TimestampTooLarge { record: RecordKey },
    #[error("snapshot disappeared after a successful write: {record:?}")]
    MissingAfterWrite { record: RecordKey },
    #[error("cache fallback gate is closed")]
    CacheFallbackGateClosed,
    #[error("cache fallback timed out after {timeout_ms}ms")]
    CacheFallbackTimeout { timeout_ms: u64 },
    #[error("cache {operation} timed out after {timeout_ms}ms")]
    CacheOperationTimeout {
        operation: &'static str,
        timeout_ms: u64,
    },
    #[error("cache fallback concurrency must be greater than zero")]
    InvalidCacheFallbackConcurrency,
    #[error("cache fallback timeout must be greater than zero")]
    InvalidCacheFallbackTimeout,
    #[error("cache operation timeout must be at least one millisecond")]
    InvalidCacheOperationTimeout,
    #[error(
        "PostgreSQL connection wait timeout must be representable and at least one millisecond"
    )]
    InvalidPostgresConnectionWaitTimeout,
    #[error(
        "PostgreSQL read pool size must be between 1 and 64; configure 0 read connections to share write connections instead of creating a pool"
    )]
    InvalidPostgresReadConnections,
    #[error("ordinary receipt retention must be between 1 and 8760 hours; got {seconds} seconds")]
    InvalidReceiptRetention { seconds: u64 },
    #[error(
        "multi-record receipt retention must be between 1 and 3650 days; got {seconds} seconds"
    )]
    InvalidOperationReceiptRetention { seconds: u64 },
    #[error(
        "retired operation marker retention must be between 1 and 3650 days; got {seconds} seconds"
    )]
    InvalidRetiredOperationRetention { seconds: u64 },
    #[error("producer result purge batch size must be between 1 and 10000; got {limit}")]
    InvalidProducerPurgeBatchSize { limit: u64 },
    #[error("lease request purge batch size must be between 1 and 10000; got {limit}")]
    InvalidLeaseRequestPurgeBatchSize { limit: u64 },
    #[error("PostgreSQL reconnect cooldown must be representable and at least one millisecond")]
    InvalidPostgresReconnectCooldown,
    #[error(
        "PostgreSQL connection queue timed out after {timeout_ms}ms; no SQL sent by this operation"
    )]
    PostgresConnectionWaitTimeout { timeout_ms: u64 },
    #[error("PostgreSQL reconnect is cooling down; retry after {retry_after_ms}ms")]
    PostgresReconnectCooldown { retry_after_ms: u64 },
    #[error("cache fallback circuit failure threshold must be greater than zero")]
    InvalidCacheFallbackCircuitThreshold,
    #[error("cache fallback circuit cooldown must be greater than zero")]
    InvalidCacheFallbackCircuitCooldown,
    #[error("cache fallback circuit is open; retry after {retry_after_ms}ms")]
    CacheFallbackCircuitOpen { retry_after_ms: u64 },
    #[error("cache fallback lock lease must be greater than zero")]
    InvalidCacheFallbackLockLease,
    #[error("cache fallback lock wait must be greater than zero")]
    InvalidCacheFallbackLockWait,
    #[error("cache fallback lock poll interval must be greater than zero")]
    InvalidCacheFallbackLockPoll,
    #[error("cache TTL must be greater than zero")]
    InvalidCacheTtl,
    #[error("backlog clock error: {0}")]
    BacklogClock(String),
    #[error("backlog timestamp is too large")]
    BacklogTimestampTooLarge,
    #[error("backlog lease must be greater than zero")]
    InvalidBacklogLease,
    #[error("backlog lease duration is too large: {lease_ms}ms")]
    BacklogLeaseTooLarge { lease_ms: u64 },
    #[error("backlog protocol error: {0}")]
    BacklogProtocol(String),
    /// 入队排队已满，未写入Redis；调用方可用同一请求号重试。 / Enqueue queue is full and nothing was written; retry with the same request ID.
    #[error("snapshot backlog enqueue queue is full ({capacity} pending batches)")]
    BacklogEnqueueOverloaded { capacity: usize },
    /// 入队请求排队超过期限，未写入Redis。 / The enqueue request waited past its deadline and was not written.
    #[error("snapshot backlog enqueue waited {waited_ms}ms past its deadline and was not written")]
    BacklogEnqueueDeadlineExceeded { waited_ms: u64 },
    /// 同一批次共享的写入或AOF确认失败；结果未知，按原请求号重试。 / Shared batch write or AOF acknowledgement failed; outcome unknown, retry with the same request ID.
    #[error("{0}")]
    BacklogEnqueueFailed(String),
    #[error("snapshot backlog enqueue batcher stopped")]
    BacklogEnqueueStopped,
    #[error("durable queue lease must be greater than zero")]
    InvalidQueueLease,
    #[error("durable queue worker id is empty")]
    InvalidQueueWorker,
    #[error("durable queue protocol error: {0}")]
    QueueProtocol(String),
    #[error("persisted trade protocol error: {0}")]
    TradeProtocol(String),
    #[error("trade version is too large for {trade_id}")]
    TradeVersionTooLarge { trade_id: String },
    #[error("snapshot partition layout is invalid: {0}")]
    InvalidSnapshotPartitionLayout(String),
    #[error("required database index is invalid: {0}")]
    InvalidSchemaIndex(String),
    #[error("schema migration {version} is registered as {actual:?}, expected {expected:?}")]
    SchemaMigrationConflict {
        version: i32,
        expected: &'static str,
        actual: String,
    },
}

impl StorageError {
    /// PostgreSQL 因死锁（40P01）或序列化冲突（40001）回滚了本语句/事务；原样重试即可，不是数据或配置错误。
    /// PostgreSQL rolled the statement/transaction back for a deadlock (40P01) or serialization
    /// failure (40001); retrying the same work is safe, it is not a data or configuration fault.
    pub fn is_retryable_conflict(&self) -> bool {
        let Self::Postgres(error) = self else {
            return false;
        };
        error.code().is_some_and(|code| {
            *code == tokio_postgres::error::SqlState::T_R_DEADLOCK_DETECTED
                || *code == tokio_postgres::error::SqlState::T_R_SERIALIZATION_FAILURE
        })
    }

    /// PostgreSQL SQLSTATE 22xxx 数据异常（如非法字节序列、数值越界）；整批失败时用于触发单条归因。
    /// PostgreSQL class-22 data exception; used on batch failure to trigger per-entry attribution.
    pub fn is_data_exception(&self) -> bool {
        let Self::Postgres(error) = self else {
            return false;
        };
        error
            .code()
            .is_some_and(|code| code.code().starts_with("22"))
    }

    /// 判断积压队列中的单条落库失败是否属于不可通过原样重试恢复的永久数据错误。
    /// Returns true if an attributed per-item backlog flush failure is permanently unpersistable.
    pub fn is_permanent_backlog_item_error(&self) -> bool {
        match self {
            Self::Core(
                StoreError::InvalidKey(_)
                | StoreError::InvalidField(_)
                | StoreError::EmptyRequestId
                | StoreError::QueuedSnapshotRequiresUnconditionalWrite { .. }
                | StoreError::IdempotencyConflict { .. }
                | StoreError::RevisionExhausted { .. },
            )
            | Self::TimestampTooLarge { .. }
            | Self::RevisionTooLarge { .. }
            | Self::SchemaVersionTooLarge { .. } => true,
            other => other.is_data_exception(),
        }
    }
}

/// Limits applied when Redis misses force a read from PostgreSQL.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CacheFallbackConfig {
    pub max_concurrent: usize,
    pub timeout: Duration,
}

impl Default for CacheFallbackConfig {
    fn default() -> Self {
        Self {
            max_concurrent: DEFAULT_CACHE_FALLBACK_CONCURRENCY,
            timeout: Duration::from_millis(DEFAULT_CACHE_FALLBACK_TIMEOUT_MS),
        }
    }
}

impl CacheFallbackConfig {
    fn validate(self) -> Result<Self, StorageError> {
        if self.max_concurrent == 0 {
            return Err(StorageError::InvalidCacheFallbackConcurrency);
        }
        if self.timeout.is_zero() {
            return Err(StorageError::InvalidCacheFallbackTimeout);
        }
        Ok(self)
    }

    fn timeout_ms(self) -> u64 {
        u64::try_from(self.timeout.as_millis()).unwrap_or(u64::MAX)
    }
}

/// Circuit-breaker policy for PostgreSQL reads triggered by a Redis miss.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CacheFallbackCircuitConfig {
    pub failure_threshold: u32,
    pub cooldown: Duration,
}

impl Default for CacheFallbackCircuitConfig {
    fn default() -> Self {
        Self {
            failure_threshold: DEFAULT_CACHE_FALLBACK_CIRCUIT_FAILURE_THRESHOLD,
            cooldown: Duration::from_millis(DEFAULT_CACHE_FALLBACK_CIRCUIT_COOLDOWN_MS),
        }
    }
}

impl CacheFallbackCircuitConfig {
    fn validate(self) -> Result<Self, StorageError> {
        if self.failure_threshold == 0 {
            return Err(StorageError::InvalidCacheFallbackCircuitThreshold);
        }
        if self.cooldown.is_zero() {
            return Err(StorageError::InvalidCacheFallbackCircuitCooldown);
        }
        Ok(self)
    }

    fn cooldown_ms(self) -> u64 {
        u64::try_from(self.cooldown.as_millis())
            .unwrap_or(u64::MAX)
            .max(1)
    }
}

/// Redis distributed-lock policy for PostgreSQL cache-fallback reads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CacheFallbackLockConfig {
    /// How long an instance owns a lock before Redis releases it automatically.
    pub lease: Duration,
    /// Maximum time to wait for another instance to populate the cache.
    pub wait: Duration,
    /// Delay between cache rechecks while another instance owns the lock.
    pub poll_interval: Duration,
}

impl Default for CacheFallbackLockConfig {
    fn default() -> Self {
        Self {
            lease: Duration::from_millis(DEFAULT_CACHE_FALLBACK_LOCK_LEASE_MS),
            wait: Duration::from_millis(DEFAULT_CACHE_FALLBACK_LOCK_WAIT_MS),
            poll_interval: Duration::from_millis(DEFAULT_CACHE_FALLBACK_LOCK_POLL_MS),
        }
    }
}

impl CacheFallbackLockConfig {
    fn validate(self) -> Result<Self, StorageError> {
        if self.lease.is_zero() {
            return Err(StorageError::InvalidCacheFallbackLockLease);
        }
        if self.wait.is_zero() {
            return Err(StorageError::InvalidCacheFallbackLockWait);
        }
        if self.poll_interval.is_zero() {
            return Err(StorageError::InvalidCacheFallbackLockPoll);
        }
        Ok(self)
    }

    fn lease_ms(self) -> u64 {
        u64::try_from(self.lease.as_millis())
            .unwrap_or(u64::MAX)
            .max(1)
    }
}

/// Redis snapshot lifecycle policy.
///
/// `ttl` is the fresh period.  A deterministic per-record jitter spreads hard expirations,
/// while `stale_while_revalidate` keeps the entry readable after freshness expires until the
/// hard TTL.  Set `negative_ttl` to zero to disable caching of records that do not exist.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SnapshotCacheConfig {
    pub ttl: Duration,
    pub ttl_jitter: Duration,
    pub negative_ttl: Duration,
    pub stale_while_revalidate: Duration,
    /// When `true`, cache writers embed a `\0R1:<20-digit-rev>:` prefix in snapshot values so
    /// revision fencing survives independent LRU eviction of the sibling `:revision` key.
    /// Defaults to `false` during the transition release so rolling deploys with v0.7.6 readers
    /// never encounter `Codec` decode errors; readers always decode both formats.
    pub cache_embedded_revision: bool,
}

impl Default for SnapshotCacheConfig {
    fn default() -> Self {
        Self {
            ttl: Duration::from_millis(DEFAULT_CACHE_TTL_MS),
            ttl_jitter: Duration::from_millis(DEFAULT_CACHE_TTL_JITTER_MS),
            negative_ttl: Duration::from_millis(DEFAULT_CACHE_NEGATIVE_TTL_MS),
            stale_while_revalidate: Duration::from_millis(DEFAULT_CACHE_STALE_WHILE_REVALIDATE_MS),
            cache_embedded_revision: false,
        }
    }
}

impl SnapshotCacheConfig {
    fn validate(self) -> Result<Self, StorageError> {
        if self.ttl.is_zero() {
            return Err(StorageError::InvalidCacheTtl);
        }
        Ok(self)
    }

    fn jitter_ms(self, record: &RecordKey) -> u64 {
        let jitter_ms = duration_millis(self.ttl_jitter);
        if jitter_ms == 0 {
            return 0;
        }
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        record.namespace.hash(&mut hasher);
        record.key.hash(&mut hasher);
        hasher.finish() % jitter_ms.saturating_add(1)
    }

    fn fresh_ttl_ms(self, record: &RecordKey) -> u64 {
        duration_millis(self.ttl)
            .saturating_add(self.jitter_ms(record))
            .max(1)
    }

    fn hard_ttl_ms(self, record: &RecordKey) -> u64 {
        self.fresh_ttl_ms(record)
            .saturating_add(duration_millis(self.stale_while_revalidate))
            .max(1)
    }
}

const LOAD_RECENT_QUEUED_IDEMPOTENCY_PAGE_SQL: &str = r#"
WITH candidates AS (
    SELECT
        request_id,
        namespace,
        record_key,
        schema_name,
        schema_version,
        payload,
        updated_at_unix_ms,
        recorded_at,
        GREATEST(
            1,
            FLOOR(
                EXTRACT(
                    EPOCH FROM (
                        (recorded_at + make_interval(secs => $1::double precision)) - clock_timestamp()
                    )
                ) * 1000.0
            )
        )::BIGINT AS remaining_ttl_ms
    FROM dbproxy_idempotency
    WHERE recorded_at >= statement_timestamp() - make_interval(secs => $1::double precision)
      AND expected_revision IS NULL
      AND revision > 0
      AND ($2::TIMESTAMPTZ IS NULL OR (recorded_at, request_id) < ($2::TIMESTAMPTZ, $3::TEXT))
    ORDER BY recorded_at DESC, request_id DESC
    LIMIT $4::BIGINT
),
budgeted AS (
    SELECT
        *,
        ROW_NUMBER() OVER (ORDER BY recorded_at DESC, request_id DESC) AS rn,
        COUNT(*) OVER () AS candidate_count,
        SUM(octet_length(payload)::BIGINT + 256) OVER (
            ORDER BY recorded_at DESC, request_id DESC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS cumulative_bytes
    FROM candidates
)
SELECT
    request_id,
    namespace,
    record_key,
    schema_name,
    schema_version,
    payload,
    updated_at_unix_ms,
    recorded_at,
    remaining_ttl_ms,
    candidate_count
FROM budgeted
WHERE rn = 1 OR cumulative_bytes <= $5::BIGINT
ORDER BY recorded_at DESC, request_id DESC
"#;

/// Default per-page byte budget for startup PostgreSQL idempotency backfill queries (4 MiB).
pub const IDEMPOTENCY_BACKFILL_PAGE_BYTE_BUDGET: i64 = 4 * 1024 * 1024;

/// One committed unconditional `dbproxy_idempotency` receipt eligible for Redis backlog
/// deduplication backfill across upgrades from v0.7.6.
/// Stores only the 40-char SHA-1 fingerprint so full snapshot payloads are never retained in memory.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommittedIdempotencyRecord {
    pub request_id: String,
    /// 40-char lowercase hex SHA-1 digest of the bincode-encoded `SnapshotWrite` bytes
    /// after the leading `request_id` string, matching Lua `parse_entry` (`redis.sha1hex`).
    pub fingerprint: String,
    pub remaining_ttl_ms: u64,
}

impl CommittedIdempotencyRecord {
    /// Compute a compact fingerprint record from a `SnapshotWrite` without retaining its payload.
    pub fn from_snapshot_write(
        request: &SnapshotWrite,
        remaining_ttl_ms: u64,
    ) -> Result<Self, StorageError> {
        let fingerprint = crate::backlog::snapshot_write_fingerprint(request)?;
        Ok(Self {
            request_id: request.request_id.clone(),
            fingerprint,
            remaining_ttl_ms,
        })
    }
}

/// Paginated result returned by [`PostgresSnapshotStore::load_recent_queued_idempotency_page`].
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CommittedIdempotencyPage {
    pub records: Vec<CommittedIdempotencyRecord>,
    pub next_cursor: Option<(SystemTime, String)>,
    pub scanned_rows: usize,
    pub has_more: bool,
}

/// Complete Redis read/cache policy for a tiered PostgreSQL + Redis store.
///
/// Keeping these related knobs in one value avoids constructor growth whenever a cache policy is
/// added. Callers can override only the policies they need with struct update syntax.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TieredSnapshotStoreConfig {
    /// 请求分片的连接排队与重连策略；不改变独立维护连接。
    /// Connection policy for request shards, independent of dedicated maintenance connections.
    pub postgres: PostgresRequestConfig,
    /// 缓存单次操作预算，包含连接排队；不缩短 PG 回源或可靠 Redis AOF 等待。
    /// Per-cache-operation budget including connection wait, independent of PG fallback and AOF.
    pub cache_operation_timeout: Duration,
    pub fallback: CacheFallbackConfig,
    pub circuit: CacheFallbackCircuitConfig,
    pub lock: CacheFallbackLockConfig,
    pub cache: SnapshotCacheConfig,
}

impl Default for TieredSnapshotStoreConfig {
    fn default() -> Self {
        Self {
            postgres: PostgresRequestConfig::default(),
            cache_operation_timeout: Duration::from_millis(DEFAULT_CACHE_OPERATION_TIMEOUT_MS),
            fallback: CacheFallbackConfig::default(),
            circuit: CacheFallbackCircuitConfig::default(),
            lock: CacheFallbackLockConfig::default(),
            cache: SnapshotCacheConfig::default(),
        }
    }
}

fn duration_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis())
        .unwrap_or(u64::MAX)
        .min(i64::MAX as u64)
}

fn validate_request(request: &SnapshotWrite) -> Result<(), StorageError> {
    request.validate_persisted()?;
    Ok(())
}

fn validate_transaction_request(request: &TransactionalWrite) -> Result<(), StorageError> {
    request.validate_persisted()?;
    tiangz_dbproxy_core::reject_reserved_producer_operation_id(&request.operation_id)?;
    Ok(())
}

fn validate_receipt_lookup(operation_id: &str, record: &RecordKey) -> Result<(), StorageError> {
    tiangz_dbproxy_core::validate_persisted_text(
        operation_id,
        StoreError::EmptyOperationId,
        "operation_id contains NUL",
    )?;
    tiangz_dbproxy_core::reject_reserved_producer_operation_id(operation_id)?;
    record.validate()?;
    Ok(())
}

fn validate_multi_transaction_request(
    request: &MultiRecordTransactionalWrite,
) -> Result<(), StorageError> {
    request.validate_persisted()?;
    tiangz_dbproxy_core::reject_reserved_producer_operation_id(&request.operation_id)?;
    let mut records = request
        .writes
        .iter()
        .map(|write| write.record.clone())
        .collect::<Vec<_>>();
    records.sort_by(|left, right| {
        left.namespace
            .cmp(&right.namespace)
            .then_with(|| left.key.cmp(&right.key))
    });
    for pair in records.windows(2) {
        if pair[0] == pair[1] {
            return Err(StoreError::DuplicateTransactionRecord {
                record: pair[0].clone(),
            }
            .into());
        }
    }
    Ok(())
}

fn revision_to_i64(
    record: &RecordKey,
    revision: Option<Revision>,
) -> Result<Option<i64>, StorageError> {
    revision
        .map(|value| {
            i64::try_from(value.0).map_err(|_| StorageError::RevisionTooLarge {
                record: record.clone(),
            })
        })
        .transpose()
}

fn required_revision_to_i64(record: &RecordKey, revision: Revision) -> Result<i64, StorageError> {
    i64::try_from(revision.0).map_err(|_| StorageError::RevisionTooLarge {
        record: record.clone(),
    })
}

fn schema_version_to_i64(version: u32) -> i64 {
    i64::from(version)
}

fn timestamp_to_i64(record: &RecordKey, timestamp: u64) -> Result<i64, StorageError> {
    i64::try_from(timestamp).map_err(|_| StorageError::TimestampTooLarge {
        record: record.clone(),
    })
}

fn revision_from_i64(record: &RecordKey, value: i64) -> Result<Revision, StorageError> {
    if value < 0 {
        return Err(StorageError::InvalidRevision {
            record: record.clone(),
            value,
        });
    }
    Ok(Revision(value as u64))
}

fn timestamp_from_i64(record: &RecordKey, value: i64) -> Result<u64, StorageError> {
    if value < 0 {
        return Err(StorageError::InvalidTimestamp {
            record: record.clone(),
            value,
        });
    }
    Ok(value as u64)
}

fn snapshot_from_row(row: &Row) -> Result<SnapshotEnvelope, StorageError> {
    let record = RecordKey {
        namespace: row.get(0),
        key: row.get(1),
    };
    Ok(SnapshotEnvelope {
        record: record.clone(),
        schema: row.get(2),
        schema_version: row.get::<_, i64>(3).try_into().map_err(|_| {
            StorageError::SchemaVersionTooLarge {
                record: record.clone(),
            }
        })?,
        revision: revision_from_i64(&record, row.get(4))?,
        payload: row.get(5),
        updated_at_unix_ms: timestamp_from_i64(&record, row.get(6))?,
    })
}

fn snapshot_from_write(request: &SnapshotWrite, revision: Revision) -> SnapshotEnvelope {
    SnapshotEnvelope {
        record: request.record.clone(),
        schema: request.schema.clone(),
        schema_version: request.schema_version,
        revision,
        payload: request.payload.clone(),
        updated_at_unix_ms: request.updated_at_unix_ms,
    }
}

fn snapshot_write_outcome_revision(outcome: SnapshotWriteOutcome) -> Revision {
    match outcome {
        SnapshotWriteOutcome::Applied { revision }
        | SnapshotWriteOutcome::Duplicate { revision } => revision,
    }
}

fn snapshot_from_transactional_write(
    write: &TransactionalRecordWrite,
    revision: Revision,
) -> SnapshotEnvelope {
    SnapshotEnvelope {
        record: write.record.clone(),
        schema: write.schema.clone(),
        schema_version: write.schema_version,
        revision,
        payload: write.payload.clone(),
        updated_at_unix_ms: write.updated_at_unix_ms,
    }
}

fn snapshot_from_single_transactional_write(
    write: &TransactionalWrite,
    revision: Revision,
) -> SnapshotEnvelope {
    SnapshotEnvelope {
        record: write.record.clone(),
        schema: write.schema.clone(),
        schema_version: write.schema_version,
        revision,
        payload: write.payload.clone(),
        updated_at_unix_ms: write.updated_at_unix_ms,
    }
}

fn idempotency_matches(
    row: &Row,
    request: &SnapshotWrite,
    schema_version: i64,
    expected: Option<i64>,
    updated_at_unix_ms: i64,
) -> bool {
    row.get::<_, String>(0) == request.record.namespace
        && row.get::<_, String>(1) == request.record.key
        && row.get::<_, String>(2) == request.schema
        && row.get::<_, i64>(3) == schema_version
        && row.get::<_, Vec<u8>>(4) == request.payload
        && row.get::<_, Option<i64>>(5) == expected
        && row
            .get::<_, Option<i64>>(7)
            .is_none_or(|persisted| persisted == updated_at_unix_ms)
}

fn transaction_matches(
    row: &Row,
    request: &TransactionalWrite,
    schema_version: i64,
    expected_revision: i64,
    updated_at_unix_ms: i64,
) -> bool {
    row.get::<_, String>(0) == request.record.namespace
        && row.get::<_, String>(1) == request.record.key
        && row.get::<_, String>(2) == request.schema
        && row.get::<_, i64>(3) == schema_version
        && row.get::<_, i64>(4) == expected_revision
        && row.get::<_, Vec<u8>>(5) == request.payload
        && row.get::<_, Vec<u8>>(6) == request.result
        && row.get::<_, i64>(8) == updated_at_unix_ms
}

pub(crate) async fn claim_operation(
    transaction: &Transaction<'_>,
    operation_id: &str,
    operation_kind: &'static str,
) -> Result<(), StorageError> {
    transaction
        .execute(
            "INSERT INTO dbproxy_operation_claims (operation_id, operation_kind) VALUES ($1, $2) ON CONFLICT (operation_id) DO NOTHING",
            &[&operation_id, &operation_kind],
        )
        .await?;
    // FOR SHARE orders this commit against receipt retirement (which takes FOR UPDATE SKIP
    // LOCKED on the claim): either retirement waits for this commit, or this commit sees the
    // claim already retired and answers "expired" instead of re-applying the operation.
    let claim = transaction
        .query_one(
            "SELECT operation_kind, retired_at IS NOT NULL FROM dbproxy_operation_claims WHERE operation_id = $1 FOR SHARE",
            &[&operation_id],
        )
        .await?;
    let claimed_kind: String = claim.get(0);
    if claimed_kind != operation_kind {
        return Err(StoreError::OperationIdConflict {
            operation_id: operation_id.to_string(),
        }
        .into());
    }
    if claim.get::<_, bool>(1) {
        return Err(StoreError::OperationExpired {
            operation_id: operation_id.to_string(),
        }
        .into());
    }
    Ok(())
}

pub(crate) struct PersistedTransactionalSnapshot {
    pub schema_version: i64,
    pub expected_revision: i64,
    pub new_revision: i64,
    pub updated_at_unix_ms: i64,
}

/// Persist the final snapshot with the CAS predicate repeated in the mutation itself.
///
/// The preceding `FOR UPDATE` protects existing rows. Repeating the predicate here also protects
/// first creation from a concurrent single-record API that does not participate in the advisory
/// lock used by multi-record transactions.
pub(crate) async fn persist_transactional_snapshot(
    transaction: &Transaction<'_>,
    write: &TransactionalRecordWrite,
    revision: Revision,
) -> Result<PersistedTransactionalSnapshot, StorageError> {
    let schema_version = schema_version_to_i64(write.schema_version);
    let expected_revision = required_revision_to_i64(&write.record, write.expected_revision)?;
    let new_revision = required_revision_to_i64(&write.record, revision)?;
    let updated_at_unix_ms = timestamp_to_i64(&write.record, write.updated_at_unix_ms)?;
    let persisted = transaction
        .query_opt(
            r#"
INSERT INTO dbproxy_snapshots
    (namespace, record_key, schema_name, schema_version, revision, payload, updated_at_unix_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (namespace, record_key) DO UPDATE
SET schema_name = EXCLUDED.schema_name,
    schema_version = EXCLUDED.schema_version,
    revision = EXCLUDED.revision,
    payload = EXCLUDED.payload,
    updated_at_unix_ms = EXCLUDED.updated_at_unix_ms
WHERE dbproxy_snapshots.revision = $8
RETURNING revision
"#,
            &[
                &write.record.namespace,
                &write.record.key,
                &write.schema,
                &schema_version,
                &new_revision,
                &write.payload,
                &updated_at_unix_ms,
                &expected_revision,
            ],
        )
        .await?;
    let Some(persisted) = persisted else {
        let actual = transaction
            .query_opt(
                "SELECT revision FROM dbproxy_snapshots WHERE namespace = $1 AND record_key = $2",
                &[&write.record.namespace, &write.record.key],
            )
            .await?
            .map(|row| revision_from_i64(&write.record, row.get(0)))
            .transpose()?
            .unwrap_or(Revision::ZERO);
        return Err(StoreError::RevisionConflict {
            record: write.record.clone(),
            expected: Some(write.expected_revision),
            actual,
        }
        .into());
    };
    let persisted_revision = revision_from_i64(&write.record, persisted.get(0))?;
    if persisted_revision != revision {
        return Err(StorageError::PersistenceProtocol(format!(
            "snapshot mutation returned revision {} instead of {} for {:?}",
            persisted_revision.0, revision.0, write.record
        )));
    }
    Ok(PersistedTransactionalSnapshot {
        schema_version,
        expected_revision,
        new_revision,
        updated_at_unix_ms,
    })
}

pub(crate) struct ReconnectingPostgresClient {
    url: Arc<str>,
    client: Client,
    reconnect_cooldown: Duration,
    retry_at: Option<Instant>,
    diagnostics: Arc<postgres_diagnostics::Diagnostics>,
    application_name: Option<String>,
    identity_pending: bool,
}

impl ReconnectingPostgresClient {
    async fn connect(url: &str) -> Result<Self, StorageError> {
        Ok(Self {
            url: Arc::from(url),
            client: open_postgres(url).await?,
            reconnect_cooldown: Duration::ZERO,
            retry_at: None,
            diagnostics: Arc::new(postgres_diagnostics::Diagnostics::default()),
            application_name: None,
            identity_pending: false,
        })
    }

    pub(crate) async fn ensure_connected(&mut self) -> Result<(), StorageError> {
        if self.client.is_closed() {
            self.diagnostics.disconnected();
            if let Some(remaining) = self
                .retry_at
                .and_then(|at| at.checked_duration_since(Instant::now()))
            {
                return Err(StorageError::PostgresReconnectCooldown {
                    retry_after_ms: duration_millis(remaining),
                });
            }
            let mut attempt = postgres_request::ReconnectAttempt {
                retry_at: &mut self.retry_at,
                cooldown: self.reconnect_cooldown,
                succeeded: false,
            };
            self.client = open_postgres(&self.url).await?;
            self.identity_pending = self.application_name.is_some();
            attempt.succeeded = true;
        }
        if self.identity_pending {
            self.identify_backend().await?;
        }
        Ok(())
    }

    async fn identify_backend(&mut self) -> Result<(), StorageError> {
        let application = self
            .application_name
            .as_deref()
            .expect("diagnostic identity configured");
        let row = timeout(
            Duration::from_millis(DEFAULT_POSTGRES_RECONNECT_TIMEOUT_MS),
            self.client.query_one(
                "SELECT pg_backend_pid(), set_config('application_name', $1, false)",
                &[&application],
            ),
        )
        .await
        .map_err(|_| StorageError::PostgresConnectTimeout {
            timeout_ms: DEFAULT_POSTGRES_RECONNECT_TIMEOUT_MS,
        })??;
        self.diagnostics.connected(Some(row.get(0)));
        self.identity_pending = false;
        Ok(())
    }

    pub(crate) fn as_client(&self) -> &Client {
        &self.client
    }
}

impl Deref for ReconnectingPostgresClient {
    type Target = Client;

    fn deref(&self) -> &Self::Target {
        &self.client
    }
}

impl DerefMut for ReconnectingPostgresClient {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.client
    }
}

/// 连接串未指定时的网络保护。发送超时限制未获 TCP 确认的数据，不是 SQL 执行时限；
/// 保活探测空闲连接，实际断开时间取决于系统支持和这些选项的共同作用。
/// Network guards for unacknowledged TCP data and dead idle connections, not SQL deadlines.
/// Explicit connection parameters retain tokio-postgres semantics, including zero/default values.
/// This driver's timeout/interval parameters use seconds; retries is a count. OS support varies.
pub const DEFAULT_POSTGRES_TCP_USER_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_POSTGRES_KEEPALIVE_IDLE: Duration = Duration::from_secs(30);
pub const DEFAULT_POSTGRES_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
pub const DEFAULT_POSTGRES_KEEPALIVE_RETRIES: u32 = 3;
/// 只补连接串未指定的选项；保留显式关闭及库默认值。
/// Fill absent parameters only, preserving explicitly requested library defaults or disabling.
pub fn postgres_config(url: &str) -> Result<tokio_postgres::Config, StorageError> {
    let mut config: tokio_postgres::Config = url.parse()?;
    let keys = postgres_parameter_names(url);
    let absent = |name: &str| !keys.iter().any(|key| key == name);
    if absent("tcp_user_timeout") {
        config.tcp_user_timeout(DEFAULT_POSTGRES_TCP_USER_TIMEOUT);
    }
    if config.get_keepalives() {
        if absent("keepalives_idle") {
            config.keepalives_idle(DEFAULT_POSTGRES_KEEPALIVE_IDLE);
        }
        if absent("keepalives_interval") {
            config.keepalives_interval(DEFAULT_POSTGRES_KEEPALIVE_INTERVAL);
        }
        if absent("keepalives_retries") {
            config.keepalives_retries(DEFAULT_POSTGRES_KEEPALIVE_RETRIES);
        }
    }
    Ok(config)
}

// 先由驱动验证完整语法，再只提取参数名。不能在密码或引号内容里搜索关键字。
// Called after driver validation; extract names without mistaking quoted/escaped values for keys.
fn postgres_parameter_names(connection: &str) -> Vec<String> {
    if connection.starts_with("postgres://") || connection.starts_with("postgresql://") {
        // Match the driver's credential split before looking for the query delimiter.
        let location = connection
            .split_once('@')
            .map_or(connection, |(_, rest)| rest);
        return location
            .split_once('?')
            .map_or_else(Vec::new, |(_, query)| {
                form_urlencoded::parse(query.as_bytes())
                    .map(|(key, _)| key.into_owned())
                    .collect()
            });
    }
    let mut names = Vec::new();
    let mut chars = connection.chars().peekable();
    while chars.peek().is_some() {
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        let key: String = chars.by_ref().take_while(|c| *c != '=').collect();
        if key.trim().is_empty() {
            break;
        }
        names.push(key.trim().to_owned());
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        let quoted = chars.peek() == Some(&'\'');
        if quoted {
            chars.next();
        }
        while let Some(c) = chars.next() {
            if c == '\\' {
                chars.next();
            } else if (quoted && c == '\'') || (!quoted && c.is_whitespace()) {
                break;
            }
        }
    }
    names
}

#[cfg(test)]
mod postgres_config_tests {
    use super::*;

    #[test]
    fn network_guards_fill_unset_values() {
        let config = postgres_config("postgres://u:p@db:5432/x").unwrap();
        assert_eq!(
            config.get_tcp_user_timeout(),
            Some(&DEFAULT_POSTGRES_TCP_USER_TIMEOUT)
        );
        assert!(config.get_keepalives());
        assert_eq!(
            config.get_keepalives_idle(),
            DEFAULT_POSTGRES_KEEPALIVE_IDLE
        );
        assert_eq!(
            config.get_keepalives_interval(),
            Some(DEFAULT_POSTGRES_KEEPALIVE_INTERVAL)
        );
        assert_eq!(
            config.get_keepalives_retries(),
            Some(DEFAULT_POSTGRES_KEEPALIVE_RETRIES)
        );
    }

    #[test]
    fn url_parameters_override_the_guards() {
        let config = postgres_config(
            "postgres://u:p@db:5432/x?tcp_user_timeout=5&keepalives_idle=60&keepalives_interval=7&keepalives_retries=9",
        )
        .unwrap();
        assert_eq!(config.get_tcp_user_timeout(), Some(&Duration::from_secs(5)));
        assert_eq!(config.get_keepalives_idle(), Duration::from_secs(60));
        assert_eq!(
            config.get_keepalives_interval(),
            Some(Duration::from_secs(7))
        );
        assert_eq!(config.get_keepalives_retries(), Some(9));
        let off = postgres_config("postgres://u:p@db:5432/x?keepalives=0").unwrap();
        assert!(!off.get_keepalives());
        assert_eq!(off.get_keepalives_interval(), None);
        assert_eq!(
            off.get_tcp_user_timeout(),
            Some(&DEFAULT_POSTGRES_TCP_USER_TIMEOUT)
        );
    }

    #[test]
    fn explicit_zero_and_library_defaults_are_preserved() {
        for connection in [
            "postgres://u:p@db/x?tcp_user_timeout=0&keepalives_idle=7200&keepalives_interval=0&keepalives_retries=0",
            "host=db tcp_user_timeout = 0 keepalives_idle='7200' keepalives_interval=0 keepalives_retries=0",
            "postgresql://u:p@db/x?%74cp_user_timeout=0&keepalives_idle=7200&keepalives_interval=0&keepalives_retries=0",
            "postgres://u:p?literal@db/x?tcp_user_timeout=0&keepalives_idle=7200&keepalives_interval=0&keepalives_retries=0",
        ] {
            let config = postgres_config(connection).unwrap();
            assert_eq!(config.get_tcp_user_timeout(), None);
            assert_eq!(config.get_keepalives_idle(), Duration::from_secs(7200));
            assert_eq!(config.get_keepalives_interval(), None);
            assert_eq!(config.get_keepalives_retries(), Some(0));
        }
        for connection in [
            "host=db password='tcp_user_timeout=0 keepalives_idle=7200'",
            r"host=db password=tcp_user_timeout=0\ keepalives_idle=7200",
            "postgres://u:tcp_user_timeout=0@db/x",
        ] {
            let config = postgres_config(connection).unwrap();
            assert_eq!(
                config.get_tcp_user_timeout(),
                Some(&DEFAULT_POSTGRES_TCP_USER_TIMEOUT)
            );
            assert_eq!(
                config.get_keepalives_idle(),
                DEFAULT_POSTGRES_KEEPALIVE_IDLE
            );
        }
    }
}

async fn open_postgres(url: &str) -> Result<Client, StorageError> {
    let timeout_duration = Duration::from_millis(DEFAULT_POSTGRES_RECONNECT_TIMEOUT_MS);
    let config = postgres_config(url)?;
    let (client, connection) = timeout(timeout_duration, config.connect(NoTls))
        .await
        .map_err(|_| StorageError::PostgresConnectTimeout {
            timeout_ms: DEFAULT_POSTGRES_RECONNECT_TIMEOUT_MS,
        })??;
    // The driver task inherits the caller's span, so its log line names the tenant.
    tokio::spawn(
        async move {
            if let Err(error) = connection.await {
                let error = postgres_error_text(&error);
                tracing::warn!(%error, "postgres connection stopped; the next operation will reconnect");
            }
        }
        .in_current_span(),
    );
    Ok(client)
}

/// 错误原因写入日志：数据库错误取级别、SQLSTATE 与消息，不含可能带键值的 detail；
/// 其他错误逐层展开来源。`tokio_postgres::Error` 自身只显示 "db error"。
/// Log text for a PostgreSQL error: severity, SQLSTATE and message for server errors (never the
/// `detail`, which can carry key values); otherwise the source chain. The error's own Display is
/// only "db error", which hid every cause in the 2026-09-24 fault runs.
pub fn postgres_error_text(error: &tokio_postgres::Error) -> String {
    if let Some(db) = error.as_db_error() {
        return format!("{} {}: {}", db.severity(), db.code().code(), db.message());
    }
    let mut text = error.to_string();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

async fn apply_schema_migration(
    transaction: &Transaction<'_>,
    version: i32,
    name: &'static str,
    sql: &str,
) -> Result<(), StorageError> {
    if let Some(row) = transaction
        .query_opt(
            "SELECT name FROM dbproxy_schema_migrations WHERE version = $1",
            &[&version],
        )
        .await?
    {
        let actual: String = row.get(0);
        if actual != name {
            return Err(StorageError::SchemaMigrationConflict {
                version,
                expected: name,
                actual,
            });
        }
        return Ok(());
    }

    transaction.batch_execute(sql).await?;
    transaction
        .execute(
            "INSERT INTO dbproxy_schema_migrations (version, name) VALUES ($1, $2)",
            &[&version, &name],
        )
        .await?;
    Ok(())
}

async fn validate_snapshot_partition_layout(
    transaction: &Transaction<'_>,
) -> Result<(), StorageError> {
    let Some(parent) = transaction
        .query_opt(
            r#"
SELECT relation.relkind::TEXT, pg_get_partkeydef(relation.oid)
FROM pg_class AS relation
WHERE relation.oid = to_regclass('dbproxy_snapshots')
"#,
            &[],
        )
        .await?
    else {
        return Err(StorageError::InvalidSnapshotPartitionLayout(
            "dbproxy_snapshots does not exist".to_string(),
        ));
    };
    let relation_kind: String = parent.get(0);
    let partition_key: Option<String> = parent.get(1);
    if relation_kind != "p" || partition_key.as_deref() != Some("HASH (namespace, record_key)") {
        return Err(StorageError::InvalidSnapshotPartitionLayout(format!(
            "expected a HASH (namespace, record_key) parent, found kind={relation_kind:?}, key={partition_key:?}"
        )));
    }

    let rows = transaction
        .query(
            r#"
SELECT child.relname, pg_get_expr(child.relpartbound, child.oid)
FROM pg_inherits AS inheritance
JOIN pg_class AS child ON child.oid = inheritance.inhrelid
WHERE inheritance.inhparent = to_regclass('dbproxy_snapshots')
"#,
            &[],
        )
        .await?;
    let actual = rows
        .into_iter()
        .map(|row| (row.get::<_, String>(0), row.get::<_, String>(1)))
        .collect::<HashSet<_>>();
    let expected = (0..SNAPSHOT_PARTITION_COUNT)
        .map(|remainder| {
            (
                format!("dbproxy_snapshots_p{remainder:02}"),
                format!(
                    "FOR VALUES WITH (modulus {SNAPSHOT_PARTITION_COUNT}, remainder {remainder})"
                ),
            )
        })
        .collect::<HashSet<_>>();
    if actual != expected {
        return Err(StorageError::InvalidSnapshotPartitionLayout(format!(
            "expected {SNAPSHOT_PARTITION_COUNT} canonical hash partitions, found {}",
            actual.len()
        )));
    }
    Ok(())
}

pub(crate) type SharedPostgresClient = Arc<postgres_diagnostics::PostgresConnection>;

/// PostgreSQL 快照存储。
/// PostgreSQL snapshot store.
///
/// 幂等记录与快照写入在同一个 PostgreSQL 事务中提交。
/// The idempotency receipt and snapshot mutation commit in one PostgreSQL transaction.
#[derive(Clone)]
pub struct PostgresSnapshotStore {
    client: SharedPostgresClient,
    read_pool: Option<PostgresReadPool>,
    metrics: Arc<StorageMetrics>,
    connection_wait_timeout: Option<Duration>,
    read_operation: &'static str,
    lease_authority_writable: Arc<AtomicBool>,
}

impl PostgresSnapshotStore {
    /// 连接数据库并执行幂等表与快照表迁移。
    /// Connect and apply the snapshot/idempotency schema.
    pub async fn connect(url: &str) -> Result<Self, StorageError> {
        let store = Self::connect_existing(url).await?;
        store.migrate().await?;
        Ok(store)
    }

    /// 管理查询连接不执行迁移、不启动队列 worker。
    /// Administrative connections do not migrate schemas or start workers.
    pub async fn connect_existing(url: &str) -> Result<Self, StorageError> {
        Ok(Self {
            client: Arc::new(postgres_diagnostics::PostgresConnection::new(
                ReconnectingPostgresClient::connect(url).await?,
            )),
            read_pool: None,
            metrics: Arc::new(StorageMetrics::default()),
            connection_wait_timeout: None,
            read_operation: "load",
            lease_authority_writable: Arc::new(AtomicBool::new(true)),
        })
    }

    /// 绑定共享的本地租约权威可写开关（用于多连接分片共享同一失主/只读切换信号）。
    /// Attaches a shared local writability flag across shards of the same authority instance.
    pub fn with_lease_authority_writable(mut self, writable: Arc<AtomicBool>) -> Self {
        self.lease_authority_writable = writable;
        self
    }

    /// 切换本地租约权威可写开关；置为 `false` 后所有租约授予、续租与受保护写均立即拒绝。
    /// Toggles local lease authority writability; when `false`, lease grants/renews and fenced writes fail closed.
    pub fn set_lease_authority_writable(&self, writable: bool) {
        self.lease_authority_writable
            .store(writable, Ordering::Release);
    }

    /// 返回当前本地租约权威可写标记。
    /// Returns the local lease authority writability flag.
    pub fn is_lease_authority_writable(&self) -> bool {
        self.lease_authority_writable.load(Ordering::Acquire)
    }

    /// 请求连接在迁移完成后启用排队预算；迁移和独立维护构造入口保持原语义。
    /// Enable request budgets after migration; legacy maintenance constructors stay unchanged.
    pub async fn connect_with_request_config(
        url: &str,
        config: PostgresRequestConfig,
    ) -> Result<Self, StorageError> {
        let config = config.validate()?;
        let mut store = Self::connect(url).await?;
        store.configure_requests(config).await;
        Ok(store)
    }

    /// 仅在新连接发布给调用者前设置策略，避免克隆之间出现不同预算。
    /// Set policy before exposing a new connection, so public clones share one policy.
    async fn configure_requests(&mut self, config: PostgresRequestConfig) {
        self.connection_wait_timeout = Some(config.connection_wait_timeout);
        self.client
            .lock_for("configure_request_policy", None, 0, None)
            .await
            .expect("unbounded startup lock")
            .reconnect_cooldown = config.reconnect_cooldown;
    }

    /// Identify a server connection in pg_stat_activity. Call before exposing it to workers.
    /// A request shard uses Some(index); the separate maintenance connection uses None.
    pub async fn identify_connection(&self, shard: Option<usize>) -> Result<(), StorageError> {
        self.client.diagnostics.identify(shard);
        let role = if shard.is_some() {
            "request"
        } else {
            "maintenance"
        };
        let application = format!("tzdb:{}:{role}:{}", std::process::id(), shard.unwrap_or(0));
        let mut client = self
            .client
            .lock_for("identify_connection", None, 0, None)
            .await
            .expect("unbounded startup lock");
        client.application_name = Some(application);
        client.identity_pending = true;
        client.identify_backend().await
    }

    /// 记录排队及取消耗时；执行阶段在调用者取得锁后开始。
    /// Observe queueing and cancellation; callers start execution timing after acquisition.
    async fn request_client(
        &self,
        operation: &'static str,
        correlation: Option<&str>,
        batch_size: usize,
    ) -> Result<postgres_diagnostics::PostgresGuard<'_>, StorageError> {
        let result = self
            .metrics
            .latency
            .measure(
                Stage::PostgresQueue,
                self.client.lock_for(
                    operation,
                    correlation,
                    batch_size,
                    self.connection_wait_timeout,
                ),
            )
            .await;
        if matches!(
            result,
            Err(StorageError::PostgresConnectionWaitTimeout { .. })
        ) {
            self.metrics.latency.timed_out(Stage::PostgresQueue);
        }
        result
    }

    /// Attach one shared primary read pool before publishing this store.
    pub fn with_read_pool(mut self, pool: PostgresReadPool) -> Self {
        self.read_pool = Some(pool);
        self
    }

    /// 读请求优先使用租户读池；未配置读池时走写连接，保留操作诊断与连接等待期限。
    /// Reads prefer the tenant read pool; without one they use the write connection with its
    /// operation diagnostics and connection-wait deadline.
    async fn read_client(
        &self,
        operation: &'static str,
        correlation: Option<&str>,
        batch_size: usize,
    ) -> Result<postgres_read_pool::ReadClient<'_>, StorageError> {
        match &self.read_pool {
            Some(pool) => {
                self.metrics
                    .latency
                    .measure(Stage::PostgresQueue, async {
                        self.metrics
                            .latency
                            .measure(Stage::PostgresReadQueue, pool.acquire())
                            .await
                            .map(postgres_read_pool::ReadClient::Pooled)
                    })
                    .await
            }
            None => self
                .request_client(operation, correlation, batch_size)
                .await
                .map(postgres_read_pool::ReadClient::Shared),
        }
    }

    /// 在全局迁移锁下仅执行尚未登记的 schema migration。
    /// Apply each schema migration once while holding the global migration lock.
    pub async fn migrate(&self) -> Result<(), StorageError> {
        let client = self
            .metrics
            .latency
            .measure(
                Stage::PostgresQueue,
                self.client.lock_for("migrate", None, 0, None),
            )
            .await;
        let mut client = client.expect("unbounded migration lock");
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        // 多个DBProxy进程可能同时启动；事务级 advisory lock 防止DDL在 PostgreSQL 系统目录上竞争。
        // Multiple DBProxy processes may start together; a transaction advisory lock serializes DDL.
        transaction
            .execute("SELECT pg_advisory_xact_lock($1)", &[&MIGRATION_LOCK_ID])
            .await?;
        let migration_registry_exists: bool = transaction
            .query_one(
                "SELECT to_regclass('dbproxy_schema_migrations') IS NOT NULL",
                &[],
            )
            .await?
            .get(0);
        if !migration_registry_exists {
            transaction
                .batch_execute(SCHEMA_MIGRATION_BOOTSTRAP)
                .await?;
        }
        apply_schema_migration(&transaction, 1, "snapshot", SNAPSHOT_MIGRATION).await?;
        validate_snapshot_partition_layout(&transaction).await?;
        apply_schema_migration(&transaction, 2, "transactional", TRANSACTION_MIGRATION).await?;
        apply_schema_migration(
            &transaction,
            3,
            "multi-transactional",
            MULTI_TRANSACTION_MIGRATION,
        )
        .await?;
        apply_schema_migration(&transaction, 4, "cache-repair", CACHE_REPAIR_MIGRATION).await?;
        apply_schema_migration(&transaction, 5, "trade-outbox", TRADE_OUTBOX_MIGRATION).await?;
        apply_schema_migration(
            &transaction,
            6,
            "operation-registry",
            OPERATION_REGISTRY_MIGRATION,
        )
        .await?;
        apply_schema_migration(&transaction, 7, "hardening", HARDENING_MIGRATION).await?;
        apply_schema_migration(
            &transaction,
            8,
            "generic-commit",
            include_str!("../migrations/008_generic_commit.sql"),
        )
        .await?;
        apply_schema_migration(
            &transaction,
            9,
            "outbox-relay",
            include_str!("../migrations/009_outbox_relay.sql"),
        )
        .await?;
        apply_schema_migration(
            &transaction,
            10,
            "cache-repair-leases",
            include_str!("../migrations/010_cache_repair_leases.sql"),
        )
        .await?;
        apply_schema_migration(
            &transaction,
            11,
            "outbox-index-cleanup",
            include_str!("../migrations/011_outbox_index_cleanup.sql"),
        )
        .await?;
        apply_schema_migration(
            &transaction,
            12,
            "queued-fence",
            include_str!("../migrations/012_queued_fence.sql"),
        )
        .await?;
        apply_schema_migration(
            &transaction,
            13,
            "query-indexes",
            include_str!("../migrations/013_query_indexes.sql"),
        )
        .await?;
        apply_schema_migration(
            &transaction,
            14,
            "cache-repair-claim-indexes",
            include_str!("../migrations/014_cache_repair_claim_indexes.sql"),
        )
        .await?;
        apply_schema_migration(
            &transaction,
            15,
            "receipt-retention",
            include_str!("../migrations/015_receipt_retention.sql"),
        )
        .await?;
        apply_schema_migration(
            &transaction,
            16,
            "operation-retirement",
            include_str!("../migrations/016_operation_retirement.sql"),
        )
        .await?;
        apply_schema_migration(
            &transaction,
            17,
            "retired-operation-purge",
            include_str!("../migrations/017_retired_operation_purge.sql"),
        )
        .await?;
        apply_schema_migration(
            &transaction,
            18,
            "producer-watermarks",
            include_str!("../migrations/018_producer_watermarks.sql"),
        )
        .await?;
        apply_schema_migration(
            &transaction,
            19,
            "immutable-fact-archive",
            include_str!("../migrations/019_immutable_fact_archive.sql"),
        )
        .await?;
        apply_schema_migration(
            &transaction,
            20,
            "lease-authority",
            include_str!("../migrations/020_lease_authority.sql"),
        )
        .await?;
        schema_indexes::validate(&transaction).await?;
        transaction.commit().await?;
        Ok(())
    }

    /// 只读核对全库关键索引，供巡检使用；不会执行迁移或重建索引。
    /// Read-only verification for diagnostics; never migrates or rebuilds indexes.
    pub async fn validate_schema_indexes(&self) -> Result<(), StorageError> {
        let mut client = self
            .client
            .lock_for("validate_schema_indexes", None, 0, None)
            .await
            .expect("unbounded diagnostics lock");
        client.ensure_connected().await?;
        schema_indexes::validate(client.as_client()).await
    }

    pub fn cache_repair_queue(&self) -> PostgresCacheRepairQueue {
        PostgresCacheRepairQueue::new(
            Arc::clone(&self.client),
            self.connection_wait_timeout,
            Arc::clone(&self.metrics),
        )
    }

    pub fn outbox_queue(&self) -> PostgresOutboxQueue {
        PostgresOutboxQueue::new(Arc::clone(&self.client))
    }

    /// Query one byte-budgeted page of recent committed unconditional (`expected_revision IS NULL`)
    /// `dbproxy_idempotency` rows within `retention`, ordered newest-first for startup Redis
    /// deduplication backfill across upgrades from v0.7.6.
    /// Computes each row's 40-char SHA-1 fingerprint immediately while scanning and drops `payload`
    /// without accumulating snapshot payloads in memory.
    pub async fn load_recent_queued_idempotency_page(
        &self,
        retention: Duration,
        after: Option<&(SystemTime, String)>,
        limit: i64,
    ) -> Result<CommittedIdempotencyPage, StorageError> {
        self.load_recent_queued_idempotency_page_with_budget(
            retention,
            after,
            limit,
            IDEMPOTENCY_BACKFILL_PAGE_BYTE_BUDGET,
        )
        .await
    }

    /// Same as [`Self::load_recent_queued_idempotency_page`] with an explicit per-page byte budget.
    pub async fn load_recent_queued_idempotency_page_with_budget(
        &self,
        retention: Duration,
        after: Option<&(SystemTime, String)>,
        limit: i64,
        max_page_bytes: i64,
    ) -> Result<CommittedIdempotencyPage, StorageError> {
        if limit <= 0 || retention.is_zero() || max_page_bytes <= 0 {
            return Ok(CommittedIdempotencyPage::default());
        }
        let retention_secs = retention.as_secs_f64();
        let after_recorded_at = after.map(|(ts, _)| *ts);
        let after_request_id = after.map(|(_, id)| id.as_str());
        let mut client = self
            .read_client(
                "load_recent_queued_idempotency_page",
                after_request_id,
                limit as usize,
            )
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresReadOperation);
        client.ensure_connected().await?;
        let rows = client
            .query(
                LOAD_RECENT_QUEUED_IDEMPOTENCY_PAGE_SQL,
                &[
                    &retention_secs,
                    &after_recorded_at,
                    &after_request_id,
                    &limit,
                    &max_page_bytes,
                ],
            )
            .await?;
        let scanned_rows = rows.len();
        let candidate_count = rows.first().map(|row| row.get::<_, i64>(9)).unwrap_or(0);
        let has_more = scanned_rows > 0
            && ((scanned_rows as i64) < candidate_count || candidate_count >= limit);
        let mut records = Vec::with_capacity(scanned_rows);
        let mut next_cursor = None;
        for row in rows {
            let request_id: String = row.get(0);
            let namespace: String = row.get(1);
            let key: String = row.get(2);
            let schema: String = row.get(3);
            let schema_version: i64 = row.get(4);
            let payload: Vec<u8> = row.get(5);
            let updated_at_unix_ms: Option<i64> = row.get(6);
            let recorded_at: SystemTime = row.get(7);
            let remaining_ttl_ms: i64 = row.get(8);
            next_cursor = Some((recorded_at, request_id.clone()));

            let Ok(record) = RecordKey::new(namespace, key) else {
                tracing::warn!(%request_id, "skipping malformed record key during idempotency backfill");
                continue;
            };
            let Ok(schema_version) = u32::try_from(schema_version) else {
                tracing::warn!(%request_id, schema_version, "skipping out-of-range schema_version during idempotency backfill");
                continue;
            };
            let Ok(updated_at_unix_ms) = u64::try_from(updated_at_unix_ms.unwrap_or(0)) else {
                tracing::warn!(%request_id, "skipping negative timestamp during idempotency backfill");
                continue;
            };
            let Ok(remaining_ttl_ms) = u64::try_from(remaining_ttl_ms) else {
                continue;
            };
            let request = SnapshotWrite {
                request_id,
                record,
                schema,
                schema_version,
                payload,
                expected_revision: None,
                updated_at_unix_ms,
            };
            if let Err(error) = request.validate_persisted() {
                tracing::warn!(request_id = %request.request_id, %error, "skipping invalid persisted snapshot receipt during idempotency backfill");
                continue;
            }
            // Compute the 40-char SHA-1 fingerprint immediately and drop `request` (and its payload).
            match CommittedIdempotencyRecord::from_snapshot_write(&request, remaining_ttl_ms) {
                Ok(compact) => records.push(compact),
                Err(error) => {
                    tracing::warn!(request_id = %request.request_id, %error, "skipping snapshot receipt that failed fingerprinting during idempotency backfill");
                }
            }
        }
        Ok(CommittedIdempotencyPage {
            records,
            next_cursor,
            scanned_rows,
            has_more,
        })
    }

    /// 在一次数据库查询中读取多条快照，并保持调用方的记录顺序与缺失位置。
    /// Load multiple snapshots in one query while preserving input order and missing positions.
    pub async fn load_multi(
        &self,
        records: &[RecordKey],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, StorageError> {
        if records.is_empty() {
            return Ok(Vec::new());
        }
        for record in records {
            record.validate()?;
        }
        let namespaces = records
            .iter()
            .map(|record| record.namespace.clone())
            .collect::<Vec<_>>();
        let keys = records
            .iter()
            .map(|record| record.key.clone())
            .collect::<Vec<_>>();
        let mut client = self.read_client("load_multi", None, records.len()).await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresReadOperation);
        client.ensure_connected().await?;
        let rows = client
            .query(
                include_str!("snapshot_load_multi.sql"),
                &[&namespaces, &keys],
            )
            .await?;
        let mut snapshots = HashMap::with_capacity(rows.len());
        for row in &rows {
            let snapshot = snapshot_from_row(row)?;
            snapshots.insert(snapshot.record.clone(), snapshot);
        }
        Ok(records
            .iter()
            .map(|record| snapshots.get(record).cloned())
            .collect())
    }

    /// Save independent snapshots with one PostgreSQL transaction/commit while preserving a
    /// result for every record. Expected revision and idempotency conflicts only reject their
    /// own entry; a PostgreSQL/protocol failure aborts the complete batch so callers can retry
    /// every request with the same request IDs.
    pub async fn save_batch(
        &mut self,
        requests: &[SnapshotWrite],
    ) -> Result<Vec<Result<SnapshotWriteOutcome, StorageError>>, StorageError> {
        self.save_batch_fenced(requests, None, None).await
    }

    /// 携带可选批级与逐条租约凭证执行快照批量保存；所有租约凭证在同事务写入快照前按确定性锁序校验。
    /// Persists a snapshot batch with optional batch-level and per-item `LeaseFenceToken` checks in the same transaction.
    pub async fn save_batch_with_lease_fences(
        &mut self,
        tenant_id: &str,
        requests: &[SnapshotWrite],
        batch_fences: &[LeaseFenceToken],
        per_item_fences: &[Vec<LeaseFenceToken>],
    ) -> Result<Vec<Result<SnapshotWriteOutcome, StorageError>>, StorageError> {
        if !per_item_fences.is_empty() && per_item_fences.len() != requests.len() {
            return Err(StorageError::PersistenceProtocol(
                "per-item lease fences do not match snapshot batch length".to_string(),
            ));
        }
        let has_any_fences = !batch_fences.is_empty()
            || per_item_fences
                .iter()
                .any(|item_fences| !item_fences.is_empty());
        if !has_any_fences {
            return self.save_batch_fenced(requests, None, None).await;
        }
        lease_authority::validate_tenant_id(tenant_id)?;
        let normalized_batch = normalize_lease_fences(batch_fences)?;
        let normalized_items = if per_item_fences.is_empty() {
            (0..requests.len()).map(|_| Ok(Vec::new())).collect()
        } else {
            lease_authority::normalize_per_item_fences(per_item_fences)
        };
        self.save_batch_fenced(
            requests,
            None,
            Some(SaveBatchLeaseContext {
                tenant_id,
                batch_fences: normalized_batch,
                item_fences: normalized_items,
            }),
        )
        .await
    }

    /// 排队写落库：每条带入队时的防护序号，只有序号大于已存序号才覆盖。序号不更新的迟到旧值不写入，
    /// 返回 Duplicate 与当前版本，调用方照常确认。事务设语句超时，由PG端取消而不是在租约过期后才提交。
    /// Flush queued writes: each carries its enqueue fence sequence and only overwrites a smaller stored one. A late
    /// older value is not written and returns Duplicate with the current revision, so the caller acknowledges it as
    /// usual. The transaction carries a statement timeout so PostgreSQL cancels it instead of committing after the
    /// lease has expired.
    pub async fn save_queued_batch(
        &mut self,
        requests: &[SnapshotWrite],
        fence_sequences: &[u64],
    ) -> Result<Vec<Result<SnapshotWriteOutcome, StorageError>>, StorageError> {
        if fence_sequences.len() != requests.len() {
            return Err(StorageError::PersistenceProtocol(
                "queued batch fence sequences do not match its writes".to_string(),
            ));
        }
        self.save_batch_fenced(requests, Some(fence_sequences), None)
            .await
    }

    async fn save_batch_fenced(
        &mut self,
        requests: &[SnapshotWrite],
        fence_sequences: Option<&[u64]>,
        lease_context: Option<SaveBatchLeaseContext<'_>>,
    ) -> Result<Vec<Result<SnapshotWriteOutcome, StorageError>>, StorageError> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        let mut prepared = Vec::with_capacity(requests.len());
        let mut results = std::iter::repeat_with(|| None)
            .take(requests.len())
            .collect::<Vec<Option<Result<SnapshotWriteOutcome, StorageError>>>>();
        let (lease_tenant, batch_fences, item_fences) = match lease_context {
            Some(SaveBatchLeaseContext {
                tenant_id: tenant,
                batch_fences: batch,
                item_fences: items,
            }) => {
                let mut valid_items = Vec::with_capacity(items.len());
                for (index, item) in items.into_iter().enumerate() {
                    match item {
                        Ok(tokens) => valid_items.push(Some(tokens)),
                        Err(error) => {
                            valid_items.push(None);
                            results[index] = Some(Err(error));
                        }
                    }
                }
                (Some(tenant), batch, Some(valid_items))
            }
            None => (None, Vec::new(), None),
        };
        for (index, request) in requests.iter().enumerate() {
            if results[index].is_some() {
                prepared.push(None);
                continue;
            }
            let values = (|| -> Result<_, StorageError> {
                validate_request(request)?;
                let fence = fence_sequences
                    .map(|sequences| {
                        if request.expected_revision.is_some() {
                            return Err(StorageError::from(
                                StoreError::QueuedSnapshotRequiresUnconditionalWrite {
                                    record: request.record.clone(),
                                },
                            ));
                        }
                        i64::try_from(sequences[index]).map_err(|_| {
                            StorageError::PersistenceProtocol(
                                "queued fence sequence is too large".to_string(),
                            )
                        })
                    })
                    .transpose()?;
                Ok((
                    schema_version_to_i64(request.schema_version),
                    revision_to_i64(&request.record, request.expected_revision)?,
                    timestamp_to_i64(&request.record, request.updated_at_unix_ms)?,
                    fence,
                ))
            })();
            match values {
                Ok(values) => prepared.push(Some(values)),
                Err(error) => {
                    prepared.push(None);
                    results[index] = Some(Err(error));
                }
            }
        }
        if prepared.iter().all(Option::is_none) && batch_fences.is_empty() {
            return Ok(results
                .into_iter()
                .map(|result| result.expect("invalid batch entry must have a result"))
                .collect());
        }

        let mut client = self
            .request_client(
                if fence_sequences.is_some() {
                    "backlog_save_batch"
                } else {
                    "save_batch"
                },
                requests.first().map(|r| r.request_id.as_str()),
                requests.len(),
            )
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let mut batch_data_exception = false;
        {
            let transaction = client.transaction().await?;
            if fence_sequences.is_some() {
                transaction
                    .batch_execute(&format!(
                        "SET LOCAL statement_timeout = {QUEUED_FLUSH_STATEMENT_TIMEOUT_MS}"
                    ))
                    .await?;
            }
            let locked_leases = if let Some(tenant_id) = lease_tenant {
                let per_item_slices: Vec<Vec<LeaseFenceToken>> = item_fences
                    .as_ref()
                    .map(|items| {
                        items
                            .iter()
                            .enumerate()
                            .filter_map(|(idx, item)| {
                                if prepared[idx].is_some() {
                                    item.clone()
                                } else {
                                    None
                                }
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let resource_keys = lease_authority::collect_sorted_fence_resource_keys(
                    &batch_fences,
                    &per_item_slices,
                );
                if !resource_keys.is_empty() {
                    let snapshot = lease_authority::lock_lease_resources_for_write_in_tx(
                        &transaction,
                        tenant_id,
                        &resource_keys,
                        self.is_lease_authority_writable(),
                    )
                    .await?;
                    if !batch_fences.is_empty() {
                        snapshot.verify_tokens(&batch_fences)?;
                    }
                    Some(snapshot)
                } else {
                    None
                }
            } else {
                None
            };
            for (index, values) in prepared.iter().enumerate() {
                let Some((schema_version, expected, updated_at, fence)) = *values else {
                    continue;
                };
                if let (Some(snapshot), Some(items)) = (&locked_leases, &item_fences)
                    && let Some(tokens) = &items[index]
                    && !tokens.is_empty()
                    && let Err(error) = snapshot.verify_tokens(tokens)
                {
                    results[index] = Some(Err(error));
                    continue;
                }
                match save_snapshot_in_transaction(
                    &transaction,
                    &requests[index],
                    schema_version,
                    expected,
                    updated_at,
                    fence,
                )
                .await
                {
                    Ok(outcome) => results[index] = Some(Ok(outcome)),
                    Err(error @ StorageError::Core(_)) => results[index] = Some(Err(error)),
                    Err(error) if fence_sequences.is_some() && error.is_data_exception() => {
                        // Whole-batch SQLSTATE 22xxx only triggers per-item attribution; never mark
                        // unrelated valid siblings dead-lettered.
                        batch_data_exception = true;
                        break;
                    }
                    Err(error) => return Err(error),
                }
            }
            if !batch_data_exception {
                transaction.commit().await?;
            }
        }
        if batch_data_exception {
            struct PostgresSingleRunner<'a, 'g> {
                client: &'a mut postgres_diagnostics::PostgresGuard<'g>,
                requests: &'a [SnapshotWrite],
            }
            impl FencedSingleRunner<(i64, Option<i64>, i64, Option<i64>)> for PostgresSingleRunner<'_, '_> {
                async fn run_single(
                    &mut self,
                    index: usize,
                    (schema_version, expected, updated_at, fence): (
                        i64,
                        Option<i64>,
                        i64,
                        Option<i64>,
                    ),
                ) -> Result<SnapshotWriteOutcome, StorageError> {
                    self.client.ensure_connected().await?;
                    let transaction = self.client.transaction().await?;
                    transaction
                        .batch_execute(&format!(
                            "SET LOCAL statement_timeout = {QUEUED_FLUSH_STATEMENT_TIMEOUT_MS}"
                        ))
                        .await?;
                    let outcome = save_snapshot_in_transaction(
                        &transaction,
                        &self.requests[index],
                        schema_version,
                        expected,
                        updated_at,
                        fence,
                    )
                    .await?;
                    transaction.commit().await?;
                    Ok(outcome)
                }
            }
            let mut runner = PostgresSingleRunner {
                client: &mut client,
                requests,
            };
            attribute_fenced_batch_after_data_exception(&prepared, &mut results, &mut runner).await;
        }
        Ok(results
            .into_iter()
            .map(|result| {
                result.unwrap_or_else(|| {
                    Err(StorageError::PersistenceProtocol(
                        "batch save result is missing".to_string(),
                    ))
                })
            })
            .collect())
    }
}

/// 排队写落库语句的超时，远小于默认30秒积压租约。 / Statement timeout for queued flushes, well under the default 30 s lease.
pub const QUEUED_FLUSH_STATEMENT_TIMEOUT_MS: u64 = 10_000;

struct SaveBatchLeaseContext<'a> {
    tenant_id: &'a str,
    batch_fences: Vec<LeaseFenceToken>,
    item_fences: Vec<Result<Vec<LeaseFenceToken>, StorageError>>,
}

trait FencedSingleRunner<T> {
    async fn run_single(
        &mut self,
        index: usize,
        values: T,
    ) -> Result<SnapshotWriteOutcome, StorageError>;
}

async fn attribute_fenced_batch_after_data_exception<T, R>(
    prepared: &[Option<T>],
    results: &mut [Option<Result<SnapshotWriteOutcome, StorageError>>],
    runner: &mut R,
) where
    T: Copy,
    R: FencedSingleRunner<T>,
{
    for (index, values) in prepared.iter().copied().enumerate() {
        let Some(values) = values else {
            continue;
        };
        results[index] = Some(runner.run_single(index, values).await);
    }
}

async fn save_snapshot_in_transaction(
    transaction: &Transaction<'_>,
    request: &SnapshotWrite,
    schema_version: i64,
    expected: Option<i64>,
    updated_at: i64,
    fence: Option<i64>,
) -> Result<SnapshotWriteOutcome, StorageError> {
    // Cleanup can win between ON CONFLICT DO NOTHING and the receipt read.
    // Lock a visible receipt until commit, or reclaim the now absent key and retry.
    let receipt = loop {
        let claimed = transaction
        .query_opt(
            "INSERT INTO dbproxy_idempotency (request_id, namespace, record_key, schema_name, schema_version, payload, expected_revision, revision, updated_at_unix_ms) VALUES ($1, $2, $3, $4, $5, $6, $7, 0, $8) ON CONFLICT (request_id) DO NOTHING RETURNING request_id",
            &[
                &request.request_id,
                &request.record.namespace,
                &request.record.key,
                &request.schema,
                &schema_version,
                &request.payload,
                &expected,
                &updated_at,
            ],
        )
        .await?;

        if claimed.is_some() {
            break None;
        }
        let receipt = transaction
            .query_opt(
                "SELECT namespace, record_key, schema_name, schema_version, payload, expected_revision, revision, updated_at_unix_ms FROM dbproxy_idempotency WHERE request_id = $1 FOR KEY SHARE",
                &[&request.request_id],
            )
            .await?;
        if receipt.is_some() {
            break receipt;
        }
    };
    if let Some(receipt) = receipt {
        if !idempotency_matches(&receipt, request, schema_version, expected, updated_at) {
            return Err(StoreError::IdempotencyConflict {
                request_id: request.request_id.clone(),
            }
            .into());
        }
        let revision = revision_from_i64(&request.record, receipt.get(6))?;
        cache_repair::enqueue_in_transaction(transaction, &request.record, revision).await?;
        return Ok(SnapshotWriteOutcome::Duplicate { revision });
    }

    if let Some(fence) = fence {
        return save_fenced_snapshot(transaction, request, schema_version, updated_at, fence).await;
    }

    // Update first so a non-zero expected revision can reach an existing row without also
    // permitting creation of a missing row. A source-level `SELECT ... WHERE expected = 0`
    // cannot be used here: when the predicate is false PostgreSQL never reaches ON CONFLICT,
    // so valid updates with expected revision 1+ would incorrectly report a conflict.
    let mut snapshot = transaction
        .query_opt(
            r#"
WITH updated AS (
    UPDATE dbproxy_snapshots
    SET schema_name = $3,
        schema_version = $4,
        revision = dbproxy_snapshots.revision + 1,
        payload = $5,
        updated_at_unix_ms = $6
    WHERE namespace = $1
      AND record_key = $2
      AND ($7::BIGINT IS NULL OR revision = $7)
    RETURNING revision
), inserted AS (
    INSERT INTO dbproxy_snapshots (
        namespace, record_key, schema_name, schema_version,
        revision, payload, updated_at_unix_ms
    )
    SELECT $1, $2, $3, $4, 1, $5, $6
    WHERE NOT EXISTS (SELECT 1 FROM updated)
      AND ($7::BIGINT IS NULL OR $7 = 0)
    ON CONFLICT (namespace, record_key) DO NOTHING
    RETURNING revision
)
SELECT revision FROM updated
UNION ALL
SELECT revision FROM inserted
"#,
            &[
                &request.record.namespace,
                &request.record.key,
                &request.schema,
                &schema_version,
                &request.payload,
                &updated_at,
                &expected,
            ],
        )
        .await?;

    // A blind create can lose a race after the UPDATE snapshot but before INSERT. Blind writes
    // allow either create or update, so finish that rare path with an unconditional UPSERT.
    if snapshot.is_none() && expected.is_none() {
        snapshot = transaction
            .query_opt(
                "INSERT INTO dbproxy_snapshots (namespace, record_key, schema_name, schema_version, revision, payload, updated_at_unix_ms) VALUES ($1, $2, $3, $4, 1, $5, $6) ON CONFLICT (namespace, record_key) DO UPDATE SET schema_name = EXCLUDED.schema_name, schema_version = EXCLUDED.schema_version, revision = dbproxy_snapshots.revision + 1, payload = EXCLUDED.payload, updated_at_unix_ms = EXCLUDED.updated_at_unix_ms RETURNING revision",
                &[
                    &request.record.namespace,
                    &request.record.key,
                    &request.schema,
                    &schema_version,
                    &request.payload,
                    &updated_at,
                ],
            )
            .await?;
    }

    let Some(snapshot) = snapshot else {
        let actual = transaction
            .query_opt(
                "SELECT revision FROM dbproxy_snapshots WHERE namespace = $1 AND record_key = $2",
                &[&request.record.namespace, &request.record.key],
            )
            .await?
            .map(|row| revision_from_i64(&request.record, row.get(0)))
            .transpose()?
            .unwrap_or(Revision::ZERO);
        // A single-record save would roll back its newly claimed idempotency row with the whole
        // transaction. A shared batch must remove only this failed claim before continuing.
        transaction
            .execute(
                "DELETE FROM dbproxy_idempotency WHERE request_id = $1 AND revision = 0",
                &[&request.request_id],
            )
            .await?;
        return Err(StoreError::RevisionConflict {
            record: request.record.clone(),
            expected: request.expected_revision,
            actual,
        }
        .into());
    };

    let revision = revision_from_i64(&request.record, snapshot.get(0))?;
    transaction
        .execute(
            "UPDATE dbproxy_idempotency SET revision = $2 WHERE request_id = $1",
            &[
                &request.request_id,
                &i64::try_from(revision.0).map_err(|_| StorageError::RevisionTooLarge {
                    record: request.record.clone(),
                })?,
            ],
        )
        .await?;
    cache_repair::enqueue_in_transaction(transaction, &request.record, revision).await?;
    Ok(SnapshotWriteOutcome::Applied { revision })
}

/// 防护写入：序号更大才覆盖（旧行或非排队行序号为空时照常写入）；否则不写，返回当前版本。
/// Fenced write: overwrite only with a larger sequence (rows without one accept it); otherwise leave the row and
/// return its current revision.
async fn save_fenced_snapshot(
    transaction: &Transaction<'_>,
    request: &SnapshotWrite,
    schema_version: i64,
    updated_at: i64,
    fence: i64,
) -> Result<SnapshotWriteOutcome, StorageError> {
    let written = transaction
        .query_opt(
            r#"
INSERT INTO dbproxy_snapshots (
    namespace, record_key, schema_name, schema_version,
    revision, payload, updated_at_unix_ms, queued_sequence
)
VALUES ($1, $2, $3, $4, 1, $5, $6, $7)
ON CONFLICT (namespace, record_key) DO UPDATE
SET schema_name = EXCLUDED.schema_name,
    schema_version = EXCLUDED.schema_version,
    revision = dbproxy_snapshots.revision + 1,
    payload = EXCLUDED.payload,
    updated_at_unix_ms = EXCLUDED.updated_at_unix_ms,
    queued_sequence = EXCLUDED.queued_sequence
WHERE dbproxy_snapshots.queued_sequence IS NULL
   OR dbproxy_snapshots.queued_sequence < EXCLUDED.queued_sequence
RETURNING revision
"#,
            &[
                &request.record.namespace,
                &request.record.key,
                &request.schema,
                &schema_version,
                &request.payload,
                &updated_at,
                &fence,
            ],
        )
        .await?;
    let (revision, outcome) = match written {
        Some(row) => {
            let revision = revision_from_i64(&request.record, row.get(0))?;
            (revision, SnapshotWriteOutcome::Applied { revision })
        }
        None => {
            // 已有更新的排队写落库：本条是迟到的旧值。 / A newer queued write already landed: this one is late.
            let row = transaction
                .query_one(
                    "SELECT revision FROM dbproxy_snapshots WHERE namespace = $1 AND record_key = $2",
                    &[&request.record.namespace, &request.record.key],
                )
                .await?;
            let revision = revision_from_i64(&request.record, row.get(0))?;
            tracing::debug!(
                namespace = %request.record.namespace,
                "stale queued snapshot fenced out by a newer sequence"
            );
            (revision, SnapshotWriteOutcome::Duplicate { revision })
        }
    };
    transaction
        .execute(
            "UPDATE dbproxy_idempotency SET revision = $2 WHERE request_id = $1",
            &[
                &request.request_id,
                &i64::try_from(revision.0).map_err(|_| StorageError::RevisionTooLarge {
                    record: request.record.clone(),
                })?,
            ],
        )
        .await?;
    cache_repair::enqueue_in_transaction(transaction, &request.record, revision).await?;
    Ok(outcome)
}

#[async_trait]
impl AsyncSnapshotStore for PostgresSnapshotStore {
    type Error = StorageError;

    async fn load(&self, record: &RecordKey) -> Result<Option<SnapshotEnvelope>, Self::Error> {
        record.validate()?;
        let mut client = self.read_client(self.read_operation, None, 1).await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresReadOperation);
        client.ensure_connected().await?;
        let row = client
            .query_opt(
                "SELECT namespace, record_key, schema_name, schema_version, revision, payload, updated_at_unix_ms FROM dbproxy_snapshots WHERE namespace = $1 AND record_key = $2",
                &[&record.namespace, &record.key],
            )
            .await?;
        row.as_ref().map(snapshot_from_row).transpose()
    }

    async fn save(&mut self, request: SnapshotWrite) -> Result<SnapshotWriteOutcome, Self::Error> {
        self.save_batch(std::slice::from_ref(&request))
            .await?
            .pop()
            .ok_or_else(|| {
                StorageError::PersistenceProtocol("single save result is missing".to_string())
            })?
    }
}

#[async_trait]
impl AsyncTransactionalStore for PostgresSnapshotStore {
    type Error = StorageError;

    async fn load_receipt(
        &self,
        operation_id: &str,
        record: &RecordKey,
    ) -> Result<Option<TransactionReceipt>, Self::Error> {
        validate_receipt_lookup(operation_id, record)?;
        let mut client = self
            .read_client("load_receipt", Some(operation_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresReadOperation);
        client.ensure_connected().await?;
        let receipt = client
            .query_opt(
                "SELECT namespace, record_key, new_revision, result FROM dbproxy_transactions WHERE operation_id = $1",
                &[&operation_id],
            )
            .await?;
        let Some(receipt) = receipt else {
            return Ok(None);
        };
        if receipt.get::<_, String>(0) != record.namespace
            || receipt.get::<_, String>(1) != record.key
        {
            return Err(StoreError::OperationIdConflict {
                operation_id: operation_id.to_string(),
            }
            .into());
        }
        Ok(Some(TransactionReceipt {
            operation_id: operation_id.to_string(),
            record: record.clone(),
            new_revision: revision_from_i64(record, receipt.get(2))?,
            result: receipt.get(3),
        }))
    }

    async fn apply(
        &mut self,
        request: TransactionalWrite,
    ) -> Result<TransactionalWriteOutcome, Self::Error> {
        self.apply_transaction_with_lease_fences("", request, &[])
            .await
    }
}

impl PostgresSnapshotStore {
    /// 携带可选租约凭证执行单记录事务写入；凭证在同事务最先按固定锁序校验，失效即整事务回滚。
    /// Executes a single-record transactional write with same-transaction `LeaseFenceToken` enforcement.
    pub async fn apply_transaction_with_lease_fences(
        &mut self,
        tenant_id: &str,
        request: TransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<TransactionalWriteOutcome, StorageError> {
        validate_transaction_request(&request)?;
        let normalized_fences = if lease_fences.is_empty() {
            Vec::new()
        } else {
            lease_authority::validate_tenant_id(tenant_id)?;
            normalize_lease_fences(lease_fences)?
        };
        let schema_version = schema_version_to_i64(request.schema_version);
        let expected_revision =
            required_revision_to_i64(&request.record, request.expected_revision)?;
        let updated_at_unix_ms = timestamp_to_i64(&request.record, request.updated_at_unix_ms)?;

        let mut client = self
            .request_client("apply_transaction", Some(&request.operation_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        if !normalized_fences.is_empty() {
            lease_authority::verify_lease_fences_in_tx(
                &transaction,
                tenant_id,
                &normalized_fences,
                self.is_lease_authority_writable(),
            )
            .await?;
        }
        claim_operation(&transaction, &request.operation_id, "single").await?;

        // 操作收据和快照必须在同一个数据库事务内提交；失败的 CAS 会回滚收据，允许业务修正版本后重试。
        // The operation receipt and snapshot commit together; a failed CAS rolls the receipt back.
        let claimed = transaction
            .query_opt(
                "INSERT INTO dbproxy_transactions (operation_id, namespace, record_key, schema_name, schema_version, expected_revision, payload, result, new_revision, updated_at_unix_ms) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0, $9) ON CONFLICT (operation_id) DO NOTHING RETURNING operation_id",
                &[
                    &request.operation_id,
                    &request.record.namespace,
                    &request.record.key,
                    &request.schema,
                    &schema_version,
                    &expected_revision,
                    &request.payload,
                    &request.result,
                    &updated_at_unix_ms,
                ],
            )
            .await?;

        if claimed.is_none() {
            let receipt = transaction
                .query_one(
                    "SELECT namespace, record_key, schema_name, schema_version, expected_revision, payload, result, new_revision, updated_at_unix_ms FROM dbproxy_transactions WHERE operation_id = $1",
                    &[&request.operation_id],
                )
                .await?;
            if !transaction_matches(
                &receipt,
                &request,
                schema_version,
                expected_revision,
                updated_at_unix_ms,
            ) {
                return Err(StoreError::OperationIdConflict {
                    operation_id: request.operation_id,
                }
                .into());
            }
            let new_revision = revision_from_i64(&request.record, receipt.get(7))?;
            let result: Vec<u8> = receipt.get(6);
            cache_repair::enqueue_in_transaction(&transaction, &request.record, new_revision)
                .await?;
            {
                #[cfg(feature = "acceptance-trace")]
                let _commit = acceptance_trace::CommitTimer::start();
                transaction.commit().await?;
            }
            return Ok(TransactionalWriteOutcome::Duplicate {
                new_revision,
                result,
            });
        }

        let current = transaction
            .query_opt(
                "SELECT revision FROM dbproxy_snapshots WHERE namespace = $1 AND record_key = $2 FOR UPDATE",
                &[&request.record.namespace, &request.record.key],
            )
            .await?;
        let actual_revision = match &current {
            Some(row) => revision_from_i64(&request.record, row.get(0))?,
            None => Revision::ZERO,
        };
        if actual_revision != request.expected_revision {
            return Err(StoreError::RevisionConflict {
                record: request.record,
                expected: Some(request.expected_revision),
                actual: actual_revision,
            }
            .into());
        }

        let new_revision = Revision(actual_revision.0.checked_add(1).ok_or_else(|| {
            StoreError::RevisionExhausted {
                record: request.record.clone(),
            }
        })?);
        let new_revision_i64 = required_revision_to_i64(&request.record, new_revision)?;

        // 已存在的记录已经被 FOR UPDATE 锁住；首次创建使用 ON CONFLICT DO NOTHING，避免两个创建请求产生唯一键错误。
        // Existing rows are locked by FOR UPDATE; first creation uses ON CONFLICT DO NOTHING to avoid a PK race.
        let snapshot = if current.is_none() {
            transaction
                .query_opt(
                    "INSERT INTO dbproxy_snapshots (namespace, record_key, schema_name, schema_version, revision, payload, updated_at_unix_ms) VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (namespace, record_key) DO NOTHING RETURNING revision",
                    &[
                        &request.record.namespace,
                        &request.record.key,
                        &request.schema,
                        &schema_version,
                        &new_revision_i64,
                        &request.payload,
                        &updated_at_unix_ms,
                    ],
                )
                .await?
        } else {
            transaction
                .query_opt(
                    "UPDATE dbproxy_snapshots SET schema_name = $3, schema_version = $4, revision = $5, payload = $6, updated_at_unix_ms = $7 WHERE namespace = $1 AND record_key = $2 RETURNING revision",
                    &[
                        &request.record.namespace,
                        &request.record.key,
                        &request.schema,
                        &schema_version,
                        &new_revision_i64,
                        &request.payload,
                        &updated_at_unix_ms,
                    ],
                )
                .await?
        };

        let Some(snapshot) = snapshot else {
            let actual = transaction
                .query_opt(
                    "SELECT revision FROM dbproxy_snapshots WHERE namespace = $1 AND record_key = $2",
                    &[&request.record.namespace, &request.record.key],
                )
                .await?
                .map(|row| revision_from_i64(&request.record, row.get(0)))
                .transpose()?
                .unwrap_or(Revision::ZERO);
            return Err(StoreError::RevisionConflict {
                record: request.record,
                expected: Some(request.expected_revision),
                actual,
            }
            .into());
        };

        let committed_revision = revision_from_i64(&request.record, snapshot.get(0))?;
        transaction
            .execute(
                "UPDATE dbproxy_transactions SET new_revision = $2 WHERE operation_id = $1",
                &[&request.operation_id, &new_revision_i64],
            )
            .await?;
        cache_repair::enqueue_in_transaction(&transaction, &request.record, committed_revision)
            .await?;
        {
            #[cfg(feature = "acceptance-trace")]
            let _commit = acceptance_trace::CommitTimer::start();
            transaction.commit().await?;
        }
        Ok(TransactionalWriteOutcome::Applied {
            new_revision: committed_revision,
            result: request.result,
        })
    }
}

#[async_trait]
impl AsyncMultiRecordTransactionStore for PostgresSnapshotStore {
    type Error = StorageError;

    async fn load_multi_receipt(
        &self,
        operation_id: &str,
        records: &[RecordKey],
    ) -> Result<Option<MultiRecordTransactionReceipt>, Self::Error> {
        tiangz_dbproxy_core::validate_persisted_text(
            operation_id,
            StoreError::EmptyOperationId,
            "operation_id contains NUL",
        )?;
        tiangz_dbproxy_core::reject_reserved_producer_operation_id(operation_id)?;
        if records.is_empty() {
            return Err(StoreError::EmptyTransactionRecords.into());
        }
        let expected_records = sorted_unique_records(records)?;
        let mut client = self
            .read_client("load_multi_receipt", Some(operation_id), records.len())
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresReadOperation);
        client.ensure_connected().await?;
        // 单条语句内完成头表、退休标记与明细行读取，保证同一 MVCC 快照，避免退休竞态误报 OperationIdConflict。
        // Read header, retirement marker, and record rows in one statement/MVCC snapshot so concurrent
        // retirement never splits the query into a false OperationIdConflict.
        let rows = client
            .query(
                r#"
WITH header AS (
    SELECT result, record_count
    FROM dbproxy_multi_transactions
    WHERE operation_id = $1
),
claim AS (
    SELECT EXISTS (
        SELECT 1
        FROM dbproxy_operation_claims
        WHERE operation_id = $1
          AND operation_kind = 'multi'
          AND retired_at IS NOT NULL
    ) AS retired
),
records AS (
    SELECT namespace, record_key, new_revision
    FROM dbproxy_multi_transaction_records
    WHERE operation_id = $1
)
SELECT
    (SELECT retired FROM claim) AS retired,
    CASE
        WHEN ROW_NUMBER() OVER (ORDER BY r.namespace COLLATE "C", r.record_key COLLATE "C") = 1
        THEN h.result
        ELSE NULL
    END AS result,
    h.record_count,
    r.namespace,
    r.record_key,
    r.new_revision
FROM (SELECT 1) AS anchor
LEFT JOIN header h ON TRUE
LEFT JOIN records r ON h.record_count IS NOT NULL
ORDER BY r.namespace COLLATE "C", r.record_key COLLATE "C"
"#,
                &[&operation_id],
            )
            .await?;
        let Some(first) = rows.first() else {
            return Ok(None);
        };
        let retired: bool = first.get(0);
        let expected_count: Option<i64> = first.get(2);
        let Some(expected_count) = expected_count else {
            // A retired receipt is "expired", never "not executed": the caller must not run the
            // operation again because its receipt is gone.
            if retired {
                return Err(StoreError::OperationExpired {
                    operation_id: operation_id.to_string(),
                }
                .into());
            }
            return Ok(None);
        };
        let result_bytes: Vec<u8> = first.get::<_, Option<Vec<u8>>>(1).unwrap_or_default();
        let record_rows = rows
            .iter()
            .filter_map(|row| {
                let namespace: Option<String> = row.get(3);
                let key: Option<String> = row.get(4);
                let new_revision: Option<i64> = row.get(5);
                Some((namespace?, key?, new_revision?))
            })
            .collect::<Vec<_>>();
        if expected_count < 0
            || record_rows.len() != expected_records.len()
            || record_rows.len() as i64 != expected_count
        {
            return Err(StoreError::OperationIdConflict {
                operation_id: operation_id.to_string(),
            }
            .into());
        }
        let mut receipts = Vec::with_capacity(record_rows.len());
        for ((namespace, key, new_revision), expected) in
            record_rows.into_iter().zip(expected_records.iter())
        {
            if namespace != expected.namespace || key != expected.key {
                return Err(StoreError::OperationIdConflict {
                    operation_id: operation_id.to_string(),
                }
                .into());
            }
            receipts.push(TransactionRecordReceipt {
                record: expected.clone(),
                new_revision: revision_from_i64(expected, new_revision)?,
            });
        }
        Ok(Some(MultiRecordTransactionReceipt {
            operation_id: operation_id.to_string(),
            records: receipts,
            result: result_bytes,
        }))
    }

    async fn apply_multi(
        &mut self,
        request: MultiRecordTransactionalWrite,
    ) -> Result<MultiRecordTransactionalWriteOutcome, Self::Error> {
        self.commit_records(request, CommitEffects::default()).await
    }
}

impl PostgresSnapshotStore {
    /// 原子保存记录与通用效果；兼容普通多记录事务和原始回执查询。
    /// Atomically commit records and opaque effects, preserving existing receipts.
    pub async fn commit_records(
        &mut self,
        request: MultiRecordTransactionalWrite,
        effects: CommitEffects,
    ) -> Result<MultiRecordTransactionalWriteOutcome, StorageError> {
        self.commit_records_with_lease_fences("", request, effects, &[])
            .await
    }

    /// 携带可选租约凭证原子提交多记录事务与通用效果；凭证在事务最先按固定锁序校验，任一资源失效即整笔回滚。
    /// Atomically commits multi-record writes and effects with same-transaction `LeaseFenceToken` enforcement.
    pub async fn commit_records_with_lease_fences(
        &mut self,
        tenant_id: &str,
        request: MultiRecordTransactionalWrite,
        effects: CommitEffects,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<MultiRecordTransactionalWriteOutcome, StorageError> {
        let effects = effects.normalize()?;
        effects.validate_persisted()?;
        validate_multi_transaction_request(&request)?;
        let normalized_fences = if lease_fences.is_empty() {
            Vec::new()
        } else {
            lease_authority::validate_tenant_id(tenant_id)?;
            normalize_lease_fences(lease_fences)?
        };
        let mut request = request;
        request.writes.sort_by(|left, right| {
            left.record
                .namespace
                .cmp(&right.record.namespace)
                .then_with(|| left.record.key.cmp(&right.record.key))
        });

        let mut client = self
            .request_client(
                "commit_records",
                Some(&request.operation_id),
                request.writes.len(),
            )
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        if !normalized_fences.is_empty() {
            lease_authority::verify_lease_fences_in_tx(
                &transaction,
                tenant_id,
                &normalized_fences,
                self.is_lease_authority_writable(),
            )
            .await?;
        }
        let operation_id = request.operation_id.clone();
        claim_operation(&transaction, &operation_id, "multi").await?;
        let claimed = transaction
            .query_opt(
                "INSERT INTO dbproxy_multi_transactions (operation_id, result, record_count, updated_at_unix_ms) VALUES ($1, $2, $3, $4) ON CONFLICT (operation_id) DO NOTHING RETURNING operation_id",
                &[
                    &operation_id,
                    &request.result,
                    &(request.writes.len() as i64),
                    &timestamp_to_i64(&request.writes[0].record, request.writes[0].updated_at_unix_ms)?,
                ],
            )
            .await?;

        if claimed.is_none() {
            commit::verify_retry(&transaction, &operation_id, &effects).await?;
            let header = transaction
                .query_one(
                    "SELECT result, record_count FROM dbproxy_multi_transactions WHERE operation_id = $1",
                    &[&operation_id],
                )
                .await?;
            // 与按 Rust 字节序排序的 request.writes 逐位比对，必须按 "C"（字节）排序。
            // Compared by position with request.writes in Rust byte order: sort with "C" (bytes).
            let rows = transaction
                .query(
                    "SELECT namespace, record_key, schema_name, schema_version, expected_revision, payload, updated_at_unix_ms, new_revision FROM dbproxy_multi_transaction_records WHERE operation_id = $1 ORDER BY namespace COLLATE \"C\", record_key COLLATE \"C\"",
                    &[&operation_id],
                )
                .await?;
            let same_header = header.get::<_, i64>(1) == request.writes.len() as i64
                && header.get::<_, Vec<u8>>(0) == request.result;
            let same_records = rows.len() == request.writes.len()
                && rows
                    .iter()
                    .zip(request.writes.iter())
                    .all(|(row, write)| multi_transaction_row_matches(row, write));
            if !same_header || !same_records {
                return Err(StoreError::OperationIdConflict { operation_id }.into());
            }
            let records = rows
                .iter()
                .zip(request.writes.iter())
                .map(|(row, write)| {
                    Ok(TransactionRecordReceipt {
                        record: write.record.clone(),
                        new_revision: revision_from_i64(&write.record, row.get(7))?,
                    })
                })
                .collect::<Result<Vec<_>, StorageError>>()?;
            for record in &records {
                cache_repair::enqueue_in_transaction(
                    &transaction,
                    &record.record,
                    record.new_revision,
                )
                .await?;
            }
            transaction.commit().await?;
            return Ok(MultiRecordTransactionalWriteOutcome::Duplicate {
                records,
                result: header.get(0),
            });
        }

        commit::lock_partitions(&transaction, &effects).await?;
        let mut revisions = Vec::with_capacity(request.writes.len());
        for write in &request.writes {
            // 用同一个数据库事务锁住每个逻辑记录，且始终按排序后的顺序加锁，避免跨玩家交易死锁。
            // Lock records in deterministic order inside one database transaction to avoid trade deadlocks.
            let lock_key = advisory_lock_key(
                "record",
                &[write.record.namespace.as_str(), write.record.key.as_str()],
            );
            transaction
                .query_one(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                    &[&lock_key],
                )
                .await?;
            let current = transaction
                .query_opt(
                    "SELECT revision FROM dbproxy_snapshots WHERE namespace = $1 AND record_key = $2 FOR UPDATE",
                    &[&write.record.namespace, &write.record.key],
                )
                .await?;
            let actual = current
                .map(|row| revision_from_i64(&write.record, row.get(0)))
                .transpose()?
                .unwrap_or(Revision::ZERO);
            if actual != write.expected_revision {
                return Err(StoreError::RevisionConflict {
                    record: write.record.clone(),
                    expected: Some(write.expected_revision),
                    actual,
                }
                .into());
            }
            let next =
                Revision(
                    actual
                        .0
                        .checked_add(1)
                        .ok_or_else(|| StoreError::RevisionExhausted {
                            record: write.record.clone(),
                        })?,
                );
            revisions.push(next);
        }

        for (write, revision) in request.writes.iter().zip(revisions.iter()) {
            let persisted = persist_transactional_snapshot(&transaction, write, *revision).await?;
            transaction
                .execute(
                    "INSERT INTO dbproxy_multi_transaction_records (operation_id, namespace, record_key, schema_name, schema_version, expected_revision, payload, updated_at_unix_ms, new_revision) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                    &[
                        &operation_id,
                        &write.record.namespace,
                        &write.record.key,
                        &write.schema,
                        &persisted.schema_version,
                        &persisted.expected_revision,
                        &write.payload,
                        &persisted.updated_at_unix_ms,
                        &persisted.new_revision,
                    ],
                )
                .await?;
            cache_repair::enqueue_in_transaction(&transaction, &write.record, *revision).await?;
        }
        commit::persist(&transaction, &operation_id, &effects).await?;
        transaction.commit().await?;
        let records = request
            .writes
            .iter()
            .zip(revisions)
            .map(|(write, new_revision)| TransactionRecordReceipt {
                record: write.record.clone(),
                new_revision,
            })
            .collect();
        Ok(MultiRecordTransactionalWriteOutcome::Applied {
            records,
            result: request.result,
        })
    }
}

fn sorted_unique_records(records: &[RecordKey]) -> Result<Vec<RecordKey>, StorageError> {
    if records.is_empty() {
        return Err(StoreError::EmptyTransactionRecords.into());
    }
    let mut sorted = records.to_vec();
    sorted.sort_by(|left, right| {
        left.namespace
            .cmp(&right.namespace)
            .then_with(|| left.key.cmp(&right.key))
    });
    for record in &sorted {
        record.validate()?;
    }
    for pair in sorted.windows(2) {
        if pair[0] == pair[1] {
            return Err(StoreError::DuplicateTransactionRecord {
                record: pair[0].clone(),
            }
            .into());
        }
    }
    Ok(sorted)
}

fn multi_transaction_row_matches(row: &Row, write: &TransactionalRecordWrite) -> bool {
    let Ok(expected_revision) = i64::try_from(write.expected_revision.0) else {
        return false;
    };
    let Ok(updated_at_unix_ms) = i64::try_from(write.updated_at_unix_ms) else {
        return false;
    };
    row.get::<_, String>(0) == write.record.namespace
        && row.get::<_, String>(1) == write.record.key
        && row.get::<_, String>(2) == write.schema
        && row.get::<_, i64>(3) == i64::from(write.schema_version)
        && row.get::<_, i64>(4) == expected_revision
        && row.get::<_, Vec<u8>>(5) == write.payload
        && row.get::<_, i64>(6) == updated_at_unix_ms
}

#[derive(Clone, Copy, Debug)]
enum CacheFallbackCircuitState {
    Closed {
        consecutive_failures: u32,
        generation: u64,
    },
    Open {
        opened_at: std::time::Instant,
        generation: u64,
    },
    HalfOpen {
        generation: u64,
    },
}

#[derive(Clone, Copy, Debug)]
enum CacheFallbackCircuitPermit {
    Closed { generation: u64 },
    HalfOpen { generation: u64 },
}

/// RAII 熔断许可守卫：若持许可的 Future 被取消或 panic，Drop 自动按失败结算，防止 HalfOpen 永久锁死。
/// RAII guard for a circuit-breaker permit: dropping without explicit settlement records failure so a
/// cancelled or panicked HalfOpen probe never bricks the breaker.
struct CacheFallbackCircuitGuard {
    circuit: Arc<CacheFallbackCircuit>,
    permit: Option<CacheFallbackCircuitPermit>,
}

impl CacheFallbackCircuitGuard {
    fn succeeded(mut self) {
        if let Some(permit) = self.permit.take() {
            self.circuit.succeeded(permit);
        }
    }

    fn failed(mut self) {
        if let Some(permit) = self.permit.take() {
            self.circuit.failed(permit);
        }
    }
}

impl Drop for CacheFallbackCircuitGuard {
    fn drop(&mut self) {
        if let Some(permit @ CacheFallbackCircuitPermit::HalfOpen { .. }) = self.permit.take() {
            self.circuit.failed(permit);
        }
    }
}

struct RefreshingGuard {
    refreshing: Arc<StdMutex<HashSet<RecordKey>>>,
    record: RecordKey,
}

impl Drop for RefreshingGuard {
    fn drop(&mut self) {
        let mut refreshing = self
            .refreshing
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        refreshing.remove(&self.record);
    }
}

/// Small in-process circuit breaker around PostgreSQL cache-fallback reads.
///
/// Each TieredSnapshotStore owns one breaker for its connection shard. The semaphore still caps
/// concurrent reads globally within that shard; this state machine prevents repeated failures from
/// immediately consuming even that bounded capacity.
struct CacheFallbackCircuit {
    state: StdMutex<CacheFallbackCircuitState>,
    failure_threshold: u32,
    cooldown: Duration,
    cooldown_ms: u64,
}

impl CacheFallbackCircuit {
    fn new(config: CacheFallbackCircuitConfig) -> Result<Self, StorageError> {
        let config = config.validate()?;
        Ok(Self {
            state: StdMutex::new(CacheFallbackCircuitState::Closed {
                consecutive_failures: 0,
                generation: 0,
            }),
            failure_threshold: config.failure_threshold,
            cooldown: config.cooldown,
            cooldown_ms: config.cooldown_ms(),
        })
    }

    fn allow(&self) -> Result<CacheFallbackCircuitPermit, StorageError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match *state {
            CacheFallbackCircuitState::Closed { generation, .. } => {
                Ok(CacheFallbackCircuitPermit::Closed { generation })
            }
            CacheFallbackCircuitState::Open {
                opened_at,
                generation,
            } => {
                let elapsed = opened_at.elapsed();
                if elapsed >= self.cooldown {
                    *state = CacheFallbackCircuitState::HalfOpen { generation };
                    Ok(CacheFallbackCircuitPermit::HalfOpen { generation })
                } else {
                    let remaining = self.cooldown.saturating_sub(elapsed);
                    let retry_after_ms = u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX);
                    Err(StorageError::CacheFallbackCircuitOpen { retry_after_ms })
                }
            }
            CacheFallbackCircuitState::HalfOpen { .. } => {
                Err(StorageError::CacheFallbackCircuitOpen {
                    retry_after_ms: self.cooldown_ms,
                })
            }
        }
    }

    fn succeeded(&self, permit: CacheFallbackCircuitPermit) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match (permit, *state) {
            (
                CacheFallbackCircuitPermit::Closed {
                    generation: permit_generation,
                },
                CacheFallbackCircuitState::Closed { generation, .. },
            ) if permit_generation == generation => {
                *state = CacheFallbackCircuitState::Closed {
                    consecutive_failures: 0,
                    generation,
                };
            }
            (
                CacheFallbackCircuitPermit::HalfOpen {
                    generation: permit_generation,
                },
                CacheFallbackCircuitState::HalfOpen { generation },
            ) if permit_generation == generation => {
                *state = CacheFallbackCircuitState::Closed {
                    consecutive_failures: 0,
                    generation: generation.saturating_add(1),
                };
            }
            _ => {}
        }
    }

    fn failed(&self, permit: CacheFallbackCircuitPermit) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match (permit, *state) {
            (
                CacheFallbackCircuitPermit::HalfOpen {
                    generation: permit_generation,
                },
                CacheFallbackCircuitState::HalfOpen { generation },
            ) if permit_generation == generation => {
                *state = CacheFallbackCircuitState::Open {
                    opened_at: std::time::Instant::now(),
                    generation: generation.saturating_add(1),
                };
            }
            (
                CacheFallbackCircuitPermit::Closed {
                    generation: permit_generation,
                },
                CacheFallbackCircuitState::Closed {
                    consecutive_failures,
                    generation,
                },
            ) if permit_generation == generation => {
                let consecutive_failures = consecutive_failures.saturating_add(1);
                if consecutive_failures >= self.failure_threshold {
                    *state = CacheFallbackCircuitState::Open {
                        opened_at: std::time::Instant::now(),
                        generation: generation.saturating_add(1),
                    };
                } else {
                    *state = CacheFallbackCircuitState::Closed {
                        consecutive_failures,
                        generation,
                    };
                }
            }
            _ => {}
        }
    }
}

/// Coordinates cache misses so one hot record has at most one PostgreSQL read in flight.
///
/// The key map stores weak references: completed keys do not retain an ever-growing lock map.
/// A shared semaphore also bounds fallback reads across unrelated keys when Redis is unavailable.
struct CacheReadCoordinator {
    cache_operation_timeout: Duration,
    metrics: Arc<StorageMetrics>,
    key_locks: Mutex<HashMap<RecordKey, Weak<Mutex<()>>>>,
    fallback_slots: Arc<Semaphore>,
    refresh_slots: Arc<Semaphore>,
    fallback_timeout: Duration,
    fallback_timeout_ms: u64,
    fallback_circuit: Arc<CacheFallbackCircuit>,
    fallback_lock: CacheFallbackLockConfig,
}

impl CacheReadCoordinator {
    fn new_with_circuit_and_lock(
        config: CacheFallbackConfig,
        circuit_config: CacheFallbackCircuitConfig,
        lock_config: CacheFallbackLockConfig,
    ) -> Result<Self, StorageError> {
        let config = config.validate()?;
        let lock_config = lock_config.validate()?;
        Ok(Self {
            key_locks: Mutex::new(HashMap::new()),
            cache_operation_timeout: Duration::from_millis(DEFAULT_CACHE_OPERATION_TIMEOUT_MS),
            metrics: Arc::new(StorageMetrics::default()),
            fallback_slots: Arc::new(Semaphore::new(config.max_concurrent)),
            refresh_slots: Arc::new(Semaphore::new(config.max_concurrent)),
            fallback_timeout: config.timeout,
            fallback_timeout_ms: config.timeout_ms(),
            fallback_circuit: Arc::new(CacheFallbackCircuit::new(circuit_config)?),
            fallback_lock: lock_config,
        })
    }

    async fn acquire_fallback(&self) -> Result<OwnedSemaphorePermit, StorageError> {
        let _timer = self.metrics.latency.start(Stage::FallbackCapacity);
        timeout(
            self.fallback_timeout,
            Arc::clone(&self.fallback_slots).acquire_owned(),
        )
        .await
        .map_err(|_| self.timeout_error())?
        .map_err(|_| StorageError::CacheFallbackGateClosed)
    }

    fn try_acquire_refresh(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.refresh_slots).try_acquire_owned().ok()
    }

    fn timeout(&self) -> Duration {
        self.fallback_timeout
    }

    fn timeout_error(&self) -> StorageError {
        StorageError::CacheFallbackTimeout {
            timeout_ms: self.fallback_timeout_ms,
        }
    }

    fn cache_timeout_error(&self, operation: &'static str) -> StorageError {
        StorageError::CacheOperationTimeout {
            operation,
            timeout_ms: duration_millis(self.cache_operation_timeout),
        }
    }

    fn allow_fallback(&self) -> Result<CacheFallbackCircuitGuard, StorageError> {
        let permit = self.fallback_circuit.allow()?;
        Ok(CacheFallbackCircuitGuard {
            circuit: Arc::clone(&self.fallback_circuit),
            permit: Some(permit),
        })
    }

    fn fallback_lock_config(&self) -> CacheFallbackLockConfig {
        self.fallback_lock
    }

    async fn acquire_key(&self, record: &RecordKey) -> OwnedMutexGuard<()> {
        let _timer = self.metrics.latency.start(Stage::FallbackKey);
        let lock = {
            let mut key_locks = self.key_locks.lock().await;
            key_locks.retain(|_, lock| lock.strong_count() > 0);
            if let Some(lock) = key_locks.get(record).and_then(Weak::upgrade) {
                lock
            } else {
                let lock = Arc::new(Mutex::new(()));
                key_locks.insert(record.clone(), Arc::downgrade(&lock));
                lock
            }
        };
        lock.lock_owned().await
    }
}

/// Redis 快照缓存；只缓存 PostgreSQL 已提交的 `SnapshotEnvelope`。
/// Redis snapshot cache; it only caches PostgreSQL-committed envelopes.
#[derive(Clone)]
pub struct RedisSnapshotCache {
    connection: ConnectionManager,
    metrics: Arc<StorageMetrics>,
    policy: SnapshotCacheConfig,
}

#[derive(Clone, Debug)]
enum CacheLookup {
    Miss,
    Negative,
    Fresh(SnapshotEnvelope),
    Stale(SnapshotEnvelope),
}

#[derive(Clone, Debug)]
struct CacheFallbackLock {
    key: String,
    token: String,
}

enum CacheFallbackLockOutcome {
    Acquired(CacheFallbackLock),
    CacheFilled(SnapshotEnvelope),
    NegativeFilled,
    Unavailable,
}

impl RedisSnapshotCache {
    /// 连接 Redis，不会修改现有键。
    /// Connect to Redis without modifying existing keys.
    pub async fn connect(url: &str) -> Result<Self, StorageError> {
        Self::connect_with_metrics(url, Arc::new(StorageMetrics::default())).await
    }

    pub async fn connect_with_metrics(
        url: &str,
        metrics: Arc<StorageMetrics>,
    ) -> Result<Self, StorageError> {
        Self::connect_with_metrics_and_policy(url, metrics, SnapshotCacheConfig::default()).await
    }

    pub async fn connect_with_metrics_and_policy(
        url: &str,
        metrics: Arc<StorageMetrics>,
        policy: SnapshotCacheConfig,
    ) -> Result<Self, StorageError> {
        let policy = policy.validate()?;
        let connection = open_redis_connection_manager(url).await?;
        Ok(Self {
            connection,
            metrics,
            policy,
        })
    }

    /// 生成无碰撞的缓存键；长度前缀允许业务键包含冒号。
    /// Build a collision-free cache key; length prefixes allow colons in business keys.
    pub fn cache_key(record: &RecordKey) -> String {
        format!(
            "dbproxy:snapshot:{}:{}:{}:{}",
            record.namespace.len(),
            record.namespace,
            record.key.len(),
            record.key
        )
    }

    fn revision_key(record: &RecordKey) -> String {
        format!("{}:revision", Self::cache_key(record))
    }

    fn freshness_key(record: &RecordKey) -> String {
        format!("{}:fresh-until", Self::cache_key(record))
    }

    fn negative_key(record: &RecordKey) -> String {
        format!("{}:negative", Self::cache_key(record))
    }

    fn fallback_lock_key(record: &RecordKey) -> String {
        format!("{}:fallback-lock", Self::cache_key(record))
    }

    fn fallback_lock_token() -> String {
        let sequence = CACHE_FALLBACK_LOCK_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or_default();
        format!("dbproxy-{}-{timestamp}-{sequence}", std::process::id())
    }

    fn revision_token(revision: Revision) -> String {
        format!("{:020}", revision.0)
    }

    fn decode_lookup(values: &[Option<Vec<u8>>]) -> Result<CacheLookup, StorageError> {
        if values.len() != 3 {
            return Err(StorageError::CacheProtocol(format!(
                "cache lookup returned {} entries instead of 3",
                values.len()
            )));
        }
        let Some(bytes) = &values[0] else {
            return if values[2].is_some() {
                Ok(CacheLookup::Negative)
            } else {
                Ok(CacheLookup::Miss)
            };
        };
        let payload_bytes = if bytes.len() > CACHE_VALUE_REVISION_HEADER_LEN
            && bytes.starts_with(CACHE_VALUE_REVISION_TAG)
            && bytes[CACHE_VALUE_REVISION_HEADER_LEN - 1] == b':'
            && bytes[CACHE_VALUE_REVISION_TAG.len()..CACHE_VALUE_REVISION_HEADER_LEN - 1]
                .iter()
                .all(u8::is_ascii_digit)
        {
            &bytes[CACHE_VALUE_REVISION_HEADER_LEN..]
        } else {
            bytes.as_slice()
        };
        let snapshot =
            bincode::serde::decode_from_slice(payload_bytes, bincode::config::standard())
                .map(|(snapshot, _)| snapshot)
                .map_err(|error| StorageError::Codec(error.to_string()))?;
        // Freshness is a short-lived Redis marker rather than an application-clock timestamp.
        // Missing markers include both naturally stale entries and entries from older versions.
        let stale = values[1].is_none();
        if stale {
            Ok(CacheLookup::Stale(snapshot))
        } else {
            Ok(CacheLookup::Fresh(snapshot))
        }
    }

    fn observe_lookup(&self, result: &Result<CacheLookup, StorageError>) {
        match result {
            Ok(CacheLookup::Fresh(_)) => self.metrics.cache_hit(),
            Ok(CacheLookup::Stale(_)) => self.metrics.cache_stale_hit(),
            Ok(CacheLookup::Negative) => self.metrics.cache_negative_hit(),
            Ok(CacheLookup::Miss) => self.metrics.cache_miss(),
            Err(_) => self.metrics.cache_read_error(),
        }
    }

    async fn lookup_unobserved(&self, record: &RecordKey) -> Result<CacheLookup, StorageError> {
        let mut connection = self.connection.clone();
        let keys = [
            Self::cache_key(record),
            Self::freshness_key(record),
            Self::negative_key(record),
        ];
        let values: Vec<Option<Vec<u8>>> = redis::cmd("MGET")
            .arg(&keys)
            .query_async(&mut connection)
            .await?;
        Self::decode_lookup(&values)
    }

    async fn lookup(&self, record: &RecordKey) -> Result<CacheLookup, StorageError> {
        let result = self.lookup_unobserved(record).await;
        self.observe_lookup(&result);
        result
    }

    async fn lookup_multi_unobserved(
        &self,
        records: &[RecordKey],
    ) -> Result<Vec<CacheLookup>, StorageError> {
        if records.is_empty() {
            return Ok(Vec::new());
        }
        let keys = records
            .iter()
            .flat_map(|record| {
                [
                    Self::cache_key(record),
                    Self::freshness_key(record),
                    Self::negative_key(record),
                ]
            })
            .collect::<Vec<_>>();
        let mut connection = self.connection.clone();
        let values: Vec<Option<Vec<u8>>> = redis::cmd("MGET")
            .arg(keys)
            .query_async(&mut connection)
            .await?;
        if values.len() != records.len().saturating_mul(3) {
            return Err(StorageError::CacheProtocol(format!(
                "MGET returned {} entries for {} records",
                values.len(),
                records.len()
            )));
        }
        values
            .as_chunks::<3>()
            .0
            .iter()
            .map(|chunk| Self::decode_lookup(chunk))
            .collect::<Result<Vec<_>, StorageError>>()
    }

    async fn lookup_multi(&self, records: &[RecordKey]) -> Result<Vec<CacheLookup>, StorageError> {
        let result = self.lookup_multi_unobserved(records).await;
        match &result {
            Ok(lookups) => {
                for lookup in lookups {
                    match lookup {
                        CacheLookup::Fresh(_) => self.metrics.cache_hit(),
                        CacheLookup::Stale(_) => self.metrics.cache_stale_hit(),
                        CacheLookup::Negative => self.metrics.cache_negative_hit(),
                        CacheLookup::Miss => self.metrics.cache_miss(),
                    }
                }
            }
            Err(_) => self.metrics.cache_read_error(),
        }
        result
    }

    /// 读取缓存；不存在返回 `None`。
    /// Read the cache; return `None` on a miss.
    pub async fn get(&self, record: &RecordKey) -> Result<Option<SnapshotEnvelope>, StorageError> {
        Ok(match self.lookup(record).await? {
            CacheLookup::Fresh(snapshot) | CacheLookup::Stale(snapshot) => Some(snapshot),
            CacheLookup::Negative | CacheLookup::Miss => None,
        })
    }

    /// 使用一次MGET读取多条缓存，并保持调用方的记录顺序与缺失位置。
    /// Read multiple cache entries with one MGET while preserving order and misses.
    pub async fn get_multi(
        &self,
        records: &[RecordKey],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, StorageError> {
        Ok(self
            .lookup_multi(records)
            .await?
            .into_iter()
            .map(|lookup| match lookup {
                CacheLookup::Fresh(snapshot) | CacheLookup::Stale(snapshot) => Some(snapshot),
                CacheLookup::Negative | CacheLookup::Miss => None,
            })
            .collect())
    }

    async fn try_acquire_fallback_lock(
        &self,
        record: &RecordKey,
        token: &str,
        lease_ms: u64,
    ) -> Result<bool, StorageError> {
        let mut connection = self.connection.clone();
        let result: Option<String> = redis::cmd("SET")
            .arg(Self::fallback_lock_key(record))
            .arg(token)
            .arg("NX")
            .arg("PX")
            .arg(lease_ms)
            .query_async(&mut connection)
            .await?;
        Ok(result.is_some())
    }

    async fn release_fallback_lock(&self, lock: &CacheFallbackLock) -> Result<(), StorageError> {
        let mut connection = self.connection.clone();
        let _: i64 = Script::new(CACHE_FALLBACK_LOCK_RELEASE_SCRIPT)
            .key(&lock.key)
            .arg(&lock.token)
            .invoke_async(&mut connection)
            .await?;
        Ok(())
    }

    fn encode_cache_value(
        &self,
        snapshot: &SnapshotEnvelope,
        revision: &str,
    ) -> Result<Vec<u8>, StorageError> {
        let bytes = bincode::serde::encode_to_vec(snapshot, bincode::config::standard())
            .map_err(|error| StorageError::Codec(error.to_string()))?;
        if !self.policy.cache_embedded_revision {
            return Ok(bytes);
        }
        let mut tagged = Vec::with_capacity(CACHE_VALUE_REVISION_HEADER_LEN + bytes.len());
        tagged.extend_from_slice(CACHE_VALUE_REVISION_TAG);
        tagged.extend_from_slice(revision.as_bytes());
        tagged.push(b':');
        tagged.extend_from_slice(&bytes);
        Ok(tagged)
    }

    /// 写入缓存；调用方必须在权威存储成功后调用。
    /// Write the cache; callers must invoke this only after the authoritative store succeeds.
    pub async fn put(&self, snapshot: &SnapshotEnvelope) -> Result<(), StorageError> {
        let result = async {
            let revision = Self::revision_token(snapshot.revision);
            let bytes = self.encode_cache_value(snapshot, &revision)?;
            let fresh_ttl = self.policy.fresh_ttl_ms(&snapshot.record);
            let hard_ttl = self.policy.hard_ttl_ms(&snapshot.record);
            let mut connection = self.connection.clone();
            let _: i64 = Script::new(REVISION_AWARE_CACHE_PUT_SCRIPT)
                .key(Self::cache_key(&snapshot.record))
                .key(Self::revision_key(&snapshot.record))
                .key(Self::freshness_key(&snapshot.record))
                .key(Self::negative_key(&snapshot.record))
                .arg(bytes)
                .arg(revision)
                .arg(fresh_ttl)
                .arg(hard_ttl)
                .invoke_async(&mut connection)
                .await?;
            Ok(())
        }
        .await;
        if result.is_ok() {
            self.metrics.cache_write();
        } else {
            self.metrics.cache_write_error();
        }
        result
    }

    /// Write a revision-aware cache batch with one Redis script invocation.
    pub async fn put_multi(&self, snapshots: &[SnapshotEnvelope]) -> Result<(), StorageError> {
        if snapshots.is_empty() {
            return Ok(());
        }
        let mut prepared = Vec::with_capacity(snapshots.len());
        for snapshot in snapshots {
            let revision = Self::revision_token(snapshot.revision);
            prepared.push((
                self.encode_cache_value(snapshot, &revision)?,
                revision,
                self.policy.fresh_ttl_ms(&snapshot.record),
                self.policy.hard_ttl_ms(&snapshot.record),
            ));
        }
        let result = async {
            let script = Script::new(REVISION_AWARE_CACHE_PUT_MULTI_SCRIPT);
            let mut invocation = script.prepare_invoke();
            for snapshot in snapshots {
                invocation
                    .key(Self::cache_key(&snapshot.record))
                    .key(Self::revision_key(&snapshot.record))
                    .key(Self::freshness_key(&snapshot.record))
                    .key(Self::negative_key(&snapshot.record));
            }
            for (bytes, revision, fresh_ttl, hard_ttl) in prepared {
                invocation
                    .arg(bytes)
                    .arg(revision)
                    .arg(fresh_ttl)
                    .arg(hard_ttl);
            }
            let _: i64 = {
                let mut connection = self.connection.clone();
                invocation.invoke_async(&mut connection).await?
            };
            Ok(())
        }
        .await;
        if result.is_ok() {
            self.metrics.cache_writes(snapshots.len());
        } else {
            self.metrics.cache_write_error();
        }
        result
    }

    pub async fn put_negative(&self, record: &RecordKey) -> Result<(), StorageError> {
        self.put_negative_if_revision(record, None).await
    }

    async fn put_negative_if_revision(
        &self,
        record: &RecordKey,
        expected_revision: Option<Revision>,
    ) -> Result<(), StorageError> {
        if self.policy.negative_ttl.is_zero() {
            return Ok(());
        }
        let result = async {
            let mut connection = self.connection.clone();
            let stored: i64 = Script::new(NEGATIVE_CACHE_PUT_SCRIPT)
                .key(Self::cache_key(record))
                .key(Self::revision_key(record))
                .key(Self::freshness_key(record))
                .key(Self::negative_key(record))
                .arg(duration_millis(self.policy.negative_ttl).max(1))
                .arg(
                    expected_revision
                        .map(Self::revision_token)
                        .unwrap_or_default(),
                )
                .invoke_async(&mut connection)
                .await?;
            Ok(stored == 1)
        }
        .await;
        match result {
            Ok(true) => self.metrics.cache_negative_write(),
            Ok(false) => {}
            Err(_) => self.metrics.cache_write_error(),
        }
        result.map(|_| ())
    }

    /// 删除指定快照缓存；数据库没有记录时由修复流程调用，避免保留幽灵快照。
    /// Delete one snapshot cache entry; repair uses this when the durable record is absent.
    pub async fn delete(&self, record: &RecordKey) -> Result<(), StorageError> {
        let result = async {
            let mut connection = self.connection.clone();
            let _: i64 = Script::new(CACHE_DELETE_SCRIPT)
                .key(Self::cache_key(record))
                .key(Self::revision_key(record))
                .key(Self::freshness_key(record))
                .key(Self::negative_key(record))
                .invoke_async(&mut connection)
                .await?;
            Ok(())
        }
        .await;
        if result.is_err() {
            self.metrics.cache_write_error();
        }
        result
    }
}

/// PostgreSQL + Redis 的读写组合；权威顺序固定为 PostgreSQL -> Redis。
/// PostgreSQL + Redis composition; the authoritative order is always PostgreSQL -> Redis.
#[derive(Clone)]
pub struct TieredSnapshotStore {
    postgres: PostgresSnapshotStore,
    cache: RedisSnapshotCache,
    read_coordinator: Arc<CacheReadCoordinator>,
    metrics: Arc<StorageMetrics>,
    refreshing: Arc<StdMutex<HashSet<RecordKey>>>,
    cache_acknowledgements: Option<CacheRepairAcknowledgements>,
}

impl TieredSnapshotStore {
    /// 连接两个后端并保证 PostgreSQL schema 已就绪。
    /// Connect both backends and ensure the PostgreSQL schema exists.
    pub async fn connect(postgres_url: &str, redis_url: &str) -> Result<Self, StorageError> {
        Self::connect_with_config(
            postgres_url,
            redis_url,
            TieredSnapshotStoreConfig::default(),
            Arc::new(StorageMetrics::default()),
        )
        .await
    }

    /// Connect with explicit cache policies and shared storage telemetry.
    pub async fn connect_with_config(
        postgres_url: &str,
        redis_url: &str,
        config: TieredSnapshotStoreConfig,
        metrics: Arc<StorageMetrics>,
    ) -> Result<Self, StorageError> {
        if config.cache_operation_timeout < Duration::from_millis(1) {
            return Err(StorageError::InvalidCacheOperationTimeout);
        }
        let mut postgres =
            PostgresSnapshotStore::connect_with_request_config(postgres_url, config.postgres)
                .await?;
        // 启动迁移不混入请求路径计时；所有请求分片共享同一组指标。
        // Exclude startup migration and aggregate every request shard into shared telemetry.
        postgres.metrics = Arc::clone(&metrics);
        let cache = RedisSnapshotCache::connect_with_metrics_and_policy(
            redis_url,
            Arc::clone(&metrics),
            config.cache,
        )
        .await?;
        let mut coordinator = CacheReadCoordinator::new_with_circuit_and_lock(
            config.fallback,
            config.circuit,
            config.lock,
        )?;
        coordinator.metrics = Arc::clone(&metrics);
        coordinator.cache_operation_timeout = config.cache_operation_timeout;
        Ok(Self {
            postgres,
            cache,
            read_coordinator: Arc::new(coordinator),
            metrics,
            refreshing: Arc::new(StdMutex::new(HashSet::new())),
            cache_acknowledgements: None,
        })
    }

    /// Label this request connection for bounded ownership logs and pg_stat_activity.
    pub async fn identify_connection(&self, shard: usize) -> Result<(), StorageError> {
        self.postgres.identify_connection(Some(shard)).await
    }

    /// Share the tenant read pool across every write shard and cache fallback path.
    pub fn with_read_pool(mut self, pool: PostgresReadPool) -> Self {
        self.postgres = self.postgres.with_read_pool(pool);
        self
    }

    /// 绑定共享本地租约权威可写开关。 / Attaches a shared local lease authority writability flag.
    pub fn with_lease_authority_writable(mut self, writable: Arc<AtomicBool>) -> Self {
        self.postgres = self.postgres.with_lease_authority_writable(writable);
        self
    }

    /// 切换本地租约权威可写状态。 / Toggles local lease authority writability.
    pub fn set_lease_authority_writable(&self, writable: bool) {
        self.postgres.set_lease_authority_writable(writable);
    }

    /// 读取本地租约权威可写状态。 / Returns local lease authority writability.
    pub fn is_lease_authority_writable(&self) -> bool {
        self.postgres.is_lease_authority_writable()
    }

    /// 把缓存成功后的清理交给共享维护 worker；调用方必须驱动 flush 或持久修复。
    /// Hand successful-cache cleanup to a shared maintenance worker. The owner must drive
    /// flush or durable repair; standalone stores retain synchronous cleanup by default.
    pub fn defer_cache_acknowledgements(&mut self, acknowledgements: CacheRepairAcknowledgements) {
        self.cache_acknowledgements = Some(acknowledgements);
    }

    fn record_fallback_error(&self, error: &StorageError) {
        self.metrics.postgres_fallback_error();
        match error {
            StorageError::CacheFallbackTimeout { .. } => {
                self.metrics.postgres_fallback_timeout();
            }
            StorageError::CacheFallbackCircuitOpen { .. } => {
                self.metrics.postgres_fallback_circuit_open();
            }
            _ => {}
        }
    }

    fn cache_connection_unavailable(error: &StorageError) -> bool {
        matches!(
            error,
            StorageError::Redis(_) | StorageError::CacheOperationTimeout { .. }
        )
    }

    pub fn cache_repair_queue(&self) -> PostgresCacheRepairQueue {
        self.postgres.cache_repair_queue()
    }

    pub fn outbox_queue(&self) -> PostgresOutboxQueue {
        self.postgres.outbox_queue()
    }

    /// Persist an independent snapshot batch with one PostgreSQL commit, then synchronize all
    /// committed cache entries with one Redis script and one repair acknowledgement statement.
    pub async fn save_batch(
        &mut self,
        requests: Vec<SnapshotWrite>,
    ) -> Result<Vec<Result<SnapshotWriteOutcome, StorageError>>, StorageError> {
        self.save_batch_with_fences(requests, None).await
    }

    /// 携带可选租约凭证执行快照批写入，并在 PostgreSQL 权威提交后同步 Redis 缓存。
    /// Persists a lease-fenced snapshot batch and synchronizes Redis cache only after PostgreSQL commits.
    pub async fn save_batch_with_lease_fences(
        &mut self,
        tenant_id: &str,
        requests: Vec<SnapshotWrite>,
        batch_fences: &[LeaseFenceToken],
        per_item_fences: &[Vec<LeaseFenceToken>],
    ) -> Result<Vec<Result<SnapshotWriteOutcome, StorageError>>, StorageError> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        let outcomes = self
            .postgres
            .save_batch_with_lease_fences(tenant_id, &requests, batch_fences, per_item_fences)
            .await?;
        self.synchronize_batch_outcomes(&requests, &outcomes).await;
        Ok(outcomes)
    }

    /// 排队写落库批次，缓存同步与普通批次相同；被防护拒绝的旧值按 Duplicate 从PG重读后再写缓存。
    /// Queued flush batch with the same cache synchronisation; fenced-out values reload from PostgreSQL as Duplicate.
    pub async fn save_queued_batch(
        &mut self,
        requests: Vec<SnapshotWrite>,
        fence_sequences: Vec<u64>,
    ) -> Result<Vec<Result<SnapshotWriteOutcome, StorageError>>, StorageError> {
        self.save_batch_with_fences(requests, Some(fence_sequences))
            .await
    }

    async fn save_batch_with_fences(
        &mut self,
        requests: Vec<SnapshotWrite>,
        fence_sequences: Option<Vec<u64>>,
    ) -> Result<Vec<Result<SnapshotWriteOutcome, StorageError>>, StorageError> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        let outcomes = match &fence_sequences {
            Some(sequences) => {
                self.postgres
                    .save_queued_batch(&requests, sequences)
                    .await?
            }
            None => self.postgres.save_batch(&requests).await?,
        };
        self.synchronize_batch_outcomes(&requests, &outcomes).await;
        Ok(outcomes)
    }

    async fn synchronize_batch_outcomes(
        &self,
        requests: &[SnapshotWrite],
        outcomes: &[Result<SnapshotWriteOutcome, StorageError>],
    ) {
        let mut snapshots = Vec::with_capacity(requests.len());
        let mut duplicate_indexes = Vec::new();
        for (index, (request, outcome)) in requests.iter().zip(outcomes.iter()).enumerate() {
            match outcome {
                Ok(outcome @ SnapshotWriteOutcome::Applied { .. }) => snapshots.push(
                    snapshot_from_write(request, snapshot_write_outcome_revision(*outcome)),
                ),
                Ok(SnapshotWriteOutcome::Duplicate { .. }) => duplicate_indexes.push(index),
                Err(_) => {}
            }
        }

        if !duplicate_indexes.is_empty() {
            // 重复写事务已提交并登记持久缓存修复；回读仅用于加速缓存回写，失败时降级交给修复队列收敛，绝不把已提交结果改写成错误。
            // The duplicate transaction already committed and registered durable cache repair; readback is
            // best-effort warmup only and must never turn a committed write into an error.
            let records = duplicate_indexes
                .iter()
                .map(|index| requests[*index].record.clone())
                .collect::<Vec<_>>();
            match self.postgres.load_multi(&records).await {
                Ok(loaded) => {
                    for (index, snapshot) in duplicate_indexes.into_iter().zip(loaded) {
                        match snapshot {
                            Some(snapshot) => snapshots.push(snapshot),
                            None => tracing::warn!(
                                record = ?requests[index].record,
                                "post-commit duplicate readback returned no row; deferring to cache repair"
                            ),
                        }
                    }
                }
                Err(error) => tracing::warn!(
                    %error,
                    record_count = records.len(),
                    "post-commit duplicate readback failed; deferring to cache repair"
                ),
            }
        }
        self.synchronize_committed_cache_multi(&snapshots).await;
    }

    async fn lookup_cache(
        &self,
        record: &RecordKey,
        observed: bool,
    ) -> Result<CacheLookup, StorageError> {
        let _timer = self.metrics.latency.start(Stage::CacheLookup);
        let result = if observed {
            timeout(
                self.read_coordinator.cache_operation_timeout,
                self.cache.lookup(record),
            )
            .await
        } else {
            timeout(
                self.read_coordinator.cache_operation_timeout,
                self.cache.lookup_unobserved(record),
            )
            .await
        };
        match result {
            Ok(result) => result,
            Err(_) => {
                self.metrics.cache_read_error();
                Err(self.read_coordinator.cache_timeout_error("lookup"))
            }
        }
    }

    async fn lookup_cache_multi(
        &self,
        records: &[RecordKey],
        observed: bool,
    ) -> Result<Vec<CacheLookup>, StorageError> {
        let _timer = self.metrics.latency.start(Stage::CacheLookup);
        let result = if observed {
            timeout(
                self.read_coordinator.cache_operation_timeout,
                self.cache.lookup_multi(records),
            )
            .await
        } else {
            timeout(
                self.read_coordinator.cache_operation_timeout,
                self.cache.lookup_multi_unobserved(records),
            )
            .await
        };
        match result {
            Ok(result) => result,
            Err(_) => {
                self.metrics.cache_read_error();
                Err(self.read_coordinator.cache_timeout_error("batch lookup"))
            }
        }
    }

    async fn put_cache(&self, snapshot: &SnapshotEnvelope) -> Result<(), StorageError> {
        let _timer = self.metrics.latency.start(Stage::CacheWrite);
        match timeout(
            self.read_coordinator.cache_operation_timeout,
            self.cache.put(snapshot),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => {
                self.metrics.cache_write_error();
                Err(self.read_coordinator.cache_timeout_error("write"))
            }
        }
    }

    async fn put_cache_multi(&self, snapshots: &[SnapshotEnvelope]) -> Result<(), StorageError> {
        let _timer = self.metrics.latency.start(Stage::CacheWrite);
        match timeout(
            self.read_coordinator.cache_operation_timeout,
            self.cache.put_multi(snapshots),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => {
                self.metrics.cache_write_error();
                Err(self.read_coordinator.cache_timeout_error("batch write"))
            }
        }
    }

    /// Best-effort fast path after a durable commit. The PostgreSQL repair row was inserted in
    /// the same transaction, so Redis failure never turns a committed write into an ambiguous
    /// client error; a worker will retry it later.
    async fn synchronize_committed_cache(&self, snapshot: &SnapshotEnvelope) {
        let _timer = self.metrics.latency.start(Stage::CommittedCacheSync);
        if let Err(error) = self.put_cache(snapshot).await {
            tracing::warn!(
                %error,
                namespace = %snapshot.record.namespace,
                key = %snapshot.record.key,
                revision = snapshot.revision.0,
                "snapshot cache update deferred to durable repair queue"
            );
            return;
        }
        if let Some(acknowledgements) = &self.cache_acknowledgements {
            acknowledgements.record(&snapshot.record, snapshot.revision);
            return;
        }
        if let Err(error) = self
            .metrics
            .latency
            .measure(
                Stage::RepairAck,
                self.postgres
                    .cache_repair_queue()
                    .acknowledge_cached(&snapshot.record, snapshot.revision),
            )
            .await
        {
            tracing::warn!(
                %error,
                namespace = %snapshot.record.namespace,
                key = %snapshot.record.key,
                revision = snapshot.revision.0,
                "cache was updated but durable repair acknowledgement failed"
            );
        }
    }

    /// Best-effort cache synchronization for a committed record batch. PostgreSQL repair rows
    /// remain durable until both the revision-aware Redis script and the bulk acknowledgement
    /// succeed, so an interrupted fast path is recovered by the normal worker.
    async fn synchronize_committed_cache_multi(&self, snapshots: &[SnapshotEnvelope]) {
        if snapshots.is_empty() {
            return;
        }
        let _timer = self.metrics.latency.start(Stage::CommittedCacheSync);
        if let Err(error) = self.put_cache_multi(snapshots).await {
            tracing::warn!(
                %error,
                record_count = snapshots.len(),
                "snapshot cache batch update deferred to durable repair queue"
            );
            return;
        }
        if let Some(acknowledgements) = &self.cache_acknowledgements {
            for snapshot in snapshots {
                acknowledgements.record(&snapshot.record, snapshot.revision);
            }
            return;
        }
        if let Err(error) = self
            .metrics
            .latency
            .measure(
                Stage::RepairAck,
                self.postgres
                    .cache_repair_queue()
                    .acknowledge_cached_multi(snapshots),
            )
            .await
        {
            tracing::warn!(
                %error,
                record_count = snapshots.len(),
                "snapshot cache batch was updated but durable repair acknowledgement failed"
            );
        }
    }

    async fn put_negative_cache(
        &self,
        record: &RecordKey,
        expected_revision: Option<Revision>,
    ) -> Result<(), StorageError> {
        let _timer = self.metrics.latency.start(Stage::CacheWrite);
        match timeout(
            self.read_coordinator.cache_operation_timeout,
            self.cache
                .put_negative_if_revision(record, expected_revision),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => {
                self.metrics.cache_write_error();
                Err(self.read_coordinator.cache_timeout_error("negative write"))
            }
        }
    }

    async fn delete_cache(&self, record: &RecordKey) -> Result<(), StorageError> {
        let _timer = self.metrics.latency.start(Stage::CacheWrite);
        match timeout(
            self.read_coordinator.cache_operation_timeout,
            self.cache.delete(record),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => {
                self.metrics.cache_write_error();
                Err(self.read_coordinator.cache_timeout_error("delete"))
            }
        }
    }

    async fn acquire_fallback_lock(&self, record: &RecordKey) -> CacheFallbackLockOutcome {
        self.acquire_fallback_lock_with_wait(
            record,
            self.read_coordinator.fallback_lock_config().wait,
        )
        .await
    }

    async fn acquire_fallback_lock_with_wait(
        &self,
        record: &RecordKey,
        max_wait: Duration,
    ) -> CacheFallbackLockOutcome {
        let _timer = self.metrics.latency.start(Stage::FallbackLease);
        let config = self.read_coordinator.fallback_lock_config();
        let lock = CacheFallbackLock {
            key: RedisSnapshotCache::fallback_lock_key(record),
            token: RedisSnapshotCache::fallback_lock_token(),
        };
        let started = Instant::now();
        loop {
            let remaining_before_attempt = max_wait.saturating_sub(started.elapsed());
            if remaining_before_attempt.is_zero() {
                self.metrics.cache_fallback_lock_timeout();
                return CacheFallbackLockOutcome::Unavailable;
            }
            let attempt = timeout(
                self.read_coordinator
                    .cache_operation_timeout
                    .min(remaining_before_attempt),
                self.cache
                    .try_acquire_fallback_lock(record, &lock.token, config.lease_ms()),
            )
            .await;
            match attempt {
                Err(_) => {
                    self.metrics.cache_fallback_lock_error();
                    tracing::debug!(namespace = %record.namespace, key = %record.key, "distributed cache fallback lock command timed out; proceeding without lock");
                    return CacheFallbackLockOutcome::Unavailable;
                }
                Ok(Err(error)) => {
                    self.metrics.cache_fallback_lock_error();
                    tracing::debug!(%error, namespace = %record.namespace, key = %record.key, "distributed cache fallback lock unavailable; proceeding without lock");
                    return CacheFallbackLockOutcome::Unavailable;
                }
                Ok(Ok(true)) => {
                    self.metrics.cache_fallback_lock_acquired();
                    return CacheFallbackLockOutcome::Acquired(lock);
                }
                Ok(Ok(false)) => {
                    self.metrics.cache_fallback_lock_contention();
                }
            }

            let remaining_before_recheck = max_wait.saturating_sub(started.elapsed());
            if remaining_before_recheck.is_zero() {
                self.metrics.cache_fallback_lock_timeout();
                return CacheFallbackLockOutcome::Unavailable;
            }
            let recheck = timeout(
                self.read_coordinator
                    .cache_operation_timeout
                    .min(remaining_before_recheck),
                self.cache.lookup_unobserved(record),
            )
            .await;
            match recheck {
                Err(_) => {
                    self.metrics.cache_fallback_lock_error();
                    tracing::debug!(namespace = %record.namespace, key = %record.key, "distributed cache fallback lock recheck timed out; proceeding without lock");
                    return CacheFallbackLockOutcome::Unavailable;
                }
                Ok(Err(error)) => {
                    self.metrics.cache_fallback_lock_error();
                    tracing::debug!(%error, namespace = %record.namespace, key = %record.key, "distributed cache fallback lock recheck failed; proceeding without lock");
                    return CacheFallbackLockOutcome::Unavailable;
                }
                Ok(Ok(CacheLookup::Fresh(snapshot) | CacheLookup::Stale(snapshot))) => {
                    return CacheFallbackLockOutcome::CacheFilled(snapshot);
                }
                Ok(Ok(CacheLookup::Negative)) => return CacheFallbackLockOutcome::NegativeFilled,
                Ok(Ok(CacheLookup::Miss)) => {}
            }

            let elapsed = started.elapsed();
            if elapsed >= max_wait {
                self.metrics.cache_fallback_lock_timeout();
                return CacheFallbackLockOutcome::Unavailable;
            }
            let remaining = max_wait.saturating_sub(elapsed);
            sleep(remaining.min(config.poll_interval)).await;
        }
    }

    async fn release_fallback_lock(&self, lock: CacheFallbackLock) {
        let _timer = self.metrics.latency.start(Stage::FallbackRelease);
        match timeout(
            self.read_coordinator.cache_operation_timeout,
            self.cache.release_fallback_lock(&lock),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                self.metrics.cache_fallback_lock_release_error();
                tracing::warn!(%error, key = %lock.key, "failed to release distributed cache fallback lock; Redis TTL will recover it");
            }
            Err(_) => {
                self.metrics.cache_fallback_lock_release_error();
                tracing::warn!(key = %lock.key, "distributed cache fallback lock release timed out; Redis TTL will recover it");
            }
        }
    }

    async fn release_fallback_locks(&self, locks: Vec<CacheFallbackLock>) {
        for lock in locks {
            self.release_fallback_lock(lock).await;
        }
    }

    fn schedule_cache_refresh(&self, record: &RecordKey) {
        let Some(refresh_slot) = self.read_coordinator.try_acquire_refresh() else {
            return;
        };
        let should_start = {
            let mut refreshing = self
                .refreshing
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            refreshing.insert(record.clone())
        };
        if !should_start {
            return;
        }
        let refresh_guard = RefreshingGuard {
            refreshing: Arc::clone(&self.refreshing),
            record: record.clone(),
        };
        self.metrics.cache_refresh_started();
        let store = self.clone();
        let record = record.clone();
        tokio::spawn(
            async move {
                let _refresh_slot = refresh_slot;
                let _refresh_guard = refresh_guard;
                match store.refresh_cache(&record).await {
                    Ok(()) => store.metrics.cache_refresh_completed(),
                    Err(error) => {
                        store.metrics.cache_refresh_error();
                        tracing::debug!(%error, namespace = %record.namespace, key = %record.key, "stale snapshot refresh failed")
                    }
                }
            }
            .in_current_span(),
        );
    }

    async fn refresh_cache(&self, record: &RecordKey) -> Result<(), StorageError> {
        let _fallback_slot = self.read_coordinator.acquire_fallback().await?;
        let _key_guard = self.read_coordinator.acquire_key(record).await;
        let mut stale_revision = match self.lookup_cache(record, false).await {
            Ok(CacheLookup::Fresh(_) | CacheLookup::Negative) => return Ok(()),
            Ok(CacheLookup::Stale(snapshot)) => Some(snapshot.revision),
            Ok(CacheLookup::Miss) | Err(_) => None,
        };

        let mut distributed_lock = match self.acquire_fallback_lock(record).await {
            CacheFallbackLockOutcome::Acquired(lock) => Some(lock),
            CacheFallbackLockOutcome::CacheFilled(_) | CacheFallbackLockOutcome::NegativeFilled => {
                return Ok(());
            }
            CacheFallbackLockOutcome::Unavailable => None,
        };
        if distributed_lock.is_some() {
            match self.lookup_cache(record, false).await {
                Ok(CacheLookup::Fresh(_) | CacheLookup::Negative) => {
                    if let Some(lock) = distributed_lock.take() {
                        self.release_fallback_lock(lock).await;
                    }
                    return Ok(());
                }
                Ok(CacheLookup::Stale(snapshot)) => stale_revision = Some(snapshot.revision),
                Ok(CacheLookup::Miss) | Err(_) => stale_revision = None,
            }
        }

        let circuit_permit = match self.read_coordinator.allow_fallback() {
            Ok(permit) => permit,
            Err(error) => {
                if let Some(lock) = distributed_lock.take() {
                    self.release_fallback_lock(lock).await;
                }
                self.record_fallback_error(&error);
                return Err(error);
            }
        };
        self.metrics.postgres_fallback();
        let loaded =
            match timeout(self.read_coordinator.timeout(), self.postgres.load(record)).await {
                Ok(Ok(snapshot)) => {
                    circuit_permit.succeeded();
                    snapshot
                }
                Ok(Err(error)) => {
                    circuit_permit.failed();
                    self.record_fallback_error(&error);
                    if let Some(lock) = distributed_lock.take() {
                        self.release_fallback_lock(lock).await;
                    }
                    return Err(error);
                }
                Err(_) => {
                    circuit_permit.failed();
                    let error = self.read_coordinator.timeout_error();
                    self.record_fallback_error(&error);
                    if let Some(lock) = distributed_lock.take() {
                        self.release_fallback_lock(lock).await;
                    }
                    return Err(error);
                }
            };
        let cache_result = match loaded {
            Some(snapshot) => self.put_cache(&snapshot).await,
            None => self.put_negative_cache(record, stale_revision).await,
        };
        if let Some(lock) = distributed_lock.take() {
            self.release_fallback_lock(lock).await;
        }
        cache_result
    }

    /// 从 PostgreSQL 重建一个记录的 Redis 缓存；没有权威记录时删除旧缓存。
    /// Rebuild one Redis entry from PostgreSQL; delete stale cache if no durable record exists.
    ///
    /// 该方法不改变 Revision，也不执行任何业务写入，适合启动恢复、定时修复和故障排空。
    /// It never changes Revision or business state and is suitable for recovery and repair jobs.
    pub async fn repair_cache(&self, record: &RecordKey) -> Result<Option<Revision>, StorageError> {
        let mut postgres = self.postgres.clone();
        postgres.read_operation = "cache_repair_load";
        let snapshot = postgres.load(record).await?;
        match snapshot {
            Some(snapshot) => {
                let revision = snapshot.revision;
                self.put_cache(&snapshot).await?;
                Ok(Some(revision))
            }
            None => {
                self.delete_cache(record).await?;
                Ok(None)
            }
        }
    }

    /// 在一个PG语句快照中读取已提交记录，不查询/回填Redis，也不等待backlog。
    /// Read committed records in one PG statement; never consult cache or drain backlog.
    pub async fn load_authoritative_multi(
        &self,
        records: &[RecordKey],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, StorageError> {
        // 读取连接来自租户读池（未配置读池时才退回请求分片连接锁）；外层预算还覆盖重连和查询。
        // Reads use the tenant read pool (the shard connection gate only without a pool); the
        // outer budget also covers reconnect/query.
        match timeout(
            self.read_coordinator.timeout(),
            self.postgres.load_multi(records),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(self.read_coordinator.timeout_error()),
        }
    }

    /// 显式允许旧缓存；需要权威状态的调用使用load。
    /// Explicitly allow stale cache; use load for authoritative state.
    pub async fn load_cached(
        &self,
        record: &RecordKey,
    ) -> Result<Option<SnapshotEnvelope>, StorageError> {
        // Redis是加速层；读取失败必须回源权威PostgreSQL，不能把缓存故障扩大成数据不可用。
        // Redis is an acceleration layer; read failures must fall back to authoritative PostgreSQL.
        let mut cache_available = true;
        let cached = match self.lookup_cache(record, true).await {
            Ok(lookup) => lookup,
            Err(error) => {
                cache_available = !Self::cache_connection_unavailable(&error);
                tracing::warn!(%error, namespace = %record.namespace, key = %record.key, "snapshot cache read failed; falling back to postgres");
                CacheLookup::Miss
            }
        };
        match cached {
            CacheLookup::Fresh(snapshot) => return Ok(Some(snapshot)),
            CacheLookup::Stale(snapshot) => {
                self.schedule_cache_refresh(record);
                return Ok(Some(snapshot));
            }
            CacheLookup::Negative => return Ok(None),
            CacheLookup::Miss => {}
        }

        // Serialize the fallback path for this record and cap unrelated misses globally.
        let _fallback_slot = match self.read_coordinator.acquire_fallback().await {
            Ok(slot) => slot,
            Err(error) => {
                self.metrics.postgres_fallback();
                self.record_fallback_error(&error);
                return Err(error);
            }
        };
        let _key_guard = self.read_coordinator.acquire_key(record).await;
        let cached = if cache_available {
            match self.lookup_cache(record, false).await {
                Ok(lookup) => lookup,
                Err(error) => {
                    cache_available &= !Self::cache_connection_unavailable(&error);
                    tracing::warn!(%error, namespace = %record.namespace, key = %record.key, "snapshot cache recheck failed; falling back to postgres");
                    CacheLookup::Miss
                }
            }
        } else {
            CacheLookup::Miss
        };
        match cached {
            CacheLookup::Fresh(snapshot) => return Ok(Some(snapshot)),
            CacheLookup::Stale(snapshot) => {
                self.schedule_cache_refresh(record);
                return Ok(Some(snapshot));
            }
            CacheLookup::Negative => return Ok(None),
            CacheLookup::Miss => {}
        }

        let mut distributed_lock = if cache_available {
            match self.acquire_fallback_lock(record).await {
                CacheFallbackLockOutcome::Acquired(lock) => Some(lock),
                CacheFallbackLockOutcome::CacheFilled(snapshot) => return Ok(Some(snapshot)),
                CacheFallbackLockOutcome::NegativeFilled => return Ok(None),
                CacheFallbackLockOutcome::Unavailable => None,
            }
        } else {
            None
        };
        if distributed_lock.is_some() {
            let cached = match self.lookup_cache(record, false).await {
                Ok(lookup) => lookup,
                Err(error) => {
                    cache_available &= !Self::cache_connection_unavailable(&error);
                    tracing::debug!(%error, namespace = %record.namespace, key = %record.key, "distributed-lock cache recheck failed; falling back to postgres");
                    CacheLookup::Miss
                }
            };
            match cached {
                CacheLookup::Fresh(snapshot) => {
                    if let Some(lock) = distributed_lock.take() {
                        self.release_fallback_lock(lock).await;
                    }
                    return Ok(Some(snapshot));
                }
                CacheLookup::Stale(snapshot) => {
                    if let Some(lock) = distributed_lock.take() {
                        self.release_fallback_lock(lock).await;
                    }
                    self.schedule_cache_refresh(record);
                    return Ok(Some(snapshot));
                }
                CacheLookup::Negative => {
                    if let Some(lock) = distributed_lock.take() {
                        self.release_fallback_lock(lock).await;
                    }
                    return Ok(None);
                }
                CacheLookup::Miss => {}
            }
        }

        let circuit_permit = match self.read_coordinator.allow_fallback() {
            Ok(permit) => permit,
            Err(error) => {
                if let Some(lock) = distributed_lock.take() {
                    self.release_fallback_lock(lock).await;
                }
                self.metrics.postgres_fallback();
                self.record_fallback_error(&error);
                return Err(error);
            }
        };
        self.metrics.postgres_fallback();
        let fallback_result =
            match timeout(self.read_coordinator.timeout(), self.postgres.load(record)).await {
                Ok(Ok(snapshot)) => {
                    circuit_permit.succeeded();
                    Ok(snapshot)
                }
                Ok(Err(error)) => {
                    circuit_permit.failed();
                    self.record_fallback_error(&error);
                    Err(error)
                }
                Err(_) => {
                    circuit_permit.failed();
                    let error = self.read_coordinator.timeout_error();
                    self.record_fallback_error(&error);
                    Err(error)
                }
            };
        let snapshot = match fallback_result {
            Ok(snapshot) => snapshot,
            Err(error) => {
                if let Some(lock) = distributed_lock.take() {
                    self.release_fallback_lock(lock).await;
                }
                return Err(error);
            }
        };
        if cache_available {
            if let Some(snapshot) = &snapshot
                && let Err(error) = self.put_cache(snapshot).await
            {
                tracing::warn!(%error, namespace = %record.namespace, key = %record.key, "snapshot cache warmup failed");
            } else if snapshot.is_none()
                && let Err(error) = self.put_negative_cache(record, None).await
            {
                tracing::warn!(%error, namespace = %record.namespace, key = %record.key, "negative snapshot cache warmup failed");
            }
        }
        if let Some(lock) = distributed_lock.take() {
            self.release_fallback_lock(lock).await;
        }
        Ok(snapshot)
    }

    /// 同一PG语句快照读取整批，失败不回退缓存。
    /// Read the whole batch in one PG statement snapshot, without cache fallback.
    pub async fn load_multi(
        &self,
        records: &[RecordKey],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, StorageError> {
        self.load_authoritative_multi(records).await
    }

    /// 批量读取缓存，并用一次PostgreSQL查询回源全部未命中记录。
    /// Batch-read cache entries and resolve all misses with one PostgreSQL query.
    /// Concurrent callers recheck under per-record gates so a hot miss is not fanned out to PostgreSQL.
    pub async fn load_cached_multi(
        &self,
        records: &[RecordKey],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, StorageError> {
        let mut cache_available = true;
        let lookups = match self.lookup_cache_multi(records, true).await {
            Ok(lookups) => lookups,
            Err(error) => {
                cache_available = !Self::cache_connection_unavailable(&error);
                tracing::warn!(%error, record_count = records.len(), "snapshot cache batch read failed; falling back to postgres");
                vec![CacheLookup::Miss; records.len()]
            }
        };
        let mut snapshots = vec![None; records.len()];
        let mut missing_indices = Vec::new();
        for (index, lookup) in lookups.into_iter().enumerate() {
            match lookup {
                CacheLookup::Fresh(snapshot) => snapshots[index] = Some(snapshot),
                CacheLookup::Stale(snapshot) => {
                    snapshots[index] = Some(snapshot);
                    self.schedule_cache_refresh(&records[index]);
                }
                CacheLookup::Negative => {}
                CacheLookup::Miss => missing_indices.push(index),
            }
        }
        let misses = missing_indices
            .into_iter()
            .map(|index| (index, records[index].clone()))
            .collect::<Vec<_>>();
        if misses.is_empty() {
            return Ok(snapshots);
        }

        // Acquire the shared fallback slot before key locks. Keeping one ordering prevents a
        // multi-record read from holding a key while waiting for capacity another read owns.
        let _fallback_slot = match self.read_coordinator.acquire_fallback().await {
            Ok(slot) => slot,
            Err(error) => {
                self.metrics.postgres_fallback();
                self.record_fallback_error(&error);
                return Err(error);
            }
        };
        let mut lock_records = misses
            .iter()
            .map(|(_, record)| record.clone())
            .collect::<Vec<_>>();
        lock_records.sort_by(|left, right| {
            left.namespace
                .cmp(&right.namespace)
                .then_with(|| left.key.cmp(&right.key))
        });
        lock_records.dedup();
        let mut _key_guards = Vec::with_capacity(lock_records.len());
        for record in &lock_records {
            _key_guards.push(self.read_coordinator.acquire_key(record).await);
        }

        let missing_records = misses
            .iter()
            .map(|(_, record)| record.clone())
            .collect::<Vec<_>>();
        let mut still_missing = misses.clone();
        if cache_available {
            match self.lookup_cache_multi(&missing_records, false).await {
                Ok(refreshed) if refreshed.len() == missing_records.len() => {
                    still_missing.clear();
                    for ((request_index, record), lookup) in misses.iter().zip(refreshed) {
                        match lookup {
                            CacheLookup::Fresh(snapshot) => {
                                snapshots[*request_index] = Some(snapshot)
                            }
                            CacheLookup::Stale(snapshot) => {
                                snapshots[*request_index] = Some(snapshot);
                                self.schedule_cache_refresh(record);
                            }
                            CacheLookup::Negative => {}
                            CacheLookup::Miss => {
                                still_missing.push((*request_index, record.clone()));
                            }
                        }
                    }
                }
                Ok(refreshed) => {
                    tracing::warn!(
                        expected = missing_records.len(),
                        actual = refreshed.len(),
                        "snapshot cache batch recheck returned a mismatched result"
                    );
                }
                Err(error) => {
                    cache_available &= !Self::cache_connection_unavailable(&error);
                    tracing::warn!(%error, record_count = missing_records.len(), "snapshot cache batch recheck failed; falling back to postgres");
                }
            }
        }
        if still_missing.is_empty() {
            return Ok(snapshots);
        }

        let recheck_targets = still_missing.clone();
        let durable_records = recheck_targets
            .iter()
            .map(|(_, record)| record.clone())
            .collect::<Vec<_>>();
        let mut distributed_lock_records = durable_records.clone();
        distributed_lock_records.sort_by(|left, right| {
            left.namespace
                .cmp(&right.namespace)
                .then_with(|| left.key.cmp(&right.key))
        });
        distributed_lock_records.dedup();
        let mut distributed_locks = Vec::with_capacity(distributed_lock_records.len());
        let lock_started = Instant::now();
        let lock_wait = self.read_coordinator.fallback_lock_config().wait;
        let mut lock_coordination_failed = false;
        if cache_available {
            for record in &distributed_lock_records {
                let remaining = lock_wait.saturating_sub(lock_started.elapsed());
                if remaining.is_zero() {
                    self.metrics.cache_fallback_lock_timeout();
                    lock_coordination_failed = true;
                    break;
                }
                match self
                    .acquire_fallback_lock_with_wait(record, remaining)
                    .await
                {
                    CacheFallbackLockOutcome::Acquired(lock) => distributed_locks.push(lock),
                    CacheFallbackLockOutcome::CacheFilled(_)
                    | CacheFallbackLockOutcome::NegativeFilled => {}
                    CacheFallbackLockOutcome::Unavailable => {
                        lock_coordination_failed = true;
                        break;
                    }
                }
            }
        }
        if lock_coordination_failed && !distributed_locks.is_empty() {
            tracing::debug!(
                lock_count = distributed_locks.len(),
                "batch fallback lock coordination stopped; leases will expire by Redis TTL"
            );
            distributed_locks.clear();
        }

        // A different DBProxy instance may have filled one of the entries while we waited for
        // its lease. Recheck after all locks are acquired before touching PostgreSQL.
        if cache_available {
            match self.lookup_cache_multi(&durable_records, false).await {
                Ok(refreshed) if refreshed.len() == durable_records.len() => {
                    still_missing.clear();
                    for ((request_index, record), lookup) in recheck_targets.iter().zip(refreshed) {
                        match lookup {
                            CacheLookup::Fresh(snapshot) => {
                                snapshots[*request_index] = Some(snapshot)
                            }
                            CacheLookup::Stale(snapshot) => {
                                snapshots[*request_index] = Some(snapshot);
                                self.schedule_cache_refresh(record);
                            }
                            CacheLookup::Negative => {}
                            CacheLookup::Miss => {
                                still_missing.push((*request_index, record.clone()));
                            }
                        }
                    }
                }
                Ok(refreshed) => {
                    tracing::warn!(
                        expected = durable_records.len(),
                        actual = refreshed.len(),
                        "snapshot cache distributed-lock recheck returned a mismatched result"
                    );
                }
                Err(error) => {
                    cache_available &= !Self::cache_connection_unavailable(&error);
                    tracing::debug!(%error, record_count = durable_records.len(), "snapshot cache distributed-lock recheck failed; falling back to postgres");
                }
            }
        }
        if still_missing.is_empty() {
            self.release_fallback_locks(distributed_locks).await;
            return Ok(snapshots);
        }

        let durable_records = still_missing
            .iter()
            .map(|(_, record)| record.clone())
            .collect::<Vec<_>>();
        let circuit_permit = match self.read_coordinator.allow_fallback() {
            Ok(permit) => permit,
            Err(error) => {
                self.release_fallback_locks(distributed_locks).await;
                self.metrics.postgres_fallback();
                self.record_fallback_error(&error);
                return Err(error);
            }
        };
        self.metrics.postgres_fallback();
        let loaded = match timeout(
            self.read_coordinator.timeout(),
            self.postgres.load_multi(&durable_records),
        )
        .await
        {
            Ok(Ok(loaded)) => {
                circuit_permit.succeeded();
                loaded
            }
            Ok(Err(error)) => {
                circuit_permit.failed();
                self.record_fallback_error(&error);
                self.release_fallback_locks(distributed_locks).await;
                return Err(error);
            }
            Err(_) => {
                circuit_permit.failed();
                let error = self.read_coordinator.timeout_error();
                self.record_fallback_error(&error);
                self.release_fallback_locks(distributed_locks).await;
                return Err(error);
            }
        };
        for ((request_index, record), snapshot) in still_missing.into_iter().zip(loaded) {
            if cache_available {
                if let Some(snapshot) = &snapshot
                    && let Err(error) = self.put_cache(snapshot).await
                {
                    tracing::warn!(%error, namespace = %snapshot.record.namespace, key = %snapshot.record.key, "snapshot cache batch warmup failed");
                } else if snapshot.is_none()
                    && let Err(error) = self.put_negative_cache(&record, None).await
                {
                    tracing::warn!(%error, namespace = %record.namespace, key = %record.key, "negative snapshot cache batch warmup failed");
                }
            }
            snapshots[request_index] = snapshot;
        }
        self.release_fallback_locks(distributed_locks).await;
        Ok(snapshots)
    }
}

#[async_trait]
impl AsyncSnapshotStore for TieredSnapshotStore {
    type Error = StorageError;

    async fn load(&self, record: &RecordKey) -> Result<Option<SnapshotEnvelope>, Self::Error> {
        Ok(self
            .load_authoritative_multi(std::slice::from_ref(record))
            .await?
            .pop()
            .flatten())
    }

    async fn save(&mut self, request: SnapshotWrite) -> Result<SnapshotWriteOutcome, Self::Error> {
        self.save_batch(vec![request]).await?.pop().ok_or_else(|| {
            StorageError::PersistenceProtocol("single tiered save result is missing".to_string())
        })?
    }
}

#[async_trait]
impl AsyncTransactionalStore for TieredSnapshotStore {
    type Error = StorageError;

    async fn load_receipt(
        &self,
        operation_id: &str,
        record: &RecordKey,
    ) -> Result<Option<TransactionReceipt>, Self::Error> {
        self.postgres.load_receipt(operation_id, record).await
    }

    async fn apply(
        &mut self,
        request: TransactionalWrite,
    ) -> Result<TransactionalWriteOutcome, Self::Error> {
        self.apply_transaction_with_lease_fences("", request, &[])
            .await
    }
}

impl TieredSnapshotStore {
    /// 携带可选租约凭证执行单记录事务写入，并在 PostgreSQL 权威提交后同步 Redis 缓存。
    /// Executes a lease-fenced single-record transaction and synchronizes Redis cache post-commit.
    pub async fn apply_transaction_with_lease_fences(
        &mut self,
        tenant_id: &str,
        request: TransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<TransactionalWriteOutcome, StorageError> {
        let committed_write = request.clone();
        let outcome = self
            .postgres
            .apply_transaction_with_lease_fences(tenant_id, request, lease_fences)
            .await?;
        let (revision, duplicate) = match &outcome {
            TransactionalWriteOutcome::Applied { new_revision, .. } => (*new_revision, false),
            TransactionalWriteOutcome::Duplicate { new_revision, .. } => (*new_revision, true),
        };
        if duplicate {
            match self.postgres.load(&committed_write.record).await {
                Ok(Some(snapshot)) => self.synchronize_committed_cache(&snapshot).await,
                Ok(None) => tracing::warn!(
                    record = ?committed_write.record,
                    "post-commit duplicate transaction readback returned no row; deferring to cache repair"
                ),
                Err(error) => tracing::warn!(
                    %error,
                    record = ?committed_write.record,
                    "post-commit duplicate transaction readback failed; deferring to cache repair"
                ),
            }
        } else {
            let snapshot = snapshot_from_single_transactional_write(&committed_write, revision);
            self.synchronize_committed_cache(&snapshot).await;
        }
        Ok(outcome)
    }
}

#[async_trait]
impl AsyncMultiRecordTransactionStore for TieredSnapshotStore {
    type Error = StorageError;

    async fn load_multi_receipt(
        &self,
        operation_id: &str,
        records: &[RecordKey],
    ) -> Result<Option<MultiRecordTransactionReceipt>, Self::Error> {
        self.postgres
            .load_multi_receipt(operation_id, records)
            .await
    }

    async fn apply_multi(
        &mut self,
        request: MultiRecordTransactionalWrite,
    ) -> Result<MultiRecordTransactionalWriteOutcome, Self::Error> {
        self.commit_records(request, CommitEffects::default()).await
    }
}

impl TieredSnapshotStore {
    /// 提交后缓存失败由持久修复队列收敛，不重做领域决策。
    /// Durable repair handles cache failure after an authoritative commit.
    pub async fn commit_records(
        &mut self,
        request: MultiRecordTransactionalWrite,
        effects: CommitEffects,
    ) -> Result<MultiRecordTransactionalWriteOutcome, StorageError> {
        self.commit_records_with_lease_fences("", request, effects, &[])
            .await
    }

    /// 携带可选租约凭证原子提交多记录事务与通用效果，并在提交后同步 Redis 缓存。
    /// Commits lease-fenced multi-record writes and effects, then synchronizes Redis cache post-commit.
    pub async fn commit_records_with_lease_fences(
        &mut self,
        tenant_id: &str,
        request: MultiRecordTransactionalWrite,
        effects: CommitEffects,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<MultiRecordTransactionalWriteOutcome, StorageError> {
        let committed_writes = request.writes.clone();
        let outcome = self
            .postgres
            .commit_records_with_lease_fences(tenant_id, request, effects, lease_fences)
            .await?;
        let (records, duplicate) = match &outcome {
            MultiRecordTransactionalWriteOutcome::Applied { records, .. } => (records, false),
            MultiRecordTransactionalWriteOutcome::Duplicate { records, .. } => (records, true),
        };
        let snapshots = if duplicate {
            let keys = committed_writes
                .iter()
                .map(|write| write.record.clone())
                .collect::<Vec<_>>();
            match self.postgres.load_multi(&keys).await {
                Ok(loaded) => loaded.into_iter().flatten().collect::<Vec<_>>(),
                Err(error) => {
                    tracing::warn!(
                        %error,
                        record_count = keys.len(),
                        "post-commit duplicate multi-transaction readback failed; deferring to cache repair"
                    );
                    Vec::new()
                }
            }
        } else {
            let revisions = records
                .iter()
                .map(|record| (record.record.clone(), record.new_revision))
                .collect::<HashMap<_, _>>();
            committed_writes
                .iter()
                .map(|write| {
                    let revision = revisions.get(&write.record).copied().ok_or_else(|| {
                        StorageError::PersistenceProtocol(format!(
                            "multi transaction result is missing {:?}",
                            write.record
                        ))
                    })?;
                    Ok(snapshot_from_transactional_write(write, revision))
                })
                .collect::<Result<Vec<_>, StorageError>>()?
        };
        if !snapshots.is_empty() {
            self.synchronize_committed_cache_multi(&snapshots).await;
        }
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tiangz_dbproxy_core::RecordKey;
    use tokio::sync::Notify;

    #[tokio::test]
    async fn cache_read_coordinator_serializes_same_record() {
        let coordinator = Arc::new(
            CacheReadCoordinator::new_with_circuit_and_lock(
                CacheFallbackConfig::default(),
                CacheFallbackCircuitConfig::default(),
                CacheFallbackLockConfig::default(),
            )
            .unwrap(),
        );
        let record = RecordKey::new("tests", "hot-key").unwrap();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let first_coordinator = Arc::clone(&coordinator);
        let first_record = record.clone();
        let first_entered = Arc::clone(&entered);
        let first_release = Arc::clone(&release);
        let first = tokio::spawn(async move {
            let _fallback = first_coordinator.acquire_fallback().await.unwrap();
            let _guard = first_coordinator.acquire_key(&first_record).await;
            first_entered.notify_one();
            first_release.notified().await;
        });

        entered.notified().await;
        let second_coordinator = Arc::clone(&coordinator);
        let second_record = record.clone();
        let second_entered = Arc::new(Notify::new());
        let second_entered_signal = Arc::clone(&second_entered);
        let second = tokio::spawn(async move {
            let _fallback = second_coordinator.acquire_fallback().await.unwrap();
            let _guard = second_coordinator.acquire_key(&second_record).await;
            second_entered_signal.notify_one();
        });

        assert!(
            tokio::time::timeout(Duration::from_millis(50), second_entered.notified())
                .await
                .is_err(),
            "a concurrent miss for one record must wait for the first loader"
        );
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(1), second_entered.notified())
            .await
            .expect("the second loader should proceed after the first releases the key");
        first.await.unwrap();
        second.await.unwrap();
        let snapshot = coordinator.metrics.latency_snapshot();
        let key = snapshot
            .iter()
            .find(|sample| sample.stage == "fallback_key_wait")
            .unwrap();
        assert_eq!(key.buckets.iter().sum::<u64>(), 2);
        assert_eq!(key.in_flight, 0);
    }

    #[tokio::test]
    async fn cache_read_coordinator_times_out_when_all_slots_are_busy() {
        let config = CacheFallbackConfig {
            max_concurrent: 1,
            timeout: Duration::from_millis(20),
        };
        let coordinator = CacheReadCoordinator::new_with_circuit_and_lock(
            config,
            CacheFallbackCircuitConfig::default(),
            CacheFallbackLockConfig::default(),
        )
        .unwrap();
        let _held = coordinator.acquire_fallback().await.unwrap();
        assert!(matches!(
            coordinator.acquire_fallback().await,
            Err(StorageError::CacheFallbackTimeout { timeout_ms: 20 })
        ));
        let snapshot = coordinator.metrics.latency_snapshot();
        let capacity = snapshot
            .iter()
            .find(|sample| sample.stage == "fallback_capacity_wait")
            .unwrap();
        assert_eq!(capacity.buckets.iter().sum::<u64>(), 2);
        assert_eq!(capacity.in_flight, 0);
        assert!(capacity.sum_micros >= 20_000);
        assert_eq!(
            snapshot
                .iter()
                .find(|sample| sample.stage == "postgres_operation")
                .unwrap()
                .buckets
                .iter()
                .sum::<u64>(),
            0
        );
    }

    #[test]
    fn cache_fallback_config_rejects_zero_limits() {
        assert!(matches!(
            CacheReadCoordinator::new_with_circuit_and_lock(
                CacheFallbackConfig {
                    max_concurrent: 0,
                    timeout: Duration::from_secs(1),
                },
                CacheFallbackCircuitConfig::default(),
                CacheFallbackLockConfig::default(),
            ),
            Err(StorageError::InvalidCacheFallbackConcurrency)
        ));
        assert!(matches!(
            CacheReadCoordinator::new_with_circuit_and_lock(
                CacheFallbackConfig {
                    max_concurrent: 1,
                    timeout: Duration::ZERO,
                },
                CacheFallbackCircuitConfig::default(),
                CacheFallbackLockConfig::default(),
            ),
            Err(StorageError::InvalidCacheFallbackTimeout)
        ));
    }

    #[test]
    fn storage_metrics_snapshot_is_cumulative() {
        let metrics = StorageMetrics::default();
        metrics.cache_hit();
        metrics.cache_miss();
        metrics.cache_read_error();
        metrics.cache_write();
        metrics.cache_write_error();
        metrics.postgres_fallback();
        metrics.postgres_fallback_error();
        metrics.postgres_fallback_timeout();
        metrics.postgres_fallback_circuit_open();
        metrics.cache_negative_hit();
        metrics.cache_stale_hit();
        metrics.cache_negative_write();
        metrics.cache_refresh_started();
        metrics.cache_refresh_completed();
        metrics.cache_refresh_error();
        assert_eq!(
            metrics.snapshot(),
            StorageMetricsSnapshot {
                cache_hits: 3,
                cache_misses: 1,
                cache_read_errors: 1,
                cache_writes: 1,
                cache_write_errors: 1,
                postgres_fallbacks: 1,
                postgres_fallback_errors: 1,
                postgres_fallback_timeouts: 1,
                postgres_fallback_circuit_open: 1,
                cache_fallback_lock_acquired: 0,
                cache_fallback_lock_contention: 0,
                cache_fallback_lock_timeouts: 0,
                cache_fallback_lock_errors: 0,
                cache_fallback_lock_release_errors: 0,
                cache_negative_hits: 1,
                cache_stale_hits: 1,
                cache_negative_writes: 1,
                cache_refresh_started: 1,
                cache_refresh_completed: 1,
                cache_refresh_errors: 1,
            }
        );
    }

    #[test]
    fn cache_fallback_circuit_rejects_zero_limits() {
        assert!(matches!(
            CacheFallbackCircuit::new(CacheFallbackCircuitConfig {
                failure_threshold: 0,
                cooldown: Duration::from_secs(1),
            }),
            Err(StorageError::InvalidCacheFallbackCircuitThreshold)
        ));
        assert!(matches!(
            CacheFallbackCircuit::new(CacheFallbackCircuitConfig {
                failure_threshold: 1,
                cooldown: Duration::ZERO,
            }),
            Err(StorageError::InvalidCacheFallbackCircuitCooldown)
        ));
    }

    #[test]
    fn cache_fallback_circuit_opens_and_recovers() {
        let circuit = CacheFallbackCircuit::new(CacheFallbackCircuitConfig {
            failure_threshold: 2,
            cooldown: Duration::from_millis(10),
        })
        .unwrap();

        let first = circuit.allow().unwrap();
        circuit.failed(first);
        let second = circuit.allow().unwrap();
        circuit.failed(second);
        assert!(matches!(
            circuit.allow(),
            Err(StorageError::CacheFallbackCircuitOpen { .. })
        ));

        std::thread::sleep(Duration::from_millis(20));
        let probe = circuit.allow().unwrap();
        assert!(matches!(probe, CacheFallbackCircuitPermit::HalfOpen { .. }));
        circuit.succeeded(probe);
        assert!(matches!(
            circuit.allow(),
            Ok(CacheFallbackCircuitPermit::Closed { .. })
        ));
    }

    #[test]
    fn stale_circuit_permit_cannot_close_a_new_generation() {
        let circuit = CacheFallbackCircuit::new(CacheFallbackCircuitConfig {
            failure_threshold: 1,
            cooldown: Duration::from_secs(1),
        })
        .unwrap();
        let first = circuit.allow().unwrap();
        let stale = circuit.allow().unwrap();
        circuit.failed(first);
        circuit.succeeded(stale);
        assert!(matches!(
            circuit.allow(),
            Err(StorageError::CacheFallbackCircuitOpen { .. })
        ));
    }

    #[test]
    fn cache_fallback_lock_config_rejects_zero_limits() {
        let defaults = CacheFallbackLockConfig::default();
        assert!(matches!(
            CacheFallbackLockConfig {
                lease: Duration::ZERO,
                ..defaults
            }
            .validate(),
            Err(StorageError::InvalidCacheFallbackLockLease)
        ));
        assert!(matches!(
            CacheFallbackLockConfig {
                wait: Duration::ZERO,
                ..defaults
            }
            .validate(),
            Err(StorageError::InvalidCacheFallbackLockWait)
        ));
        assert!(matches!(
            CacheFallbackLockConfig {
                poll_interval: Duration::ZERO,
                ..defaults
            }
            .validate(),
            Err(StorageError::InvalidCacheFallbackLockPoll)
        ));
    }

    #[test]
    fn cache_fallback_lock_keys_and_tokens_are_unique() {
        let first = RecordKey::new("tests", "first").unwrap();
        let second = RecordKey::new("tests", "second").unwrap();
        assert_ne!(
            RedisSnapshotCache::fallback_lock_key(&first),
            RedisSnapshotCache::fallback_lock_key(&second)
        );
        assert_ne!(
            RedisSnapshotCache::fallback_lock_token(),
            RedisSnapshotCache::fallback_lock_token()
        );
    }

    #[test]
    fn advisory_lock_keys_preserve_scope_and_component_boundaries() {
        assert_ne!(
            advisory_lock_key("record", &["a:b", "c"]),
            advisory_lock_key("record", &["a", "b:c"])
        );
        assert_ne!(
            advisory_lock_key("record", &["trade", "42"]),
            advisory_lock_key("trade", &["trade:42"])
        );
    }

    #[test]
    fn snapshot_cache_policy_validates_and_applies_stable_jitter() {
        assert!(matches!(
            SnapshotCacheConfig {
                ttl: Duration::ZERO,
                ..SnapshotCacheConfig::default()
            }
            .validate(),
            Err(StorageError::InvalidCacheTtl)
        ));

        let policy = SnapshotCacheConfig {
            ttl: Duration::from_millis(100),
            ttl_jitter: Duration::from_millis(25),
            negative_ttl: Duration::ZERO,
            stale_while_revalidate: Duration::from_millis(40),
            ..SnapshotCacheConfig::default()
        };
        assert!(!policy.cache_embedded_revision);
        let record = RecordKey::new("tests", "jitter").unwrap();
        let fresh = policy.fresh_ttl_ms(&record);
        assert!((100..=125).contains(&fresh));
        assert_eq!(fresh, policy.fresh_ttl_ms(&record));
        assert_eq!(policy.hard_ttl_ms(&record), fresh + 40);
    }

    #[test]
    fn cache_lookup_supports_negative_fresh_stale_and_legacy_entries() {
        let snapshot = SnapshotEnvelope {
            record: RecordKey::new("tests", "lookup").unwrap(),
            schema: "tests.snapshot".to_string(),
            schema_version: 1,
            revision: Revision(7),
            payload: vec![1, 2, 3],
            updated_at_unix_ms: 123,
        };
        let bytes = bincode::serde::encode_to_vec(&snapshot, bincode::config::standard()).unwrap();

        assert!(matches!(
            RedisSnapshotCache::decode_lookup(&[Some(bytes.clone()), None, None]).unwrap(),
            CacheLookup::Stale(value) if value == snapshot
        ));
        assert!(matches!(
            RedisSnapshotCache::decode_lookup(&[Some(bytes.clone()), Some(vec![b'1']), None]).unwrap(),
            CacheLookup::Fresh(value) if value == snapshot
        ));
        assert!(matches!(
            RedisSnapshotCache::decode_lookup(&[None, None, Some(vec![b'1'])]).unwrap(),
            CacheLookup::Negative
        ));
        assert!(matches!(
            RedisSnapshotCache::decode_lookup(&[None, None, None]).unwrap(),
            CacheLookup::Miss
        ));

        let mut tagged = format!("\0R1:{:020}:", snapshot.revision.0).into_bytes();
        tagged.extend_from_slice(&bytes);
        assert!(matches!(
            RedisSnapshotCache::decode_lookup(&[Some(tagged), Some(vec![b'1']), None]).unwrap(),
            CacheLookup::Fresh(value) if value == snapshot
        ));
    }

    #[test]
    fn dropping_closed_guard_does_not_trip_circuit_while_dropping_half_open_reopens() {
        let coordinator = CacheReadCoordinator::new_with_circuit_and_lock(
            CacheFallbackConfig::default(),
            CacheFallbackCircuitConfig {
                failure_threshold: 1,
                cooldown: Duration::from_millis(10),
            },
            CacheFallbackLockConfig::default(),
        )
        .unwrap();

        // Dropping a Closed guard (e.g. cancelled normal read future) must NOT increment failures or open the circuit.
        let cancelled_closed = coordinator.allow_fallback().unwrap();
        assert!(matches!(
            cancelled_closed.permit,
            Some(CacheFallbackCircuitPermit::Closed { .. })
        ));
        drop(cancelled_closed);
        assert!(
            coordinator.allow_fallback().is_ok(),
            "dropping a Closed guard must not trip the circuit breaker"
        );

        // Explicitly failing a Closed guard DOES open the circuit.
        let failing_closed = coordinator.allow_fallback().unwrap();
        failing_closed.failed();
        assert!(matches!(
            coordinator.allow_fallback(),
            Err(StorageError::CacheFallbackCircuitOpen { .. })
        ));

        // Wait for cooldown -> HalfOpen probe acquired -> dropped without settling -> must re-open, NOT wedge!
        std::thread::sleep(Duration::from_millis(20));
        let probe_guard = coordinator.allow_fallback().unwrap();
        assert!(matches!(
            probe_guard.permit,
            Some(CacheFallbackCircuitPermit::HalfOpen { .. })
        ));
        drop(probe_guard);
        assert!(matches!(
            coordinator.allow_fallback(),
            Err(StorageError::CacheFallbackCircuitOpen { .. })
        ));

        // Next cooldown allows a fresh HalfOpen probe that can recover the circuit to Closed.
        std::thread::sleep(Duration::from_millis(20));
        let recovery_guard = coordinator.allow_fallback().unwrap();
        recovery_guard.succeeded();
        assert!(coordinator.allow_fallback().is_ok());
    }

    #[test]
    fn refreshing_guard_removes_record_on_drop_including_unwind() {
        let set = Arc::new(StdMutex::new(HashSet::new()));
        let key = RecordKey::new("tests", "swr-guard").unwrap();
        set.lock().unwrap().insert(key.clone());
        let guard = RefreshingGuard {
            refreshing: Arc::clone(&set),
            record: key.clone(),
        };
        assert!(set.lock().unwrap().contains(&key));
        drop(guard);
        assert!(!set.lock().unwrap().contains(&key));
    }

    #[tokio::test]
    async fn fenced_batch_data_exception_attribution_keeps_committed_siblings_when_later_slot_fails()
     {
        struct FakeSingleRunner {
            seen: Vec<usize>,
        }
        impl FencedSingleRunner<u64> for FakeSingleRunner {
            async fn run_single(
                &mut self,
                index: usize,
                fence: u64,
            ) -> Result<SnapshotWriteOutcome, StorageError> {
                self.seen.push(index);
                match index {
                    0 => Ok(SnapshotWriteOutcome::Applied {
                        revision: Revision(fence),
                    }),
                    1 => Err(StorageError::PersistenceProtocol(
                        "22021 invalid byte sequence".to_string(),
                    )),
                    2 => Err(StorageError::PostgresConnectTimeout { timeout_ms: 100 }),
                    _ => unreachable!("unprepared slot must not execute"),
                }
            }
        }

        let prepared = [Some(10_u64), Some(20_u64), Some(30_u64), None];
        let mut results: Vec<Option<Result<SnapshotWriteOutcome, StorageError>>> = vec![
            Some(Ok(SnapshotWriteOutcome::Applied {
                revision: Revision(999),
            })),
            None,
            None,
            Some(Err(StorageError::Core(StoreError::InvalidField(
                "schema is empty",
            )))),
        ];
        let mut runner = FakeSingleRunner { seen: Vec::new() };
        attribute_fenced_batch_after_data_exception(&prepared, &mut results, &mut runner).await;

        assert_eq!(runner.seen, vec![0, 1, 2]);
        assert!(matches!(
            results[0],
            Some(Ok(SnapshotWriteOutcome::Applied {
                revision: Revision(10)
            }))
        ));
        assert!(matches!(
            results[1],
            Some(Err(StorageError::PersistenceProtocol(_)))
        ));
        assert!(matches!(
            results[2],
            Some(Err(StorageError::PostgresConnectTimeout {
                timeout_ms: 100
            }))
        ));
        assert!(matches!(
            results[3],
            Some(Err(StorageError::Core(StoreError::InvalidField(
                "schema is empty"
            ))))
        ));
    }

    #[test]
    fn cache_lua_scripts_use_getrange_exists_and_preserve_revision_key_on_negative_put() {
        // Item 8: effective_revision must read only the 25-byte prefix via GETRANGE + EXISTS, never full GET.
        assert!(REVISION_AWARE_CACHE_PUT_SCRIPT.contains("redis.call('EXISTS', val_key) == 1"));
        assert!(REVISION_AWARE_CACHE_PUT_SCRIPT.contains("redis.call('GETRANGE', val_key, 0, 24)"));
        assert!(!REVISION_AWARE_CACHE_PUT_SCRIPT.contains("redis.call('GET', val_key)"));
        assert!(
            REVISION_AWARE_CACHE_PUT_MULTI_SCRIPT
                .contains("redis.call('GETRANGE', val_key, 0, 24)")
        );

        // Item 4: unfenced negative cache put must fence on `has_val or current` and never delete KEYS[2].
        assert!(NEGATIVE_CACHE_PUT_SCRIPT.contains("if has_val or current then"));
        assert!(
            !NEGATIVE_CACHE_PUT_SCRIPT.contains("redis.call('DEL', KEYS[2], KEYS[3])"),
            "unfenced negative cache put must never delete KEYS[2] (revision_key)"
        );
        assert!(NEGATIVE_CACHE_PUT_SCRIPT.contains("redis.call('DEL', KEYS[3])"));
    }

    #[tokio::test]
    async fn redis_snapshot_cache_embedded_revision_toggle_and_negative_cache_fence_preserve_rev_key()
     {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        #[derive(Default)]
        struct MockCacheRedis {
            strings: HashMap<String, Vec<u8>>,
        }

        impl MockCacheRedis {
            fn effective_revision(&self, val_key: &str, rev_key: &str) -> (Option<String>, bool) {
                let mut best: Option<String> = None;
                let has_val = self.strings.contains_key(val_key);
                if let Some(raw) = self.strings.get(val_key)
                    && raw.len() >= CACHE_VALUE_REVISION_HEADER_LEN
                    && &raw[..4] == CACHE_VALUE_REVISION_TAG
                    && raw[24] == b':'
                    && raw[4..24].iter().all(u8::is_ascii_digit)
                {
                    best = Some(std::str::from_utf8(&raw[4..24]).unwrap().to_string());
                }
                if let Some(sep_bytes) = self.strings.get(rev_key)
                    && let Ok(sep) = std::str::from_utf8(sep_bytes)
                {
                    let replace = match &best {
                        None => true,
                        Some(b) => {
                            sep.len() > b.len() || (sep.len() == b.len() && sep > b.as_str())
                        }
                    };
                    if replace {
                        best = Some(sep.to_string());
                    }
                }
                (best, has_val)
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("redis://{}/", listener.local_addr().unwrap());
        let state = Arc::new(StdMutex::new(MockCacheRedis::default()));
        let shared = Arc::clone(&state);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let state = Arc::clone(&shared);
                tokio::spawn(async move {
                    let (reader, mut writer) = socket.into_split();
                    let mut reader = BufReader::new(reader);
                    loop {
                        let mut line = String::new();
                        if matches!(reader.read_line(&mut line).await, Ok(0) | Err(_)) {
                            break;
                        }
                        let Some(count_str) = line.trim().strip_prefix('*') else {
                            break;
                        };
                        let count: usize = count_str.parse().unwrap();
                        let mut args = Vec::with_capacity(count);
                        for _ in 0..count {
                            line.clear();
                            reader.read_line(&mut line).await.unwrap();
                            let size: usize =
                                line.trim().strip_prefix('$').unwrap().parse().unwrap();
                            let mut buf = vec![0u8; size + 2];
                            reader.read_exact(&mut buf).await.unwrap();
                            buf.truncate(size);
                            args.push(buf);
                        }
                        let cmd = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
                        let reply = {
                            let mut st = state.lock().unwrap();
                            match cmd.as_str() {
                                "EVAL" | "EVALSHA" => {
                                    let numkeys: usize =
                                        std::str::from_utf8(&args[2]).unwrap().parse().unwrap();
                                    let keys: Vec<String> = args[3..3 + numkeys]
                                        .iter()
                                        .map(|k| String::from_utf8(k.clone()).unwrap())
                                        .collect();
                                    let argv = &args[3 + numkeys..];
                                    if numkeys == 4 && argv.len() == 2 {
                                        // NEGATIVE_CACHE_PUT_SCRIPT
                                        let expected_rev = std::str::from_utf8(&argv[1]).unwrap();
                                        let (current, has_val) =
                                            st.effective_revision(&keys[0], &keys[1]);
                                        let stored = if !expected_rev.is_empty() {
                                            if current.as_deref() != Some(expected_rev) {
                                                0
                                            } else {
                                                st.strings.remove(&keys[0]);
                                                st.strings.remove(&keys[1]);
                                                st.strings.remove(&keys[2]);
                                                st.strings.insert(keys[3].clone(), b"1".to_vec());
                                                1
                                            }
                                        } else if has_val || current.is_some() {
                                            st.strings.remove(&keys[3]);
                                            0
                                        } else {
                                            st.strings.remove(&keys[2]);
                                            st.strings.insert(keys[3].clone(), b"1".to_vec());
                                            1
                                        };
                                        format!(":{stored}\r\n").into_bytes()
                                    } else if numkeys >= 4 && argv.len() == numkeys {
                                        // REVISION_AWARE_CACHE_PUT[_MULTI]_SCRIPT
                                        let mut stored = 0i64;
                                        for idx in (0..argv.len()).step_by(4) {
                                            let (current, _) =
                                                st.effective_revision(&keys[idx], &keys[idx + 1]);
                                            let incoming =
                                                std::str::from_utf8(&argv[idx + 1]).unwrap();
                                            let allow = match &current {
                                                None => true,
                                                Some(cur) => {
                                                    cur.len() < incoming.len()
                                                        || (cur.len() == incoming.len()
                                                            && cur.as_str() <= incoming)
                                                }
                                            };
                                            if allow {
                                                st.strings
                                                    .insert(keys[idx].clone(), argv[idx].clone());
                                                st.strings.insert(
                                                    keys[idx + 1].clone(),
                                                    argv[idx + 1].clone(),
                                                );
                                                st.strings.remove(&keys[idx + 3]);
                                                st.strings
                                                    .insert(keys[idx + 2].clone(), b"1".to_vec());
                                                stored += 1;
                                            }
                                        }
                                        format!(":{stored}\r\n").into_bytes()
                                    } else {
                                        b":0\r\n".to_vec()
                                    }
                                }
                                "MGET" => {
                                    let mut resp = format!("*{}\r\n", args.len() - 1).into_bytes();
                                    for key in &args[1..] {
                                        let key = std::str::from_utf8(key).unwrap();
                                        if let Some(val) = st.strings.get(key) {
                                            resp.extend_from_slice(
                                                format!("${}\r\n", val.len()).as_bytes(),
                                            );
                                            resp.extend_from_slice(val);
                                            resp.extend_from_slice(b"\r\n");
                                        } else {
                                            resp.extend_from_slice(b"$-1\r\n");
                                        }
                                    }
                                    resp
                                }
                                _ => b"+OK\r\n".to_vec(),
                            }
                        };
                        if writer.write_all(&reply).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let record = RecordKey::new("player", "cache-mode").unwrap();
        let snap_v1 = SnapshotEnvelope {
            record: record.clone(),
            schema: "player.snapshot".to_string(),
            schema_version: 1,
            revision: Revision(5),
            payload: b"v5".to_vec(),
            updated_at_unix_ms: 50,
        };

        // 1. Default mode (`cache_embedded_revision == false`) writes raw bincode (v0.7.6 compatible)
        //    plus sibling revision_key; both default and embedded readers decode it.
        let legacy_writer = RedisSnapshotCache::connect(&url).await.unwrap();
        assert!(!legacy_writer.policy.cache_embedded_revision);
        legacy_writer.put(&snap_v1).await.unwrap();
        {
            let st = state.lock().unwrap();
            let raw = &st.strings[&RedisSnapshotCache::cache_key(&record)];
            assert!(
                !raw.starts_with(CACHE_VALUE_REVISION_TAG),
                "default mode must write raw bincode for v0.7.6 rolling-upgrade compatibility"
            );
            assert_eq!(
                st.strings[&RedisSnapshotCache::revision_key(&record)],
                format!("{:020}", 5).into_bytes()
            );
        }
        assert!(matches!(
            legacy_writer.lookup(&record).await.unwrap(),
            CacheLookup::Fresh(v) if v == snap_v1
        ));

        // 2. Embedded mode (`cache_embedded_revision == true`) writes `\0R1:<rev>:` prefix + sibling revision_key;
        //    older-mode reader still decodes it cleanly.
        let embedded_writer = RedisSnapshotCache::connect_with_metrics_and_policy(
            &url,
            Arc::new(StorageMetrics::default()),
            SnapshotCacheConfig {
                cache_embedded_revision: true,
                ..SnapshotCacheConfig::default()
            },
        )
        .await
        .unwrap();
        let snap_v2 = SnapshotEnvelope {
            revision: Revision(6),
            payload: b"v6".to_vec(),
            ..snap_v1.clone()
        };
        embedded_writer.put(&snap_v2).await.unwrap();
        {
            let st = state.lock().unwrap();
            let raw = &st.strings[&RedisSnapshotCache::cache_key(&record)];
            assert!(
                raw.starts_with(b"\0R1:00000000000000000006:"),
                "embedded mode must write \\0R1:<rev>: header"
            );
        }
        assert!(matches!(
            legacy_writer.lookup(&record).await.unwrap(),
            CacheLookup::Fresh(v) if v == snap_v2
        ));

        // 3. Item 4: Simulate LRU eviction of KEYS[1] (value) while KEYS[2] (revision_key) survives.
        //    Unfenced negative cache put must be REFUSED and KEYS[2] must stay intact!
        {
            let mut st = state.lock().unwrap();
            st.strings.remove(&RedisSnapshotCache::cache_key(&record));
            st.strings
                .remove(&RedisSnapshotCache::freshness_key(&record));
        }
        legacy_writer.put_negative(&record).await.unwrap();
        {
            let st = state.lock().unwrap();
            assert!(
                !st.strings
                    .contains_key(&RedisSnapshotCache::negative_key(&record)),
                "unfenced negative cache must be refused when KEYS[2] survives LRU eviction of KEYS[1]"
            );
            assert_eq!(
                st.strings.get(&RedisSnapshotCache::revision_key(&record)),
                Some(&format!("{:020}", 6).into_bytes()),
                "KEYS[2] (revision_key) must remain intact"
            );
        }
        // A stale rev=5 write must still be fenced out by surviving KEYS[2] = 6!
        legacy_writer.put(&snap_v1).await.unwrap();
        assert!(
            !state
                .lock()
                .unwrap()
                .strings
                .contains_key(&RedisSnapshotCache::cache_key(&record)),
            "surviving KEYS[2] must continue fencing out stale revision writes"
        );
    }

    #[test]
    fn direct_storage_validation_rejects_nul_in_records_and_ids() {
        let bad_record = RecordKey {
            namespace: "player\0ns".to_string(),
            key: "1".to_string(),
        };
        assert!(matches!(
            sorted_unique_records(std::slice::from_ref(&bad_record)),
            Err(StorageError::Core(StoreError::InvalidKey(
                "namespace contains NUL"
            )))
        ));
        let bad_key = RecordKey {
            namespace: "player".to_string(),
            key: "k\0bad".to_string(),
        };
        assert!(matches!(
            sorted_unique_records(&[bad_key]),
            Err(StorageError::Core(StoreError::InvalidKey(
                "key contains NUL"
            )))
        ));
        assert!(matches!(
            tiangz_dbproxy_core::validate_persisted_text(
                "op\0bad",
                StoreError::EmptyOperationId,
                "operation_id contains NUL",
            ),
            Err(StoreError::InvalidField("operation_id contains NUL"))
        ));
        assert!(matches!(
            tiangz_dbproxy_core::validate_persisted_text(
                "trade\0bad",
                StoreError::EmptyTradeId,
                "trade_id contains NUL",
            ),
            Err(StoreError::InvalidField("trade_id contains NUL"))
        ));
    }

    #[test]
    fn load_recent_queued_idempotency_page_sql_explicitly_casts_every_parameter() {
        let sql = LOAD_RECENT_QUEUED_IDEMPOTENCY_PAGE_SQL;
        for required in [
            "$1::double precision",
            "$2::TIMESTAMPTZ IS NULL",
            "($2::TIMESTAMPTZ, $3::TEXT)",
            "$3::TEXT",
            "LIMIT $4::BIGINT",
            "$4::BIGINT",
            "cumulative_bytes <= $5::BIGINT",
            "$5::BIGINT",
        ] {
            assert!(
                sql.contains(required),
                "idempotency backfill SQL must contain explicit cast `{required}`"
            );
        }

        let bytes = sql.as_bytes();
        let mut idx = 0;
        let mut param_count = 0;
        while idx < bytes.len() {
            if bytes[idx] == b'$' {
                idx += 1;
                let digit_start = idx;
                while idx < bytes.len() && bytes[idx].is_ascii_digit() {
                    idx += 1;
                }
                assert!(
                    idx > digit_start && sql[idx..].starts_with("::"),
                    "every positional parameter in LOAD_RECENT_QUEUED_IDEMPOTENCY_PAGE_SQL must carry an explicit `::TYPE` cast, failed near `{}`",
                    &sql[digit_start.saturating_sub(1)..(idx + 16).min(sql.len())]
                );
                param_count += 1;
            } else {
                idx += 1;
            }
        }
        assert_eq!(param_count, 7);
    }

    #[test]
    fn storage_error_permanent_and_data_exception_classification() {
        let rec = RecordKey::new("player", "1").unwrap();
        assert!(!StorageError::InvalidBacklogLease.is_data_exception());
        for err in [
            StorageError::Core(StoreError::InvalidKey("k")),
            StorageError::Core(StoreError::InvalidField("f")),
            StorageError::Core(StoreError::EmptyRequestId),
            StorageError::Core(StoreError::QueuedSnapshotRequiresUnconditionalWrite {
                record: rec.clone(),
            }),
            StorageError::Core(StoreError::IdempotencyConflict {
                request_id: "r".into(),
            }),
            StorageError::Core(StoreError::RevisionExhausted {
                record: rec.clone(),
            }),
            StorageError::TimestampTooLarge {
                record: rec.clone(),
            },
            StorageError::RevisionTooLarge {
                record: rec.clone(),
            },
            StorageError::SchemaVersionTooLarge { record: rec },
        ] {
            assert!(err.is_permanent_backlog_item_error());
        }
        assert!(!StorageError::InvalidBacklogLease.is_permanent_backlog_item_error());
    }

    #[test]
    fn cache_decode_lookup_handles_malformed_embedded_headers_and_lookup_shapes() {
        // Wrong MGET length
        assert!(matches!(
            RedisSnapshotCache::decode_lookup(&[None, None]),
            Err(StorageError::CacheProtocol(_))
        ));
        // Missing value + negative marker vs total miss
        assert!(matches!(
            RedisSnapshotCache::decode_lookup(&[None, None, Some(b"1".to_vec())]).unwrap(),
            CacheLookup::Negative
        ));
        assert!(matches!(
            RedisSnapshotCache::decode_lookup(&[None, None, None]).unwrap(),
            CacheLookup::Miss
        ));

        let snap = SnapshotEnvelope {
            record: RecordKey::new("player", "cache-edge").unwrap(),
            schema: "s".into(),
            schema_version: 1,
            revision: Revision(7),
            payload: vec![1, 2, 3],
            updated_at_unix_ms: 42,
        };
        let bincode = bincode::serde::encode_to_vec(&snap, bincode::config::standard()).unwrap();

        // Embedded \0R1: header (fresh vs stale)
        let mut embedded = Vec::from(*b"\0R1:00000000000000000007:");
        embedded.extend_from_slice(&bincode);
        assert!(matches!(
            RedisSnapshotCache::decode_lookup(&[Some(embedded.clone()), Some(b"1".to_vec()), None]).unwrap(),
            CacheLookup::Fresh(ref decoded) if decoded == &snap
        ));
        assert!(matches!(
            RedisSnapshotCache::decode_lookup(&[Some(embedded), None, None]).unwrap(),
            CacheLookup::Stale(ref decoded) if decoded == &snap
        ));

        // Legacy raw bincode
        assert!(matches!(
            RedisSnapshotCache::decode_lookup(&[Some(bincode.clone()), Some(b"1".to_vec()), None]).unwrap(),
            CacheLookup::Fresh(ref decoded) if decoded == &snap
        ));

        // Malformed headers fall through to bincode decode -> StorageError::Codec
        for bad in [
            b"\0R1:short".to_vec(),
            [b"\0R1:00000000000000000007;".as_slice(), bincode.as_slice()].concat(),
            [b"\0R1:0000000000000000000x:".as_slice(), bincode.as_slice()].concat(),
            b"\0R1:00000000000000000007:not-bincode".to_vec(),
        ] {
            assert!(matches!(
                RedisSnapshotCache::decode_lookup(&[Some(bad), Some(b"1".to_vec()), None]),
                Err(StorageError::Codec(_))
            ));
        }
    }
}
