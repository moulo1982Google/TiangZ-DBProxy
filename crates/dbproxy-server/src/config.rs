//! DBProxy 启动配置。普通参数来自严格 JSON，密钥只通过环境变量名间接引用。
//! DBProxy startup configuration. Regular settings use strict JSON while secrets are referenced by environment-variable name.

use std::{
    env,
    error::Error,
    fmt, fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use serde::Deserialize;
use tiangz_dbproxy_protocol::{DEFAULT_MAX_FRAME_BYTES, DEFAULT_MAX_PAYLOAD_BYTES};
use tiangz_dbproxy_storage::{
    DEFAULT_CACHE_FALLBACK_CIRCUIT_COOLDOWN_MS, DEFAULT_CACHE_FALLBACK_CIRCUIT_FAILURE_THRESHOLD,
    DEFAULT_CACHE_FALLBACK_CONCURRENCY, DEFAULT_CACHE_FALLBACK_LOCK_LEASE_MS,
    DEFAULT_CACHE_FALLBACK_LOCK_POLL_MS, DEFAULT_CACHE_FALLBACK_LOCK_WAIT_MS,
    DEFAULT_CACHE_FALLBACK_TIMEOUT_MS, DEFAULT_CACHE_NEGATIVE_TTL_MS,
    DEFAULT_CACHE_OPERATION_TIMEOUT_MS, DEFAULT_CACHE_STALE_WHILE_REVALIDATE_MS,
    DEFAULT_CACHE_TTL_JITTER_MS, DEFAULT_CACHE_TTL_MS, DEFAULT_POSTGRES_CONNECTION_WAIT_TIMEOUT_MS,
    DEFAULT_POSTGRES_RECONNECT_COOLDOWN_MS,
};

const DEFAULT_CONFIG_PATH: &str = "configs/local.json";

#[cfg(test)]
#[path = "config_durability_tests.rs"]
mod durability_tests;

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DbProxyConfig {
    #[serde(rename = "$schema", default)]
    pub schema_document: Option<String>,
    pub config_version: u32,
    pub server: ServerSection,
    #[serde(default)]
    pub runtime: RuntimeSection,
    pub storage: StorageSection,
    #[serde(default)]
    pub backlog: BacklogSection,
    #[serde(default)]
    pub cache_repair: RetryQueueSection,
    #[serde(default)]
    pub outbox: RetryQueueSection,
    #[serde(default)]
    pub outbox_relay: crate::relay_config::OutboxRelaySection,
    #[serde(default)]
    pub logging: LoggingSection,
    #[serde(default)]
    pub observability: ObservabilitySection,
    /// 崩溃诊断，默认关闭；见 `docs/crash-diagnostics.md`。 / Crash diagnostics, off by default.
    #[serde(default)]
    pub diagnostics: crate::crash_diagnostics::DiagnosticsSection,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeSection {
    #[serde(default = "default_runtime_worker_threads")]
    pub worker_threads: usize,
}

impl Default for RuntimeSection {
    fn default() -> Self {
        Self {
            worker_threads: default_runtime_worker_threads(),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ServerSection {
    pub listen_addr: SocketAddr,
    pub auth_token_env: String,
    #[serde(default = "default_max_frame_bytes")]
    pub max_frame_bytes: usize,
    #[serde(default = "default_max_payload_bytes")]
    pub max_payload_bytes: usize,
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    /// 每条客户端连接同时处理的请求上限；同一记录仍按到达顺序执行。
    /// Concurrent requests per client connection; requests on one record still run in arrival order.
    #[serde(default = "default_max_in_flight_per_connection")]
    pub max_in_flight_per_connection: usize,
    #[serde(default = "default_handshake_timeout_ms")]
    pub handshake_timeout_ms: u64,
    #[serde(default = "default_shutdown_grace_ms")]
    pub shutdown_grace_ms: u64,
}

// 配置只在启动时解析一次，变体大小差异不影响性能。 / Parsed once at startup; variant size is irrelevant.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "backend", rename_all = "camelCase", deny_unknown_fields)]
pub enum StorageSection {
    PostgresRedis {
        #[serde(rename = "postgresUrlEnv")]
        postgres_url_env: String,
        #[serde(rename = "redisUrlEnv")]
        redis_url_env: String,
        #[serde(rename = "cacheRedisUrlEnv")]
        cache_redis_url_env: Option<String>,
        #[serde(rename = "authoritativeReadNamespaces", default)]
        authoritative_read_namespaces: Box<[String]>,
        #[serde(default = "default_storage_shards")]
        shards: usize,
        #[serde(
            rename = "postgresReadConnections",
            default = "default_postgres_read_connections"
        )]
        postgres_read_connections: u8,
        /// 普通回执保留小时数，1..=8760，默认 24。 / Ordinary receipt retention hours, 1..=8760, default 24.
        #[serde(
            rename = "receiptRetentionHours",
            default = "default_receipt_retention_hours"
        )]
        receipt_retention_hours: u16,
        /// 多记录事务回执保留天数，1..=3650，默认 30；过期后只留操作号退休标记。
        /// Multi-record transaction receipt retention days, 1..=3650, default 30.
        #[serde(
            rename = "operationReceiptRetentionDays",
            default = "default_operation_receipt_retention_days"
        )]
        operation_receipt_retention_days: u16,
        /// 退休标记保留天数，1..=3650，默认 7；超期删除标记，之后同号重提按新操作处理。
        /// Retired operation marker retention days, 1..=3650, default 7; afterwards the id is unknown.
        #[serde(
            rename = "retiredOperationRetentionDays",
            default = "default_retired_operation_retention_days"
        )]
        retired_operation_retention_days: u16,
        #[serde(
            rename = "cacheFallbackConcurrency",
            default = "default_cache_fallback_concurrency"
        )]
        cache_fallback_concurrency: usize,
        #[serde(
            rename = "cacheFallbackTimeoutMs",
            default = "default_cache_fallback_timeout_ms"
        )]
        cache_fallback_timeout_ms: u64,
        #[serde(
            rename = "cacheOperationTimeoutMs",
            default = "default_cache_operation_timeout_ms"
        )]
        cache_operation_timeout_ms: u64,
        #[serde(
            rename = "postgresConnectionWaitTimeoutMs",
            default = "default_postgres_connection_wait_timeout_ms"
        )]
        postgres_connection_wait_timeout_ms: u64,
        #[serde(
            rename = "postgresReconnectCooldownMs",
            default = "default_postgres_reconnect_cooldown_ms"
        )]
        postgres_reconnect_cooldown_ms: u64,
        #[serde(
            rename = "cacheFallbackCircuitFailureThreshold",
            default = "default_cache_fallback_circuit_failure_threshold"
        )]
        cache_fallback_circuit_failure_threshold: u32,
        #[serde(
            rename = "cacheFallbackCircuitCooldownMs",
            default = "default_cache_fallback_circuit_cooldown_ms"
        )]
        cache_fallback_circuit_cooldown_ms: u64,
        #[serde(
            rename = "cacheFallbackLockLeaseMs",
            default = "default_cache_fallback_lock_lease_ms"
        )]
        cache_fallback_lock_lease_ms: u64,
        #[serde(
            rename = "cacheFallbackLockWaitMs",
            default = "default_cache_fallback_lock_wait_ms"
        )]
        cache_fallback_lock_wait_ms: u64,
        #[serde(
            rename = "cacheFallbackLockPollMs",
            default = "default_cache_fallback_lock_poll_ms"
        )]
        cache_fallback_lock_poll_ms: u64,
        #[serde(rename = "cacheTtlMs", default = "default_cache_ttl_ms")]
        cache_ttl_ms: u64,
        #[serde(rename = "cacheTtlJitterMs", default = "default_cache_ttl_jitter_ms")]
        cache_ttl_jitter_ms: u64,
        #[serde(
            rename = "cacheNegativeTtlMs",
            default = "default_cache_negative_ttl_ms"
        )]
        cache_negative_ttl_ms: u64,
        #[serde(
            rename = "cacheStaleWhileRevalidateMs",
            default = "default_cache_stale_while_revalidate_ms"
        )]
        cache_stale_while_revalidate_ms: u64,
        #[serde(rename = "cacheEmbeddedRevision", default)]
        cache_embedded_revision: bool,
        /// 是否启用已退休生产者回执与超期已封代次物理清扫；关闭只停物理删除，绝不停止 `<= W` / 已封代次拒绝。
        /// Enables physical purging of retired producer results and expired sealed epochs; disabling stops deletion only, never enforcement.
        #[serde(
            rename = "producerWatermarkPurgeEnabled",
            default = "default_producer_watermark_purge_enabled"
        )]
        producer_watermark_purge_enabled: bool,
        /// 已封代次记录（`dbproxy_producer_sealed_epochs`）保留秒数，3600..=315360000，默认 604800（7 天）。
        /// 超期且该代次结果已清完后由生产者清理任务在同维护连接上分批删除，保留 `sealed_max_epoch / sealed_last_seq` 快路径。
        /// Retention duration in seconds for `dbproxy_producer_sealed_epochs` rows (3600..=315360000, default 604800 = 7 days).
        #[serde(
            rename = "producerSealedEpochRetentionSecs",
            default = "default_producer_sealed_epoch_retention_secs"
        )]
        producer_sealed_epoch_retention_secs: u64,
        /// 是否启用 `producer_watermark_v1` 能力（PostgreSQL 默认启用，运维可在已迁移但未切流时显式关闭）。
        /// Enables `producer_watermark_v1` capability on durable PostgreSQL storage (default true).
        #[serde(
            rename = "producerWatermarkEnabled",
            default = "default_durable_capability_enabled"
        )]
        producer_watermark_enabled: bool,
        /// 是否启用 `lease_fencing_v1` 能力（PostgreSQL 默认启用，运维可在已迁移但未切流时显式关闭）。
        /// Enables `lease_fencing_v1` capability on durable PostgreSQL storage (default true).
        #[serde(
            rename = "leaseFencingEnabled",
            default = "default_durable_capability_enabled"
        )]
        lease_fencing_enabled: bool,
        /// 是否启用过期租约幂等回执（`dbproxy_lease_requests`）后台有界清理。
        /// Enables bounded background purging of expired `dbproxy_lease_requests` receipts.
        #[serde(
            rename = "leaseRequestPurgeEnabled",
            default = "default_lease_request_purge_enabled"
        )]
        lease_request_purge_enabled: bool,
        /// 租约幂等回执保留秒数，1..=315360000，默认 86400（24 小时）。
        /// Retention duration in seconds for `dbproxy_lease_requests` idempotency receipts (default 86400).
        #[serde(
            rename = "leaseRequestRetentionSecs",
            default = "default_lease_request_retention_secs"
        )]
        lease_request_retention_secs: u64,
        /// 过期租约幂等回执单批清理上限，1..=10000，默认 500。
        /// Bounded batch size for expired `dbproxy_lease_requests` purge (default 500).
        #[serde(
            rename = "leaseRequestPurgeBatchSize",
            default = "default_lease_request_purge_batch_size"
        )]
        lease_request_purge_batch_size: u64,
        /// 过期租约幂等回执清理后台任务轮询间隔（秒），1..=86400，默认 30。
        /// Polling interval in seconds for the expired `dbproxy_lease_requests` purge worker (default 30).
        #[serde(
            rename = "leaseRequestPurgeIntervalSecs",
            default = "default_lease_request_purge_interval_secs"
        )]
        lease_request_purge_interval_secs: u64,
    },
    Memory {
        #[serde(default = "default_storage_shards")]
        shards: usize,
        /// 内存后端无持久性，默认关闭 `producer_watermark_v1`，仅本地测试可显式开启。
        /// Non-durable memory storage defaults `producer_watermark_v1` to false unless explicitly opted in.
        #[serde(rename = "producerWatermarkEnabled", default)]
        producer_watermark_enabled: bool,
        /// 内存后端无持久性，默认关闭 `lease_fencing_v1`，仅本地测试可显式开启。
        /// Non-durable memory storage defaults `lease_fencing_v1` to false unless explicitly opted in.
        #[serde(rename = "leaseFencingEnabled", default)]
        lease_fencing_enabled: bool,
    },
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BacklogSection {
    #[serde(default = "default_backlog_workers")]
    pub workers: usize,
    #[serde(default = "default_backlog_lease_ms")]
    pub lease_ms: u64,
    #[serde(default = "default_backlog_idle_delay_ms")]
    pub idle_delay_ms: u64,
    #[serde(default = "default_backlog_failure_delay_ms")]
    pub failure_delay_ms: u64,
    /// "aof"（默认）等本地AOF落盘才确认入队；"memory"写入Redis内存即确认，Redis崩溃可能丢约1秒已确认入队。
    /// "aof" (default) acknowledges after local AOF fsync; "memory" acknowledges once in Redis memory and a Redis
    /// crash may lose about one second of acknowledged enqueues.
    #[serde(default)]
    pub enqueue_ack: EnqueueAckSetting,
    #[serde(default = "default_enqueue_queue_wait_timeout_ms")]
    pub enqueue_queue_wait_timeout_ms: u64,
    #[serde(default = "default_enqueue_timeout_ms")]
    pub enqueue_timeout_ms: u64,
    #[serde(default = "default_aof_ack_timeout_ms")]
    pub aof_ack_timeout_ms: u64,
    #[serde(default = "default_redis_response_timeout_ms")]
    pub redis_response_timeout_ms: u64,
    #[serde(default = "default_backlog_request_retention_ms")]
    pub request_retention_ms: u64,
}

fn default_enqueue_queue_wait_timeout_ms() -> u64 {
    2_000
}
fn default_enqueue_timeout_ms() -> u64 {
    4_500
}
pub(crate) fn default_aof_ack_timeout_ms() -> u64 {
    tiangz_dbproxy_storage::DEFAULT_REDIS_AOF_ACK_TIMEOUT_MS
}
pub(crate) fn default_redis_response_timeout_ms() -> u64 {
    tiangz_dbproxy_storage::DEFAULT_REDIS_RESPONSE_TIMEOUT_MS
}
pub(crate) fn default_backlog_request_retention_ms() -> u64 {
    tiangz_dbproxy_storage::DEFAULT_BACKLOG_REQUEST_RETENTION_MS
}

impl BacklogSection {
    fn enqueue_config(&self) -> Result<tiangz_dbproxy_storage::EnqueueBatchConfig, ConfigError> {
        let config = tiangz_dbproxy_storage::EnqueueBatchConfig {
            ack: self.enqueue_ack.into(),
            max_queue_wait: Duration::from_millis(self.enqueue_queue_wait_timeout_ms),
            total_timeout: Duration::from_millis(self.enqueue_timeout_ms),
            request_retention: Duration::from_millis(self.request_retention_ms),
            durability: tiangz_dbproxy_storage::RedisDurabilityConfig {
                aof_ack_timeout: Duration::from_millis(self.aof_ack_timeout_ms),
                response_timeout: Duration::from_millis(self.redis_response_timeout_ms),
            },
            ..Default::default()
        };
        config
            .validate()
            .map_err(|error| ConfigError(format!("backlog: {error}")))?;
        Ok(config)
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum EnqueueAckSetting {
    #[default]
    Aof,
    Memory,
}

impl From<EnqueueAckSetting> for tiangz_dbproxy_storage::EnqueueAck {
    fn from(value: EnqueueAckSetting) -> Self {
        match value {
            EnqueueAckSetting::Aof => Self::Aof,
            EnqueueAckSetting::Memory => Self::Memory,
        }
    }
}

impl Default for BacklogSection {
    fn default() -> Self {
        Self {
            workers: default_backlog_workers(),
            lease_ms: default_backlog_lease_ms(),
            idle_delay_ms: default_backlog_idle_delay_ms(),
            failure_delay_ms: default_backlog_failure_delay_ms(),
            enqueue_ack: EnqueueAckSetting::default(),
            enqueue_queue_wait_timeout_ms: default_enqueue_queue_wait_timeout_ms(),
            enqueue_timeout_ms: default_enqueue_timeout_ms(),
            aof_ack_timeout_ms: default_aof_ack_timeout_ms(),
            redis_response_timeout_ms: default_redis_response_timeout_ms(),
            request_retention_ms: default_backlog_request_retention_ms(),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RetryQueueSection {
    #[serde(default = "default_retry_queue_workers")]
    pub workers: usize,
    #[serde(default = "default_retry_queue_lease_ms")]
    pub lease_ms: u64,
    #[serde(default = "default_retry_queue_idle_delay_ms")]
    pub idle_delay_ms: u64,
    #[serde(default = "default_retry_queue_base_delay_ms")]
    pub base_retry_delay_ms: u64,
    #[serde(default = "default_retry_queue_max_delay_ms")]
    pub max_retry_delay_ms: u64,
    #[serde(default = "default_retry_queue_max_attempts")]
    pub max_attempts: u32,
}

impl Default for RetryQueueSection {
    fn default() -> Self {
        Self {
            workers: default_retry_queue_workers(),
            lease_ms: default_retry_queue_lease_ms(),
            idle_delay_ms: default_retry_queue_idle_delay_ms(),
            base_retry_delay_ms: default_retry_queue_base_delay_ms(),
            max_retry_delay_ms: default_retry_queue_max_delay_ms(),
            max_attempts: default_retry_queue_max_attempts(),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LoggingSection {
    #[serde(default = "default_log_filter_env")]
    pub filter_env: String,
    #[serde(default = "default_log_filter")]
    pub default_filter: String,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ObservabilitySection {
    /// 省略时不启动HTTP探针；生产部署必须显式绑定内网地址。
    /// Omission disables HTTP probes; production deployments must bind an internal address explicitly.
    #[serde(default)]
    pub listen_addr: Option<SocketAddr>,
    /// Explicit opt-in for a protected management interface or container scrape binding.
    #[serde(default)]
    pub allow_non_loopback: bool,
}

impl Default for LoggingSection {
    fn default() -> Self {
        Self {
            filter_env: default_log_filter_env(),
            default_filter: default_log_filter(),
        }
    }
}

/// 已解析密钥的运行时配置。Debug 实现刻意隐藏连接串和认证令牌。
/// Runtime settings with resolved secrets. Debug intentionally redacts credentials and tokens.
#[derive(Clone)]
pub struct ResolvedDbProxyConfig {
    pub source: PathBuf,
    pub listen_addr: SocketAddr,
    pub auth_token: String,
    pub max_frame_bytes: usize,
    pub max_payload_bytes: usize,
    pub max_connections: usize,
    pub max_in_flight_per_connection: usize,
    pub handshake_timeout: Duration,
    pub shutdown_grace: Duration,
    pub runtime_worker_threads: usize,
    pub storage: ResolvedStorage,
    pub backlog_workers: usize,
    pub backlog_lease_ms: u64,
    pub backlog_idle_delay: Duration,
    pub backlog_failure_delay: Duration,
    pub backlog_enqueue_ack: tiangz_dbproxy_storage::EnqueueAck,
    pub backlog_enqueue_config: tiangz_dbproxy_storage::EnqueueBatchConfig,
    pub cache_repair: ResolvedRetryQueue,
    pub outbox: ResolvedRetryQueue,
    pub outbox_relay: crate::relay_config::ResolvedOutboxRelay,
    pub log_filter: String,
    pub observability_listen_addr: Option<SocketAddr>,
    pub observability_allow_non_loopback: bool,
    /// 已应用 `TIANGZ_DBPROXY_CRASH_DIAGNOSTICS` 覆盖（仅 `load_config`）。
    /// With the `TIANGZ_DBPROXY_CRASH_DIAGNOSTICS` override applied (by `load_config` only).
    pub crash_diagnostics: crate::crash_diagnostics::ResolvedCrashDiagnostics,
}

#[derive(Clone, Copy, Debug)]
pub struct ResolvedRetryQueue {
    pub workers: usize,
    pub lease_ms: u64,
    pub idle_delay: Duration,
    pub base_retry_delay_ms: u64,
    pub max_retry_delay_ms: u64,
    pub max_attempts: u32,
}

// 启动时生成一次，变体大小差异不影响性能。 / Built once at startup; variant size is irrelevant.
#[allow(clippy::large_enum_variant)]
#[derive(Clone)]
pub enum ResolvedStorage {
    PostgresRedis {
        postgres_url: String,
        redis_url: String,
        cache_redis_url: String,
        authoritative_read_namespaces: Box<[String]>,
        shards: usize,
        postgres_read_connections: u8,
        receipt_retention_hours: u16,
        operation_receipt_retention_days: u16,
        retired_operation_retention_days: u16,
        cache_fallback_concurrency: usize,
        cache_fallback_timeout_ms: u64,
        cache_operation_timeout_ms: u64,
        postgres_connection_wait_timeout_ms: u64,
        postgres_reconnect_cooldown_ms: u64,
        cache_fallback_circuit_failure_threshold: u32,
        cache_fallback_circuit_cooldown_ms: u64,
        cache_fallback_lock_lease_ms: u64,
        cache_fallback_lock_wait_ms: u64,
        cache_fallback_lock_poll_ms: u64,
        cache_ttl_ms: u64,
        cache_ttl_jitter_ms: u64,
        cache_negative_ttl_ms: u64,
        cache_stale_while_revalidate_ms: u64,
        cache_embedded_revision: bool,
        producer_watermark_purge_enabled: bool,
        producer_sealed_epoch_retention_secs: u64,
        producer_watermark_enabled: bool,
        lease_fencing_enabled: bool,
        lease_request_purge_enabled: bool,
        lease_request_retention_secs: u64,
        lease_request_purge_batch_size: u64,
        lease_request_purge_interval_secs: u64,
    },
    Memory {
        shards: usize,
        producer_watermark_enabled: bool,
        lease_fencing_enabled: bool,
    },
}

impl ResolvedStorage {
    /// 普通回执保留时长；内存后端没有回执清理。 / Ordinary receipt retention; the memory backend has no cleanup.
    pub fn receipt_retention(&self) -> Option<std::time::Duration> {
        match self {
            Self::PostgresRedis {
                receipt_retention_hours,
                ..
            } => Some(std::time::Duration::from_secs(
                u64::from(*receipt_retention_hours) * 3600,
            )),
            Self::Memory { .. } => None,
        }
    }

    /// 退休标记保留时长；内存后端没有标记。 / Retired marker retention; none for memory.
    pub fn retired_operation_retention(&self) -> Option<std::time::Duration> {
        match self {
            Self::PostgresRedis {
                retired_operation_retention_days,
                ..
            } => Some(std::time::Duration::from_secs(
                u64::from(*retired_operation_retention_days) * 86_400,
            )),
            Self::Memory { .. } => None,
        }
    }

    /// 多记录事务回执保留时长；内存后端没有回执。 / Multi-record receipt retention; none for memory.
    pub fn operation_receipt_retention(&self) -> Option<std::time::Duration> {
        match self {
            Self::PostgresRedis {
                operation_receipt_retention_days,
                ..
            } => Some(std::time::Duration::from_secs(
                u64::from(*operation_receipt_retention_days) * 86_400,
            )),
            Self::Memory { .. } => None,
        }
    }

    /// 是否允许后台分批物理清理已提交水位线之后的生产者回执与超期已封代次记录；不影响拒绝语义。
    /// Whether background physical purge of retired producer results and aged sealed epochs is enabled; never affects rejection.
    pub const fn producer_watermark_purge_enabled(&self) -> bool {
        match self {
            Self::PostgresRedis {
                producer_watermark_purge_enabled,
                ..
            } => *producer_watermark_purge_enabled,
            Self::Memory { .. } => false,
        }
    }

    /// 已封代次记录（`dbproxy_producer_sealed_epochs`）保留时长；内存后端无后台清理。
    /// Retention duration for `dbproxy_producer_sealed_epochs` rows; `None` for non-durable memory storage.
    pub fn producer_sealed_epoch_retention(&self) -> Option<std::time::Duration> {
        match self {
            Self::PostgresRedis {
                producer_sealed_epoch_retention_secs,
                ..
            } => Some(std::time::Duration::from_secs(
                *producer_sealed_epoch_retention_secs,
            )),
            Self::Memory { .. } => None,
        }
    }

    /// 是否对外宣告并启用 `producer_watermark_v1` 能力。
    /// Whether `producer_watermark_v1` capability is advertised and enabled.
    pub const fn producer_watermark_enabled(&self) -> bool {
        match self {
            Self::PostgresRedis {
                producer_watermark_enabled,
                ..
            }
            | Self::Memory {
                producer_watermark_enabled,
                ..
            } => *producer_watermark_enabled,
        }
    }

    /// 是否对外宣告并启用 `lease_fencing_v1` 能力。
    /// Whether `lease_fencing_v1` capability is advertised and enabled.
    pub const fn lease_fencing_enabled(&self) -> bool {
        match self {
            Self::PostgresRedis {
                lease_fencing_enabled,
                ..
            }
            | Self::Memory {
                lease_fencing_enabled,
                ..
            } => *lease_fencing_enabled,
        }
    }

    /// 是否启用过期租约幂等回执（`dbproxy_lease_requests`）后台清理。
    /// Whether background purging of expired `dbproxy_lease_requests` receipts is enabled.
    pub const fn lease_request_purge_enabled(&self) -> bool {
        match self {
            Self::PostgresRedis {
                lease_request_purge_enabled,
                ..
            } => *lease_request_purge_enabled,
            Self::Memory { .. } => false,
        }
    }

    /// 过期租约幂等回执清理策略；内存后端默认不启动后台清理。
    /// Lease request receipt purge policy; `None` for non-durable memory storage.
    pub fn lease_request_purge_policy(&self) -> Option<crate::LeaseRequestPurgePolicy> {
        match self {
            Self::PostgresRedis {
                lease_request_retention_secs,
                lease_request_purge_batch_size,
                lease_request_purge_interval_secs,
                ..
            } => Some(crate::LeaseRequestPurgePolicy {
                retention: Duration::from_secs(*lease_request_retention_secs),
                batch_size: *lease_request_purge_batch_size,
                interval: Duration::from_secs(*lease_request_purge_interval_secs),
            }),
            Self::Memory { .. } => None,
        }
    }
}

impl ResolvedStorage {
    pub const fn shards(&self) -> usize {
        match self {
            Self::PostgresRedis { shards, .. } | Self::Memory { shards, .. } => *shards,
        }
    }

    pub const fn name(&self) -> &'static str {
        match self {
            Self::PostgresRedis { .. } => "postgresRedis",
            Self::Memory { .. } => "memory",
        }
    }
}

impl fmt::Debug for ResolvedDbProxyConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResolvedDbProxyConfig")
            .field("source", &self.source)
            .field("listen_addr", &self.listen_addr)
            .field("auth_token", &"[REDACTED]")
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("max_payload_bytes", &self.max_payload_bytes)
            .field("max_connections", &self.max_connections)
            .field(
                "max_in_flight_per_connection",
                &self.max_in_flight_per_connection,
            )
            .field("runtime_worker_threads", &self.runtime_worker_threads)
            .field("storage_backend", &self.storage.name())
            .field("storage_shards", &self.storage.shards())
            .field("backlog_workers", &self.backlog_workers)
            .field("backlog_enqueue_ack", &self.backlog_enqueue_ack)
            .field("backlog_enqueue_config", &self.backlog_enqueue_config)
            .field("cache_repair_workers", &self.cache_repair.workers)
            .field("outbox_workers", &self.outbox.workers)
            .field("observability_listen_addr", &self.observability_listen_addr)
            .field("crash_diagnostics", &self.crash_diagnostics)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct ConfigError(pub(crate) String);

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl Error for ConfigError {}

/// 解析唯一支持的启动参数 `--config <path>`；多 Endpoint 属于客户端故障切换，不进入本配置。
/// Parse the sole startup option `--config <path>`; multi-endpoint failover belongs to clients, not this file.
pub fn config_path_from_args(
    args: impl IntoIterator<Item = String>,
) -> Result<PathBuf, ConfigError> {
    let mut values = args.into_iter();
    let _program = values.next();
    let Some(option) = values.next() else {
        return Ok(PathBuf::from(DEFAULT_CONFIG_PATH));
    };
    if option != "--config" {
        return Err(ConfigError(format!("unknown DBProxy argument: {option}")));
    }
    let path = values
        .next()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| ConfigError("--config requires a path".to_string()))?;
    if let Some(extra) = values.next() {
        return Err(ConfigError(format!("unexpected DBProxy argument: {extra}")));
    }
    Ok(PathBuf::from(path))
}

/// 加载严格 JSON 并解析密钥引用。未知字段、空环境变量和危险的零值都会在联网前失败。
/// Load strict JSON and resolve secret references. Unknown fields, empty variables, and unsafe zeroes fail before networking.
pub fn load_config(path: impl AsRef<Path>) -> Result<ResolvedDbProxyConfig, ConfigError> {
    load_config_with_crash_override(
        path,
        |name| env::var(name).ok(),
        crash_diagnostics_override().as_deref(),
    )
}

/// 崩溃诊断开关的环境变量不是密钥，离线预检也读取它；取值错误在读取任何密钥之前报出。
/// The crash-diagnostics switch is not a secret; offline checks read it too, and a bad value fails before any
/// secret is read.
fn crash_diagnostics_override() -> Option<String> {
    env::var(crate::crash_diagnostics::CRASH_DIAGNOSTICS_ENV).ok()
}

/// 离线预检不读取环境密钥或联网；实际密钥可用性仍由正式启动检查。
/// Offline preflight uses placeholders without reading secrets or networking.
pub fn check_config(path: impl AsRef<Path>) -> Result<(), ConfigError> {
    let path = path.as_ref();
    let text =
        fs::read_to_string(path).map_err(|_| ConfigError("cannot read configuration".into()))?;
    let config: DbProxyConfig =
        serde_json::from_str(&text).map_err(|e| ConfigError(format!("invalid config: {e}")))?;
    let filter = config.logging.filter_env.clone();
    config.resolve(
        path,
        |name| {
            if name == filter {
                None
            } else {
                Some("redis://config-check.invalid/0".into())
            }
        },
        crash_diagnostics_override().as_deref(),
    )?;
    Ok(())
}

/// 测试用：不应用崩溃诊断环境变量覆盖。 / For tests: the crash-diagnostics environment override is not applied.
#[cfg(test)]
pub(crate) fn load_config_with(
    path: impl AsRef<Path>,
    environment: impl Fn(&str) -> Option<String>,
) -> Result<ResolvedDbProxyConfig, ConfigError> {
    load_config_with_crash_override(path, environment, None)
}

pub(crate) fn load_config_with_crash_override(
    path: impl AsRef<Path>,
    environment: impl Fn(&str) -> Option<String>,
    crash_override: Option<&str>,
) -> Result<ResolvedDbProxyConfig, ConfigError> {
    let path = path.as_ref();
    let content = fs::read_to_string(path)
        .map_err(|error| ConfigError(format!("failed to read {}: {error}", path.display())))?;
    let config: DbProxyConfig = serde_json::from_str(&content).map_err(|error| {
        ConfigError(format!(
            "invalid DBProxy config {}: {error}",
            path.display()
        ))
    })?;
    config.resolve(path, environment, crash_override)
}

impl DbProxyConfig {
    fn resolve(
        self,
        source: &Path,
        environment: impl Fn(&str) -> Option<String>,
        crash_override: Option<&str>,
    ) -> Result<ResolvedDbProxyConfig, ConfigError> {
        if self.config_version != 1 {
            return Err(ConfigError(format!(
                "unsupported DBProxy configVersion: {}",
                self.config_version
            )));
        }
        require_positive("server.maxFrameBytes", self.server.max_frame_bytes)?;
        if self.server.max_frame_bytes > tiangz_dbproxy_protocol::MAX_CONFIGURED_FRAME_BYTES {
            return Err(ConfigError(format!(
                "server.maxFrameBytes cannot exceed {}",
                tiangz_dbproxy_protocol::MAX_CONFIGURED_FRAME_BYTES
            )));
        }
        if let Some(address) = self.observability.listen_addr {
            crate::observability::validate_binding(address, self.observability.allow_non_loopback)
                .map_err(|error| ConfigError(error.to_string()))?;
        }
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&self.server.max_connections) {
            return Err(ConfigError(
                "server.maxConnections is outside the supported range".into(),
            ));
        }
        if !(1..=crate::MAX_IN_FLIGHT_PER_CONNECTION)
            .contains(&self.server.max_in_flight_per_connection)
        {
            return Err(ConfigError(format!(
                "server.maxInFlightPerConnection must be 1..={}",
                crate::MAX_IN_FLIGHT_PER_CONNECTION
            )));
        }
        require_positive("server.maxPayloadBytes", self.server.max_payload_bytes)?;
        if self.server.max_payload_bytes > self.server.max_frame_bytes {
            return Err(ConfigError(
                "server.maxPayloadBytes cannot exceed server.maxFrameBytes".to_string(),
            ));
        }
        require_positive(
            "server.handshakeTimeoutMs",
            self.server.handshake_timeout_ms,
        )?;
        require_positive("server.shutdownGraceMs", self.server.shutdown_grace_ms)?;
        require_positive("runtime.workerThreads", self.runtime.worker_threads)?;
        require_positive("backlog.workers", self.backlog.workers)?;
        require_positive("backlog.leaseMs", self.backlog.lease_ms)?;
        require_positive("backlog.idleDelayMs", self.backlog.idle_delay_ms)?;
        require_positive("backlog.failureDelayMs", self.backlog.failure_delay_ms)?;
        let backlog_enqueue_config = self.backlog.enqueue_config()?;
        let cache_repair = resolve_retry_queue("cacheRepair", self.cache_repair)?;
        let outbox = resolve_retry_queue("outbox", self.outbox)?;
        // 在读取任何密钥之前解析并应用环境变量覆盖；outbox publisher 启用时 relay 解析会读连接串，必须排在它之前。
        // Resolved, override included, before any secret is read; an enabled outbox publisher makes the relay read a
        // connection string, so this must come first.
        let crash_diagnostics = self
            .diagnostics
            .crash
            .resolve(source)?
            .with_environment_override(crash_override)?;
        let outbox_relay = self.outbox_relay.resolve(outbox.lease_ms, &environment)?;

        let auth_token = required_environment(&environment, &self.server.auth_token_env)?;
        let storage = match self.storage {
            StorageSection::PostgresRedis {
                postgres_url_env,
                redis_url_env,
                cache_redis_url_env,
                authoritative_read_namespaces,
                shards,
                postgres_read_connections,
                receipt_retention_hours,
                operation_receipt_retention_days,
                retired_operation_retention_days,
                cache_fallback_concurrency,
                cache_fallback_timeout_ms,
                cache_operation_timeout_ms,
                postgres_connection_wait_timeout_ms,
                postgres_reconnect_cooldown_ms,
                cache_fallback_circuit_failure_threshold,
                cache_fallback_circuit_cooldown_ms,
                cache_fallback_lock_lease_ms,
                cache_fallback_lock_wait_ms,
                cache_fallback_lock_poll_ms,
                cache_ttl_ms,
                cache_ttl_jitter_ms,
                cache_negative_ttl_ms,
                cache_stale_while_revalidate_ms,
                cache_embedded_revision,
                producer_watermark_purge_enabled,
                producer_sealed_epoch_retention_secs,
                producer_watermark_enabled,
                lease_fencing_enabled,
                lease_request_purge_enabled,
                lease_request_retention_secs,
                lease_request_purge_batch_size,
                lease_request_purge_interval_secs,
            } => {
                let retention_hours_max =
                    tiangz_dbproxy_storage::MAX_RECEIPT_RETENTION.as_secs() / 3600;
                let retention_hours_min =
                    tiangz_dbproxy_storage::MIN_RECEIPT_RETENTION.as_secs() / 3600;
                if !(retention_hours_min..=retention_hours_max)
                    .contains(&u64::from(receipt_retention_hours))
                {
                    return Err(ConfigError(format!(
                        "storage.receiptRetentionHours must be between {retention_hours_min} and {retention_hours_max}"
                    )));
                }
                let operation_days_max =
                    tiangz_dbproxy_storage::MAX_OPERATION_RECEIPT_RETENTION.as_secs() / 86_400;
                let operation_days_min =
                    tiangz_dbproxy_storage::MIN_OPERATION_RECEIPT_RETENTION.as_secs() / 86_400;
                if !(operation_days_min..=operation_days_max)
                    .contains(&u64::from(operation_receipt_retention_days))
                {
                    return Err(ConfigError(format!(
                        "storage.operationReceiptRetentionDays must be between {operation_days_min} and {operation_days_max}"
                    )));
                }
                let marker_days_max =
                    tiangz_dbproxy_storage::MAX_RETIRED_OPERATION_RETENTION.as_secs() / 86_400;
                let marker_days_min =
                    tiangz_dbproxy_storage::MIN_RETIRED_OPERATION_RETENTION.as_secs() / 86_400;
                if !(marker_days_min..=marker_days_max)
                    .contains(&u64::from(retired_operation_retention_days))
                {
                    return Err(ConfigError(format!(
                        "storage.retiredOperationRetentionDays must be between {marker_days_min} and {marker_days_max}"
                    )));
                }
                if authoritative_read_namespaces.len() > 64
                    || authoritative_read_namespaces
                        .iter()
                        .any(|n| n.is_empty() || n.trim() != n || n.len() > 256)
                {
                    return Err(ConfigError("storage.authoritativeReadNamespaces requires at most 64 nonempty exact namespaces of at most 256 bytes without surrounding whitespace".into()));
                }
                if postgres_read_connections > 64 {
                    return Err(ConfigError(
                        "storage.postgresReadConnections must be between 0 and 64".into(),
                    ));
                }
                require_positive("storage.shards", shards)?;
                require_positive(
                    "storage.cacheFallbackConcurrency",
                    cache_fallback_concurrency,
                )?;
                require_positive("storage.cacheFallbackTimeoutMs", cache_fallback_timeout_ms)?;
                require_positive(
                    "storage.postgresConnectionWaitTimeoutMs",
                    postgres_connection_wait_timeout_ms,
                )?;
                require_positive(
                    "storage.postgresReconnectCooldownMs",
                    postgres_reconnect_cooldown_ms,
                )?;
                require_positive(
                    "storage.cacheOperationTimeoutMs",
                    cache_operation_timeout_ms,
                )?;
                require_positive(
                    "storage.cacheFallbackCircuitFailureThreshold",
                    cache_fallback_circuit_failure_threshold,
                )?;
                require_positive(
                    "storage.cacheFallbackCircuitCooldownMs",
                    cache_fallback_circuit_cooldown_ms,
                )?;
                require_positive(
                    "storage.cacheFallbackLockLeaseMs",
                    cache_fallback_lock_lease_ms,
                )?;
                require_positive(
                    "storage.cacheFallbackLockWaitMs",
                    cache_fallback_lock_wait_ms,
                )?;
                require_positive(
                    "storage.cacheFallbackLockPollMs",
                    cache_fallback_lock_poll_ms,
                )?;
                require_positive("storage.cacheTtlMs", cache_ttl_ms)?;
                if !(tiangz_dbproxy_storage::MIN_PRODUCER_SEALED_EPOCH_RETENTION_SECS
                    ..=tiangz_dbproxy_storage::MAX_PRODUCER_SEALED_EPOCH_RETENTION_SECS)
                    .contains(&producer_sealed_epoch_retention_secs)
                {
                    return Err(ConfigError(format!(
                        "storage.producerSealedEpochRetentionSecs must be between {} and {}",
                        tiangz_dbproxy_storage::MIN_PRODUCER_SEALED_EPOCH_RETENTION_SECS,
                        tiangz_dbproxy_storage::MAX_PRODUCER_SEALED_EPOCH_RETENTION_SECS
                    )));
                }
                if !(1..=tiangz_dbproxy_storage::MAX_LEASE_REQUEST_RETENTION_SECS)
                    .contains(&lease_request_retention_secs)
                {
                    return Err(ConfigError(format!(
                        "storage.leaseRequestRetentionSecs must be between 1 and {}",
                        tiangz_dbproxy_storage::MAX_LEASE_REQUEST_RETENTION_SECS
                    )));
                }
                if !(1..=tiangz_dbproxy_storage::MAX_LEASE_REQUEST_PURGE_BATCH_SIZE)
                    .contains(&lease_request_purge_batch_size)
                {
                    return Err(ConfigError(format!(
                        "storage.leaseRequestPurgeBatchSize must be between 1 and {}",
                        tiangz_dbproxy_storage::MAX_LEASE_REQUEST_PURGE_BATCH_SIZE
                    )));
                }
                if !(1..=tiangz_dbproxy_storage::MAX_LEASE_REQUEST_PURGE_INTERVAL_SECS)
                    .contains(&lease_request_purge_interval_secs)
                {
                    return Err(ConfigError(format!(
                        "storage.leaseRequestPurgeIntervalSecs must be between 1 and {}",
                        tiangz_dbproxy_storage::MAX_LEASE_REQUEST_PURGE_INTERVAL_SECS
                    )));
                }
                let redis_url = required_environment(&environment, &redis_url_env)?;
                let cache_redis_url = match cache_redis_url_env {
                    Some(name) => required_environment(&environment, &name)?,
                    None => redis_url.clone(),
                };
                ResolvedStorage::PostgresRedis {
                    postgres_url: required_environment(&environment, &postgres_url_env)?,
                    redis_url,
                    cache_redis_url,
                    authoritative_read_namespaces,
                    shards,
                    postgres_read_connections,
                    receipt_retention_hours,
                    operation_receipt_retention_days,
                    retired_operation_retention_days,
                    cache_fallback_concurrency,
                    cache_fallback_timeout_ms,
                    cache_operation_timeout_ms,
                    postgres_connection_wait_timeout_ms,
                    postgres_reconnect_cooldown_ms,
                    cache_fallback_circuit_failure_threshold,
                    cache_fallback_circuit_cooldown_ms,
                    cache_fallback_lock_lease_ms,
                    cache_fallback_lock_wait_ms,
                    cache_fallback_lock_poll_ms,
                    cache_ttl_ms,
                    cache_ttl_jitter_ms,
                    cache_negative_ttl_ms,
                    cache_stale_while_revalidate_ms,
                    cache_embedded_revision,
                    producer_watermark_purge_enabled,
                    producer_sealed_epoch_retention_secs,
                    producer_watermark_enabled,
                    lease_fencing_enabled,
                    lease_request_purge_enabled,
                    lease_request_retention_secs,
                    lease_request_purge_batch_size,
                    lease_request_purge_interval_secs,
                }
            }
            StorageSection::Memory {
                shards,
                producer_watermark_enabled,
                lease_fencing_enabled,
            } => {
                require_positive("storage.shards", shards)?;
                ResolvedStorage::Memory {
                    shards,
                    producer_watermark_enabled,
                    lease_fencing_enabled,
                }
            }
        };
        validate_environment_name(&self.logging.filter_env)?;
        if matches!(storage, ResolvedStorage::Memory { .. })
            && (!outbox_relay.routes.is_empty() || !outbox_relay.publishers.is_empty())
        {
            return Err(ConfigError(
                "memory backend cannot activate outbox publishers or sources".into(),
            ));
        }
        let log_filter = environment(&self.logging.filter_env)
            .filter(|value| !value.trim().is_empty())
            .unwrap_or(self.logging.default_filter);
        if log_filter.trim().is_empty() {
            return Err(ConfigError(
                "logging.defaultFilter cannot be empty".to_string(),
            ));
        }

        Ok(ResolvedDbProxyConfig {
            source: source.to_path_buf(),
            listen_addr: self.server.listen_addr,
            auth_token,
            max_frame_bytes: self.server.max_frame_bytes,
            max_payload_bytes: self.server.max_payload_bytes,
            max_connections: self.server.max_connections,
            max_in_flight_per_connection: self.server.max_in_flight_per_connection,
            handshake_timeout: Duration::from_millis(self.server.handshake_timeout_ms),
            shutdown_grace: Duration::from_millis(self.server.shutdown_grace_ms),
            runtime_worker_threads: self.runtime.worker_threads,
            storage,
            backlog_workers: self.backlog.workers,
            backlog_lease_ms: self.backlog.lease_ms,
            backlog_idle_delay: Duration::from_millis(self.backlog.idle_delay_ms),
            backlog_failure_delay: Duration::from_millis(self.backlog.failure_delay_ms),
            backlog_enqueue_ack: self.backlog.enqueue_ack.into(),
            backlog_enqueue_config,
            cache_repair,
            outbox,
            outbox_relay,
            log_filter,
            observability_listen_addr: self.observability.listen_addr,
            observability_allow_non_loopback: self.observability.allow_non_loopback,
            crash_diagnostics,
        })
    }
}

fn default_max_connections() -> usize {
    crate::DEFAULT_MAX_CONNECTIONS
}
fn default_max_in_flight_per_connection() -> usize {
    crate::DEFAULT_MAX_IN_FLIGHT_PER_CONNECTION
}

pub(crate) fn required_environment(
    environment: &impl Fn(&str) -> Option<String>,
    name: &str,
) -> Result<String, ConfigError> {
    validate_environment_name(name)?;
    environment(name)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            ConfigError(format!(
                "required environment variable {name} is missing or empty"
            ))
        })
}

pub(crate) fn validate_environment_name(name: &str) -> Result<(), ConfigError> {
    let mut characters = name.chars();
    let valid_first = characters
        .next()
        .is_some_and(|value| value == '_' || value.is_ascii_alphabetic());
    if !valid_first || !characters.all(|value| value == '_' || value.is_ascii_alphanumeric()) {
        return Err(ConfigError(
            "invalid environment variable name (expected ASCII letters, digits, and '_', starting with a letter or '_'; raw value omitted)"
                .to_string(),
        ));
    }
    Ok(())
}

fn require_positive<T>(name: &str, value: T) -> Result<(), ConfigError>
where
    T: PartialEq + From<u8>,
{
    if value == T::from(0) {
        Err(ConfigError(format!("{name} must be greater than zero")))
    } else {
        Ok(())
    }
}

const fn default_max_frame_bytes() -> usize {
    DEFAULT_MAX_FRAME_BYTES
}
const fn default_max_payload_bytes() -> usize {
    DEFAULT_MAX_PAYLOAD_BYTES
}
const fn default_handshake_timeout_ms() -> u64 {
    5_000
}
const fn default_shutdown_grace_ms() -> u64 {
    5_000
}
const fn default_postgres_read_connections() -> u8 {
    2
}
const fn default_receipt_retention_hours() -> u16 {
    (tiangz_dbproxy_storage::DEFAULT_RECEIPT_RETENTION.as_secs() / 3600) as u16
}
const fn default_operation_receipt_retention_days() -> u16 {
    (tiangz_dbproxy_storage::DEFAULT_OPERATION_RECEIPT_RETENTION.as_secs() / 86_400) as u16
}

const fn default_retired_operation_retention_days() -> u16 {
    (tiangz_dbproxy_storage::DEFAULT_RETIRED_OPERATION_RETENTION.as_secs() / 86_400) as u16
}

const fn default_producer_watermark_purge_enabled() -> bool {
    true
}

const fn default_producer_sealed_epoch_retention_secs() -> u64 {
    tiangz_dbproxy_storage::DEFAULT_PRODUCER_SEALED_EPOCH_RETENTION_SECS
}

const fn default_durable_capability_enabled() -> bool {
    true
}

const fn default_lease_request_purge_enabled() -> bool {
    true
}

const fn default_lease_request_retention_secs() -> u64 {
    tiangz_dbproxy_storage::DEFAULT_LEASE_REQUEST_RETENTION_SECS
}

const fn default_lease_request_purge_batch_size() -> u64 {
    tiangz_dbproxy_storage::DEFAULT_LEASE_REQUEST_PURGE_BATCH_SIZE
}

const fn default_lease_request_purge_interval_secs() -> u64 {
    tiangz_dbproxy_storage::DEFAULT_LEASE_REQUEST_PURGE_INTERVAL_SECS
}

const fn default_storage_shards() -> usize {
    4
}
const fn default_cache_fallback_concurrency() -> usize {
    DEFAULT_CACHE_FALLBACK_CONCURRENCY
}
const fn default_postgres_connection_wait_timeout_ms() -> u64 {
    DEFAULT_POSTGRES_CONNECTION_WAIT_TIMEOUT_MS
}
const fn default_postgres_reconnect_cooldown_ms() -> u64 {
    DEFAULT_POSTGRES_RECONNECT_COOLDOWN_MS
}
const fn default_cache_operation_timeout_ms() -> u64 {
    DEFAULT_CACHE_OPERATION_TIMEOUT_MS
}
const fn default_cache_fallback_timeout_ms() -> u64 {
    DEFAULT_CACHE_FALLBACK_TIMEOUT_MS
}
const fn default_cache_fallback_circuit_failure_threshold() -> u32 {
    DEFAULT_CACHE_FALLBACK_CIRCUIT_FAILURE_THRESHOLD
}
const fn default_cache_fallback_circuit_cooldown_ms() -> u64 {
    DEFAULT_CACHE_FALLBACK_CIRCUIT_COOLDOWN_MS
}
const fn default_cache_fallback_lock_lease_ms() -> u64 {
    DEFAULT_CACHE_FALLBACK_LOCK_LEASE_MS
}
const fn default_cache_fallback_lock_wait_ms() -> u64 {
    DEFAULT_CACHE_FALLBACK_LOCK_WAIT_MS
}
const fn default_cache_fallback_lock_poll_ms() -> u64 {
    DEFAULT_CACHE_FALLBACK_LOCK_POLL_MS
}
const fn default_cache_ttl_ms() -> u64 {
    DEFAULT_CACHE_TTL_MS
}
const fn default_cache_ttl_jitter_ms() -> u64 {
    DEFAULT_CACHE_TTL_JITTER_MS
}
const fn default_cache_negative_ttl_ms() -> u64 {
    DEFAULT_CACHE_NEGATIVE_TTL_MS
}
const fn default_cache_stale_while_revalidate_ms() -> u64 {
    DEFAULT_CACHE_STALE_WHILE_REVALIDATE_MS
}
const fn default_retry_queue_workers() -> usize {
    1
}
const fn default_retry_queue_lease_ms() -> u64 {
    30_000
}
const fn default_retry_queue_idle_delay_ms() -> u64 {
    250
}
const fn default_retry_queue_base_delay_ms() -> u64 {
    1_000
}
const fn default_retry_queue_max_delay_ms() -> u64 {
    60_000
}
const fn default_retry_queue_max_attempts() -> u32 {
    20
}

fn resolve_retry_queue(
    name: &str,
    queue: RetryQueueSection,
) -> Result<ResolvedRetryQueue, ConfigError> {
    require_positive(&format!("{name}.workers"), queue.workers)?;
    require_positive(&format!("{name}.leaseMs"), queue.lease_ms)?;
    require_positive(&format!("{name}.idleDelayMs"), queue.idle_delay_ms)?;
    require_positive(
        &format!("{name}.baseRetryDelayMs"),
        queue.base_retry_delay_ms,
    )?;
    require_positive(&format!("{name}.maxRetryDelayMs"), queue.max_retry_delay_ms)?;
    require_positive(&format!("{name}.maxAttempts"), queue.max_attempts)?;
    if queue.max_retry_delay_ms < queue.base_retry_delay_ms {
        return Err(ConfigError(format!(
            "{name}.maxRetryDelayMs cannot be less than {name}.baseRetryDelayMs"
        )));
    }
    Ok(ResolvedRetryQueue {
        workers: queue.workers,
        lease_ms: queue.lease_ms,
        idle_delay: Duration::from_millis(queue.idle_delay_ms),
        base_retry_delay_ms: queue.base_retry_delay_ms,
        max_retry_delay_ms: queue.max_retry_delay_ms,
        max_attempts: queue.max_attempts,
    })
}
fn default_runtime_worker_threads() -> usize {
    std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
}
const fn default_backlog_workers() -> usize {
    1
}
const fn default_backlog_lease_ms() -> u64 {
    30_000
}
const fn default_backlog_idle_delay_ms() -> u64 {
    20
}
const fn default_backlog_failure_delay_ms() -> u64 {
    1_000
}
fn default_log_filter_env() -> String {
    "RUST_LOG".to_string()
}
fn default_log_filter() -> String {
    "info".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::HashMap,
        time::{SystemTime, UNIX_EPOCH},
    };

    fn write_config(content: &str) -> PathBuf {
        // Windows 时钟可能让并行测试取得相同时间戳，不能单独用时间作为文件身份。
        // Parallel tests can observe identical Windows timestamps; add process-local identity.
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let sequence = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = env::temp_dir().join(format!(
            "tiangz-dbproxy-config-{}-{suffix}-{sequence}.json",
            std::process::id()
        ));
        fs::write(&path, content).unwrap();
        path
    }

    #[test]
    fn connection_limit_defaults_and_rejects_invalid_values_before_secrets() {
        for (limit, expected) in [
            (None, Some(crate::DEFAULT_MAX_CONNECTIONS)),
            (Some(7), Some(7)),
            (Some(0), None),
            (Some(usize::MAX), None),
        ] {
            let mut value = serde_json::json!({"configVersion":1,"server":{"listenAddr":"127.0.0.1:0","authTokenEnv":"AUTH"},"storage":{"backend":"memory","shards":1}});
            if let Some(limit) = limit {
                value["server"]["maxConnections"] = limit.into();
            }
            let path = write_config(&value.to_string());
            let result = load_config_with(&path, |_| {
                assert!(
                    expected.is_some(),
                    "invalid limit must fail before reading secrets"
                );
                Some("0123456789abcdef".into())
            });
            fs::remove_file(path).unwrap();
            if let Some(expected) = expected {
                assert_eq!(result.unwrap().max_connections, expected);
            } else {
                assert!(result.unwrap_err().to_string().contains("maxConnections"));
            }
        }
    }

    #[test]
    fn in_flight_limit_defaults_and_rejects_invalid_values_before_secrets() {
        for (limit, expected) in [
            (None, Some(crate::DEFAULT_MAX_IN_FLIGHT_PER_CONNECTION)),
            (Some(1), Some(1)),
            (
                Some(crate::MAX_IN_FLIGHT_PER_CONNECTION),
                Some(crate::MAX_IN_FLIGHT_PER_CONNECTION),
            ),
            (Some(0), None),
            (Some(crate::MAX_IN_FLIGHT_PER_CONNECTION + 1), None),
        ] {
            let mut value = serde_json::json!({"configVersion":1,"server":{"listenAddr":"127.0.0.1:0","authTokenEnv":"AUTH"},"storage":{"backend":"memory","shards":1}});
            if let Some(limit) = limit {
                value["server"]["maxInFlightPerConnection"] = limit.into();
            }
            let path = write_config(&value.to_string());
            let result = load_config_with(&path, |_| {
                assert!(
                    expected.is_some(),
                    "invalid limit must fail before reading secrets"
                );
                Some("0123456789abcdef".into())
            });
            fs::remove_file(path).unwrap();
            if let Some(expected) = expected {
                assert_eq!(result.unwrap().max_in_flight_per_connection, expected);
            } else {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("maxInFlightPerConnection")
                );
            }
        }
    }

    #[test]
    fn crash_diagnostics_default_off_and_resolve_relative_to_the_config_file() {
        let base = serde_json::json!({"configVersion":1,"server":{"listenAddr":"127.0.0.1:0","authTokenEnv":"AUTH"},"storage":{"backend":"memory","shards":1}});
        let path = write_config(&base.to_string());
        let config = load_config_with(&path, |_| Some("0123456789abcdef".into())).unwrap();
        fs::remove_file(&path).unwrap();
        assert!(!config.crash_diagnostics.enabled);
        assert_eq!(
            config.crash_diagnostics.directory,
            path.parent().unwrap().join("logs/crash")
        );

        let mut value = base.clone();
        value["diagnostics"] = serde_json::json!({"crash":{"enabled":true,"directory":"crash-out","recentLogLines":5,"miniDump":true,"maxReports":2,"maxDumps":1}});
        let path = write_config(&value.to_string());
        let config = load_config_with(&path, |_| Some("0123456789abcdef".into())).unwrap();
        fs::remove_file(&path).unwrap();
        let crash = &config.crash_diagnostics;
        assert!(crash.enabled && crash.mini_dump && !crash.core_dump);
        assert_eq!(crash.directory, path.parent().unwrap().join("crash-out"));
        assert_eq!(
            (crash.recent_log_lines, crash.max_reports, crash.max_dumps),
            (5, 2, 1)
        );

        for invalid in [
            serde_json::json!({"crash":{"recentLogLines":2001}}),
            serde_json::json!({"crash":{"maxReports":0}}),
            serde_json::json!({"crash":{"unknownField":true}}),
            serde_json::json!({"unknownSection":{}}),
        ] {
            let mut value = base.clone();
            value["diagnostics"] = invalid.clone();
            let path = write_config(&value.to_string());
            let result = load_config_with(&path, |_| {
                panic!("invalid diagnostics must fail before reading secrets")
            });
            fs::remove_file(path).unwrap();
            assert!(result.is_err(), "{invalid}");
        }
    }

    #[test]
    fn crash_diagnostics_override_applies_and_bad_values_fail_before_secrets() {
        let base = serde_json::json!({"configVersion":1,"server":{"listenAddr":"127.0.0.1:0","authTokenEnv":"AUTH"},"storage":{"backend":"memory","shards":1}});
        let path = write_config(&base.to_string());
        let forced =
            load_config_with_crash_override(&path, |_| Some("0123456789abcdef".into()), Some("on"))
                .unwrap();
        let rejected = load_config_with_crash_override(
            &path,
            |_| panic!("a bad crash override must fail before reading secrets"),
            Some("enabled"),
        );
        fs::remove_file(&path).unwrap();
        assert!(forced.crash_diagnostics.enabled);
        assert_eq!(forced.crash_diagnostics.environment_override, Some(true));
        let error = rejected.unwrap_err().to_string();
        assert!(
            error.contains(crate::crash_diagnostics::CRASH_DIAGNOSTICS_ENV),
            "{error}"
        );

        // 启用 outbox publisher 时 relay 解析会读连接串；错误的开关取值必须在那之前报出。
        // With an enabled outbox publisher the relay reads a connection string; a bad switch must fail before that.
        let mut with_publisher = serde_json::json!({"configVersion":1,"server":{"listenAddr":"127.0.0.1:0","authTokenEnv":"AUTH"},"storage":{"backend":"postgresRedis","postgresUrlEnv":"PG","redisUrlEnv":"REDIS"}});
        with_publisher["outboxRelay"] = serde_json::json!({
            "defaultPublisher": "events-redis-v1",
            "publishers": [{"id": "events-redis-v1", "backend": "redisStream", "connectionEnv": "EVENTS_REDIS_URL"}],
            "sources": [{"producer": "game", "version": 1, "destination": "game.events"}]
        });
        let path = write_config(&with_publisher.to_string());
        let publisher_reads = std::cell::Cell::new(0);
        let accepted = load_config_with_crash_override(
            &path,
            |name| {
                if name == "EVENTS_REDIS_URL" {
                    publisher_reads.set(publisher_reads.get() + 1);
                }
                Some(match name {
                    "AUTH" => "0123456789abcdef".into(),
                    "PG" => "postgres://user:secret@localhost/db".into(),
                    _ => "redis://:secret@localhost/3".into(),
                })
            },
            Some("off"),
        );
        let rejected = load_config_with_crash_override(
            &path,
            |name| panic!("a bad crash override must fail before reading {name}"),
            Some("enabled"),
        );
        fs::remove_file(&path).unwrap();
        // 前提：这份配置确实会读 publisher 的连接串。 / Precondition: this config really reads the publisher secret.
        assert_eq!(accepted.unwrap().outbox_relay.publishers.len(), 1);
        assert_eq!(publisher_reads.get(), 1);
        let error = rejected.unwrap_err().to_string();
        assert!(
            error.contains(crate::crash_diagnostics::CRASH_DIAGNOSTICS_ENV),
            "{error}"
        );
    }

    #[test]
    fn observability_binding_policy_is_checked_before_secrets_or_connections() {
        for (address, opt_in, allowed) in [
            ("127.0.0.1:9090", false, true),
            ("[::1]:9090", false, true),
            ("[::ffff:127.0.0.1]:9090", false, true),
            ("0.0.0.0:9090", false, false),
            ("[::]:9090", false, false),
            ("10.1.2.3:9090", false, false),
            ("0.0.0.0:9090", true, true),
            ("[::]:9090", true, true),
            ("10.1.2.3:9090", true, true),
            ("[fd00::1]:9090", true, true),
            ("8.8.8.8:9090", true, false),
            ("224.0.0.1:9090", true, false),
            ("[::ffff:8.8.8.8]:9090", true, false),
            ("[2606:4700::1111]:9090", true, false),
        ] {
            let value = serde_json::json!({"configVersion":1,"server":{"listenAddr":"127.0.0.1:0","authTokenEnv":"AUTH"},"storage":{"backend":"memory","shards":1},"observability":{"listenAddr":address,"allowNonLoopback":opt_in}});
            let path = write_config(&value.to_string());
            let result = load_config_with(&path, |_| {
                assert!(allowed, "unsafe binding must fail before reading secrets");
                Some("0123456789abcdef".into())
            });
            fs::remove_file(path).unwrap();
            assert_eq!(
                result.is_ok(),
                allowed,
                "{address}, opt_in={opt_in}: {result:?}"
            );
        }
    }

    #[test]
    fn loads_strict_config_and_resolves_secret_references() {
        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "runtime": { "workerThreads": 4 },
          "storage": { "backend": "postgresRedis", "postgresUrlEnv": "PG", "redisUrlEnv": "REDIS" }
        }"#,
        );
        let values = HashMap::from([
            ("AUTH", "0123456789abcdef"),
            ("PG", "postgres://secret"),
            ("REDIS", "redis://secret"),
        ]);
        let config =
            load_config_with(&path, |name| values.get(name).map(ToString::to_string)).unwrap();
        fs::remove_file(path).unwrap();
        assert_eq!(config.storage.shards(), 4);
        assert_eq!(config.runtime_worker_threads, 4);
        assert_eq!(config.max_payload_bytes, DEFAULT_MAX_PAYLOAD_BYTES);
        assert_eq!(config.backlog_workers, 1);
        assert_eq!(
            config.backlog_enqueue_ack,
            tiangz_dbproxy_storage::EnqueueAck::Aof
        );
        assert_eq!(config.cache_repair.workers, 1);
        assert_eq!(config.cache_repair.lease_ms, 30_000);
        assert_eq!(config.cache_repair.max_attempts, 20);
        assert_eq!(config.outbox.workers, 1);
        assert_eq!(config.outbox.max_attempts, 20);
        assert_eq!(config.log_filter, "info");
        match &config.storage {
            ResolvedStorage::PostgresRedis {
                redis_url,
                cache_redis_url,
                cache_fallback_concurrency,
                cache_fallback_timeout_ms,
                cache_operation_timeout_ms,
                cache_fallback_circuit_failure_threshold,
                cache_fallback_circuit_cooldown_ms,
                cache_fallback_lock_lease_ms,
                cache_fallback_lock_wait_ms,
                cache_fallback_lock_poll_ms,
                cache_ttl_ms,
                cache_ttl_jitter_ms,
                cache_negative_ttl_ms,
                cache_stale_while_revalidate_ms,
                cache_embedded_revision,
                ..
            } => {
                assert_eq!(cache_redis_url, redis_url);
                assert_eq!(
                    *cache_operation_timeout_ms,
                    DEFAULT_CACHE_OPERATION_TIMEOUT_MS
                );
                assert_eq!(
                    *cache_fallback_concurrency,
                    DEFAULT_CACHE_FALLBACK_CONCURRENCY
                );
                assert_eq!(
                    *cache_fallback_timeout_ms,
                    DEFAULT_CACHE_FALLBACK_TIMEOUT_MS
                );
                assert_eq!(
                    *cache_fallback_circuit_failure_threshold,
                    DEFAULT_CACHE_FALLBACK_CIRCUIT_FAILURE_THRESHOLD
                );
                assert_eq!(
                    *cache_fallback_circuit_cooldown_ms,
                    DEFAULT_CACHE_FALLBACK_CIRCUIT_COOLDOWN_MS
                );
                assert_eq!(
                    *cache_fallback_lock_lease_ms,
                    DEFAULT_CACHE_FALLBACK_LOCK_LEASE_MS
                );
                assert_eq!(
                    *cache_fallback_lock_wait_ms,
                    DEFAULT_CACHE_FALLBACK_LOCK_WAIT_MS
                );
                assert_eq!(
                    *cache_fallback_lock_poll_ms,
                    DEFAULT_CACHE_FALLBACK_LOCK_POLL_MS
                );
                assert_eq!(*cache_ttl_ms, DEFAULT_CACHE_TTL_MS);
                assert_eq!(*cache_ttl_jitter_ms, DEFAULT_CACHE_TTL_JITTER_MS);
                assert_eq!(*cache_negative_ttl_ms, DEFAULT_CACHE_NEGATIVE_TTL_MS);
                assert_eq!(
                    *cache_stale_while_revalidate_ms,
                    DEFAULT_CACHE_STALE_WHILE_REVALIDATE_MS
                );
                assert!(!*cache_embedded_revision);
            }
            ResolvedStorage::Memory { .. } => panic!("expected postgresRedis storage"),
        }
        let debug = format!("{config:?}");
        assert!(!debug.contains("postgres://secret"));
        assert!(!debug.contains("0123456789abcdef"));
    }

    #[test]
    fn cache_denial_namespaces_are_optional_and_validated() {
        for (names, valid) in [
            (serde_json::json!([]), true),
            (serde_json::json!(["player", "slg.demo.player.v1"]), true),
            (serde_json::json!([""]), false),
            (serde_json::json!([" player"]), false),
            (serde_json::json!(["x".repeat(257)]), false),
            (serde_json::json!(vec!["x"; 65]), false),
        ] {
            let value = serde_json::json!({"configVersion":1,"server":{"listenAddr":"127.0.0.1:0","authTokenEnv":"AUTH"},
                "storage":{"backend":"postgresRedis","postgresUrlEnv":"PG","redisUrlEnv":"REDIS","authoritativeReadNamespaces":names}});
            let path = write_config(&value.to_string());
            let result = load_config_with(&path, |name| {
                Some(
                    match name {
                        "PG" => "postgres://local",
                        "REDIS" => "redis://local",
                        _ => "0123456789abcdef",
                    }
                    .to_string(),
                )
            });
            fs::remove_file(path).unwrap();
            assert_eq!(result.is_ok(), valid);
            if valid {
                let ResolvedStorage::PostgresRedis {
                    authoritative_read_namespaces,
                    ..
                } = result.unwrap().storage
                else {
                    panic!("wrong backend")
                };
                assert_eq!(serde_json::json!(authoritative_read_namespaces), names);
            }
        }
    }

    #[test]
    fn resolves_an_independent_snapshot_cache_redis() {
        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "storage": {
            "backend": "postgresRedis",
            "postgresUrlEnv": "PG",
            "redisUrlEnv": "REDIS",
            "cacheRedisUrlEnv": "CACHE_REDIS"
          }
        }"#,
        );
        let values = HashMap::from([
            ("AUTH", "0123456789abcdef"),
            ("PG", "postgres://secret"),
            ("REDIS", "redis://durable"),
            ("CACHE_REDIS", "redis://cache"),
        ]);
        let config =
            load_config_with(&path, |name| values.get(name).map(ToString::to_string)).unwrap();
        fs::remove_file(path).unwrap();

        match config.storage {
            ResolvedStorage::PostgresRedis {
                redis_url,
                cache_redis_url,
                ..
            } => {
                assert_eq!(redis_url, "redis://durable");
                assert_eq!(cache_redis_url, "redis://cache");
            }
            ResolvedStorage::Memory { .. } => panic!("expected postgresRedis storage"),
        }
    }

    #[test]
    fn rejects_unknown_fields_and_missing_secrets() {
        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH", "typo": 1 },
          "storage": { "backend": "postgresRedis", "postgresUrlEnv": "PG", "redisUrlEnv": "REDIS" }
        }"#,
        );
        let error = load_config_with(&path, |_| None).unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(error.to_string().contains("unknown field"));

        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "storage": { "backend": "postgresRedis", "postgresUrlEnv": "PG", "redisUrlEnv": "REDIS" }
        }"#,
        );
        let error = load_config_with(&path, |_| None).unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(error.to_string().contains("AUTH"));
    }

    #[test]
    fn rejects_an_unknown_config_version_before_resolving_secrets() {
        let path = write_config(
            r#"{
          "configVersion": 2,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "storage": { "backend": "postgresRedis", "postgresUrlEnv": "PG", "redisUrlEnv": "REDIS" }
        }"#,
        );
        let error = load_config_with(&path, |_| None).unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(error.to_string().contains("configVersion: 2"));
    }

    #[test]
    fn memory_backend_does_not_require_database_secrets() {
        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "runtime": { "workerThreads": 4 },
          "storage": { "backend": "memory", "shards": 8 }
        }"#,
        );
        let config = load_config_with(&path, |name| {
            (name == "AUTH").then(|| "memory-test-token".to_string())
        })
        .unwrap();
        fs::remove_file(path).unwrap();
        assert_eq!(config.runtime_worker_threads, 4);
        assert_eq!(config.storage.name(), "memory");
        assert_eq!(config.storage.shards(), 8);
    }

    #[test]
    fn enqueue_ack_is_a_deployment_choice_and_rejects_unknown_levels() {
        let config = |ack: &str| {
            let path = write_config(&format!(
                r#"{{
          "configVersion": 1,
          "server": {{ "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" }},
          "storage": {{ "backend": "memory" }},
          "backlog": {{ "enqueueAck": {ack} }}
        }}"#
            ));
            let result = load_config_with(&path, |name| {
                (name == "AUTH").then(|| "memory-test-token".to_string())
            });
            fs::remove_file(path).unwrap();
            result
        };
        assert_eq!(
            config(r#""memory""#).unwrap().backlog_enqueue_ack,
            tiangz_dbproxy_storage::EnqueueAck::Memory
        );
        assert_eq!(
            config(r#""aof""#).unwrap().backlog_enqueue_ack,
            tiangz_dbproxy_storage::EnqueueAck::Aof
        );
        assert!(config(r#""none""#).is_err());
        assert!(config(r#""AOF""#).is_err());
    }

    #[test]
    fn rejects_payload_limit_above_frame_limit() {
        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": {
            "listenAddr": "127.0.0.1:7800",
            "authTokenEnv": "AUTH",
            "maxFrameBytes": 1024,
            "maxPayloadBytes": 2048
          },
          "storage": { "backend": "memory" }
        }"#,
        );
        let error = load_config_with(&path, |name| {
            (name == "AUTH").then(|| "memory-test-token".to_string())
        })
        .unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(
            error
                .to_string()
                .contains("server.maxPayloadBytes cannot exceed server.maxFrameBytes"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn rejects_invalid_cache_fallback_limits() {
        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "storage": {
            "backend": "postgresRedis",
            "postgresUrlEnv": "PG",
            "redisUrlEnv": "REDIS",
            "cacheFallbackConcurrency": 0,
            "cacheFallbackTimeoutMs": 2000
          }
        }"#,
        );
        let error = load_config_with(&path, |_| Some("unused".to_string())).unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(
            error
                .to_string()
                .contains("storage.cacheFallbackConcurrency must be greater than zero"),
            "unexpected error: {error}"
        );

        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "storage": {
            "backend": "postgresRedis",
            "postgresUrlEnv": "PG",
            "redisUrlEnv": "REDIS",
            "cacheFallbackConcurrency": 16,
            "cacheFallbackTimeoutMs": 0
          }
        }"#,
        );
        let error = load_config_with(&path, |_| Some("unused".to_string())).unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(
            error
                .to_string()
                .contains("storage.cacheFallbackTimeoutMs must be greater than zero"),
            "unexpected error: {error}"
        );

        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "storage": {
            "backend": "postgresRedis",
            "postgresUrlEnv": "PG",
            "redisUrlEnv": "REDIS",
            "cacheFallbackCircuitFailureThreshold": 0,
            "cacheFallbackCircuitCooldownMs": 5000
          }
        }"#,
        );
        let error = load_config_with(&path, |_| Some("unused".to_string())).unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(
            error
                .to_string()
                .contains("storage.cacheFallbackCircuitFailureThreshold must be greater than zero")
        );

        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "storage": {
            "backend": "postgresRedis",
            "postgresUrlEnv": "PG",
            "redisUrlEnv": "REDIS",
            "cacheFallbackCircuitFailureThreshold": 5,
            "cacheFallbackCircuitCooldownMs": 0
          }
        }"#,
        );
        let error = load_config_with(&path, |_| Some("unused".to_string())).unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(
            error
                .to_string()
                .contains("storage.cacheFallbackCircuitCooldownMs must be greater than zero")
        );

        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "storage": {
            "backend": "postgresRedis",
            "postgresUrlEnv": "PG",
            "redisUrlEnv": "REDIS",
            "cacheFallbackLockLeaseMs": 0,
            "cacheFallbackLockWaitMs": 1000,
            "cacheFallbackLockPollMs": 25
          }
        }"#,
        );
        let error = load_config_with(&path, |_| Some("unused".to_string())).unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(
            error
                .to_string()
                .contains("storage.cacheFallbackLockLeaseMs must be greater than zero")
        );

        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "storage": {
            "backend": "postgresRedis",
            "postgresUrlEnv": "PG",
            "redisUrlEnv": "REDIS",
            "cacheFallbackLockLeaseMs": 3000,
            "cacheFallbackLockWaitMs": 0,
            "cacheFallbackLockPollMs": 25
          }
        }"#,
        );
        let error = load_config_with(&path, |_| Some("unused".to_string())).unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(
            error
                .to_string()
                .contains("storage.cacheFallbackLockWaitMs must be greater than zero")
        );

        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "storage": {
            "backend": "postgresRedis",
            "postgresUrlEnv": "PG",
            "redisUrlEnv": "REDIS",
            "cacheFallbackLockLeaseMs": 3000,
            "cacheFallbackLockWaitMs": 1000,
            "cacheFallbackLockPollMs": 0
          }
        }"#,
        );
        let error = load_config_with(&path, |_| Some("unused".to_string())).unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(
            error
                .to_string()
                .contains("storage.cacheFallbackLockPollMs must be greater than zero")
        );

        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "storage": {
            "backend": "postgresRedis",
            "postgresUrlEnv": "PG",
            "redisUrlEnv": "REDIS",
            "cacheTtlMs": 0
          }
        }"#,
        );
        let error = load_config_with(&path, |_| Some("unused".to_string())).unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(
            error
                .to_string()
                .contains("storage.cacheTtlMs must be greater than zero")
        );

        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "storage": {
            "backend": "postgresRedis",
            "postgresUrlEnv": "PG",
            "redisUrlEnv": "REDIS",
            "cacheTtlMs": 1000,
            "cacheTtlJitterMs": 0,
            "cacheNegativeTtlMs": 0,
            "cacheStaleWhileRevalidateMs": 0,
            "cacheEmbeddedRevision": true
          }
        }"#,
        );
        let config = load_config_with(&path, |_| Some("unused".to_string())).unwrap();
        fs::remove_file(path).unwrap();
        match config.storage {
            ResolvedStorage::PostgresRedis {
                cache_ttl_jitter_ms,
                cache_negative_ttl_ms,
                cache_stale_while_revalidate_ms,
                cache_embedded_revision,
                ..
            } => {
                assert_eq!(cache_ttl_jitter_ms, 0);
                assert_eq!(cache_negative_ttl_ms, 0);
                assert_eq!(cache_stale_while_revalidate_ms, 0);
                assert!(cache_embedded_revision);
            }
            ResolvedStorage::Memory { .. } => panic!("expected postgresRedis storage"),
        }
    }

    #[test]
    fn cache_operation_budget_is_independent_and_rejects_zero() {
        for millis in [0, 75] {
            let path = write_config(&format!(
                r#"{{
                "configVersion":1,
                "server":{{"listenAddr":"127.0.0.1:7800","authTokenEnv":"AUTH"}},
                "storage":{{"backend":"postgresRedis","postgresUrlEnv":"PG","redisUrlEnv":"REDIS",
                    "cacheOperationTimeoutMs":{millis},"cacheFallbackTimeoutMs":4321}}
            }}"#
            ));
            let result = load_config_with(&path, |_| Some("0123456789abcdef".into()));
            fs::remove_file(path).unwrap();
            if millis == 0 {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("storage.cacheOperationTimeoutMs must be greater than zero")
                );
            } else {
                let ResolvedStorage::PostgresRedis {
                    cache_operation_timeout_ms,
                    cache_fallback_timeout_ms,
                    ..
                } = result.unwrap().storage
                else {
                    panic!("wrong backend")
                };
                assert_eq!(cache_operation_timeout_ms, 75);
                assert_eq!(cache_fallback_timeout_ms, 4321);
            }
        }
    }

    #[test]
    fn postgres_request_budgets_have_defaults_and_validate_independent_overrides() {
        for (extra, expected) in [
            ("", Some((2000, 500))),
            (
                ",\"postgresConnectionWaitTimeoutMs\":75,\"postgresReconnectCooldownMs\":125",
                Some((75, 125)),
            ),
            (",\"postgresConnectionWaitTimeoutMs\":0", None),
            (",\"postgresReconnectCooldownMs\":0", None),
        ] {
            let path = write_config(&format!(
                r#"{{"configVersion":1,
                "server":{{"listenAddr":"127.0.0.1:7800","authTokenEnv":"AUTH"}},
                "storage":{{"backend":"postgresRedis","postgresUrlEnv":"PG","redisUrlEnv":"REDIS",
                    "cacheOperationTimeoutMs":20,"cacheFallbackTimeoutMs":4321{extra}}}}}"#
            ));
            let result = load_config_with(&path, |_| Some("0123456789abcdef".into()));
            fs::remove_file(path).unwrap();
            if let Some((queue, cooldown)) = expected {
                let ResolvedStorage::PostgresRedis {
                    postgres_connection_wait_timeout_ms,
                    postgres_reconnect_cooldown_ms,
                    cache_operation_timeout_ms,
                    cache_fallback_timeout_ms,
                    ..
                } = result.unwrap().storage
                else {
                    panic!("wrong backend")
                };
                assert_eq!(
                    (
                        postgres_connection_wait_timeout_ms,
                        postgres_reconnect_cooldown_ms
                    ),
                    (queue, cooldown)
                );
                assert_eq!(
                    (cache_operation_timeout_ms, cache_fallback_timeout_ms),
                    (20, 4321)
                );
            } else {
                let error = result.unwrap_err().to_string();
                assert!(
                    error.contains("storage.postgres")
                        && error.contains("must be greater than zero"),
                    "{error}"
                );
            }
        }
    }

    #[test]
    fn read_connections_default_override_and_bound() {
        for (extra, expected) in [
            ("", Some(2)),
            (",\"postgresReadConnections\":0", Some(0)),
            (",\"postgresReadConnections\":4", Some(4)),
            (",\"postgresReadConnections\":65", None),
        ] {
            let path = write_config(&format!(
                r#"{{"configVersion":1,"server":{{"listenAddr":"127.0.0.1:7800","authTokenEnv":"AUTH"}},"storage":{{"backend":"postgresRedis","postgresUrlEnv":"PG","redisUrlEnv":"REDIS"{extra}}}}}"#
            ));
            let result = load_config_with(&path, |_| Some("0123456789abcdef".into()));
            fs::remove_file(path).unwrap();
            if let Some(expected) = expected {
                let ResolvedStorage::PostgresRedis {
                    postgres_read_connections,
                    ..
                } = result.unwrap().storage
                else {
                    panic!("wrong backend")
                };
                assert_eq!(postgres_read_connections, expected);
            } else {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("postgresReadConnections")
                );
            }
        }
    }

    #[test]
    fn receipt_retention_default_override_and_bounds() {
        for (extra, expected) in [
            ("", Some(24)),
            (",\"receiptRetentionHours\":1", Some(1)),
            (",\"receiptRetentionHours\":168", Some(168)),
            (",\"receiptRetentionHours\":8760", Some(8760)),
            (",\"receiptRetentionHours\":0", None),
            (",\"receiptRetentionHours\":8761", None),
        ] {
            let path = write_config(&format!(
                r#"{{"configVersion":1,"server":{{"listenAddr":"127.0.0.1:7800","authTokenEnv":"AUTH"}},"storage":{{"backend":"postgresRedis","postgresUrlEnv":"PG","redisUrlEnv":"REDIS"{extra}}}}}"#
            ));
            let result = load_config_with(&path, |_| Some("0123456789abcdef".into()));
            fs::remove_file(path).unwrap();
            if let Some(expected) = expected {
                let storage = result.unwrap().storage;
                assert_eq!(
                    storage.receipt_retention(),
                    Some(std::time::Duration::from_secs(expected * 3600))
                );
            } else {
                let error = result.unwrap_err().to_string();
                assert!(
                    error.contains("storage.receiptRetentionHours must be between 1 and 8760"),
                    "{error}"
                );
            }
        }
        let memory = write_config(
            r#"{"configVersion":1,"server":{"listenAddr":"127.0.0.1:7800","authTokenEnv":"AUTH"},"storage":{"backend":"memory","shards":1}}"#,
        );
        let result = load_config_with(&memory, |_| Some("0123456789abcdef".into()));
        fs::remove_file(memory).unwrap();
        assert_eq!(result.unwrap().storage.receipt_retention(), None);
    }

    #[test]
    fn operation_receipt_retention_default_override_and_bounds() {
        for (extra, expected) in [
            ("", Some(30)),
            (",\"operationReceiptRetentionDays\":1", Some(1)),
            (",\"operationReceiptRetentionDays\":90", Some(90)),
            (",\"operationReceiptRetentionDays\":3650", Some(3650)),
            (",\"operationReceiptRetentionDays\":0", None),
            (",\"operationReceiptRetentionDays\":3651", None),
        ] {
            let path = write_config(&format!(
                r#"{{"configVersion":1,"server":{{"listenAddr":"127.0.0.1:7800","authTokenEnv":"AUTH"}},"storage":{{"backend":"postgresRedis","postgresUrlEnv":"PG","redisUrlEnv":"REDIS"{extra}}}}}"#
            ));
            let result = load_config_with(&path, |_| Some("0123456789abcdef".into()));
            fs::remove_file(path).unwrap();
            if let Some(expected) = expected {
                let storage = result.unwrap().storage;
                assert_eq!(
                    storage.operation_receipt_retention(),
                    Some(std::time::Duration::from_secs(expected * 86_400))
                );
            } else {
                let error = result.unwrap_err().to_string();
                assert!(
                    error.contains(
                        "storage.operationReceiptRetentionDays must be between 1 and 3650"
                    ),
                    "{error}"
                );
            }
        }
        let memory = write_config(
            r#"{"configVersion":1,"server":{"listenAddr":"127.0.0.1:7800","authTokenEnv":"AUTH"},"storage":{"backend":"memory","shards":1}}"#,
        );
        let result = load_config_with(&memory, |_| Some("0123456789abcdef".into()));
        fs::remove_file(memory).unwrap();
        assert_eq!(result.unwrap().storage.operation_receipt_retention(), None);
    }

    #[test]
    fn retired_operation_retention_default_override_and_bounds() {
        for (extra, expected) in [
            ("", Some(7)),
            (",\"retiredOperationRetentionDays\":1", Some(1)),
            (",\"retiredOperationRetentionDays\":3650", Some(3650)),
            (",\"retiredOperationRetentionDays\":0", None),
            (",\"retiredOperationRetentionDays\":3651", None),
        ] {
            let path = write_config(&format!(
                r#"{{"configVersion":1,"server":{{"listenAddr":"127.0.0.1:7800","authTokenEnv":"AUTH"}},"storage":{{"backend":"postgresRedis","postgresUrlEnv":"PG","redisUrlEnv":"REDIS"{extra}}}}}"#
            ));
            let result = load_config_with(&path, |_| Some("0123456789abcdef".into()));
            fs::remove_file(path).unwrap();
            if let Some(expected) = expected {
                assert_eq!(
                    result.unwrap().storage.retired_operation_retention(),
                    Some(std::time::Duration::from_secs(expected * 86_400))
                );
            } else {
                let error = result.unwrap_err().to_string();
                assert!(
                    error.contains(
                        "storage.retiredOperationRetentionDays must be between 1 and 3650"
                    ),
                    "{error}"
                );
            }
        }
        let memory = write_config(
            r#"{"configVersion":1,"server":{"listenAddr":"127.0.0.1:7800","authTokenEnv":"AUTH"},"storage":{"backend":"memory","shards":1}}"#,
        );
        let result = load_config_with(&memory, |_| Some("0123456789abcdef".into()));
        fs::remove_file(memory).unwrap();
        assert_eq!(result.unwrap().storage.retired_operation_retention(), None);
    }

    #[test]
    fn rejects_invalid_durable_queue_retry_policy() {
        let path = write_config(
            r#"{
          "configVersion": 1,
          "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
          "storage": { "backend": "memory" },
          "cacheRepair": { "baseRetryDelayMs": 2000, "maxRetryDelayMs": 1000 }
        }"#,
        );
        let error = load_config_with(&path, |name| {
            (name == "AUTH").then(|| "memory-test-token".to_string())
        })
        .unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(
            error.to_string().contains(
                "cacheRepair.maxRetryDelayMs cannot be less than cacheRepair.baseRetryDelayMs"
            ),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn rejects_max_frame_bytes_above_protocol_ceiling() {
        let too_large = tiangz_dbproxy_protocol::MAX_CONFIGURED_FRAME_BYTES + 1;
        let path = write_config(&format!(
            r#"{{
          "configVersion": 1,
          "server": {{ "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH", "maxFrameBytes": {too_large} }},
          "storage": {{ "backend": "memory" }}
        }}"#
        ));
        let error = load_config_with(&path, |name| {
            (name == "AUTH").then(|| "memory-test-token".to_string())
        })
        .unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(
            error.to_string().contains("server.maxFrameBytes"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn invalid_env_var_name_error_redacts_accidentally_embedded_secret_url() {
        for (config_json, secret_fragment) in [
            (
                r#"{
                  "configVersion": 1,
                  "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "raw-secret-token-value" },
                  "storage": { "backend": "memory" }
                }"#,
                "raw-secret-token",
            ),
            (
                r#"{
                  "configVersion": 1,
                  "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
                  "storage": {
                    "backend": "postgresRedis",
                    "postgresUrlEnv": "postgres://user:pg_super_secret@db.internal:5432/app",
                    "redisUrlEnv": "REDIS"
                  }
                }"#,
                "pg_super_secret",
            ),
            (
                r#"{
                  "configVersion": 1,
                  "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
                  "storage": {
                    "backend": "postgresRedis",
                    "postgresUrlEnv": "PG",
                    "redisUrlEnv": "redis://:redis_super_secret@127.0.0.1:6379/0"
                  }
                }"#,
                "redis_super_secret",
            ),
        ] {
            let path = write_config(config_json);
            let error = load_config_with(&path, |name| match name {
                "AUTH" => Some("0123456789abcdef".to_string()),
                "PG" => Some("postgres://ok".to_string()),
                "REDIS" => Some("redis://ok".to_string()),
                _ => None,
            })
            .unwrap_err()
            .to_string();
            fs::remove_file(path).unwrap();
            assert!(
                error.contains("invalid environment variable name"),
                "unexpected error: {error}"
            );
            assert!(
                !error.contains(secret_fragment),
                "config error leaked raw value `{secret_fragment}`: {error}"
            );
        }
    }

    #[test]
    fn capability_toggles_bind_to_storage_durability_and_validate_lease_purge_settings() {
        // 1. Memory backend defaults both durable capabilities to false.
        let mem_default_path = write_config(
            r#"{
              "configVersion": 1,
              "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
              "storage": { "backend": "memory", "shards": 2 }
            }"#,
        );
        let mem_default = load_config_with(&mem_default_path, |name| {
            (name == "AUTH").then(|| "0123456789abcdef".to_string())
        })
        .unwrap();
        fs::remove_file(mem_default_path).unwrap();
        assert!(!mem_default.storage.producer_watermark_enabled());
        assert!(!mem_default.storage.lease_fencing_enabled());
        assert!(!mem_default.storage.lease_request_purge_enabled());
        assert!(mem_default.storage.lease_request_purge_policy().is_none());
        assert!(
            mem_default
                .storage
                .producer_sealed_epoch_retention()
                .is_none()
        );

        // 2. Memory backend allows explicit test opt-in.
        let mem_opt_in_path = write_config(
            r#"{
              "configVersion": 1,
              "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
              "storage": {
                "backend": "memory",
                "shards": 2,
                "producerWatermarkEnabled": true,
                "leaseFencingEnabled": true
              }
            }"#,
        );
        let mem_opt_in = load_config_with(&mem_opt_in_path, |name| {
            (name == "AUTH").then(|| "0123456789abcdef".to_string())
        })
        .unwrap();
        fs::remove_file(mem_opt_in_path).unwrap();
        assert!(mem_opt_in.storage.producer_watermark_enabled());
        assert!(mem_opt_in.storage.lease_fencing_enabled());

        // 3. PostgresRedis defaults both durable capabilities and lease purge to enabled, and allows explicit disabling.
        let pg_default_path = write_config(
            r#"{
              "configVersion": 1,
              "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
              "storage": {
                "backend": "postgresRedis",
                "postgresUrlEnv": "PG",
                "redisUrlEnv": "REDIS"
              }
            }"#,
        );
        let pg_default = load_config_with(&pg_default_path, |name| match name {
            "AUTH" => Some("0123456789abcdef".to_string()),
            "PG" => Some("postgres://ok".to_string()),
            "REDIS" => Some("redis://ok".to_string()),
            _ => None,
        })
        .unwrap();
        fs::remove_file(pg_default_path).unwrap();
        assert!(pg_default.storage.producer_watermark_enabled());
        assert_eq!(
            pg_default.storage.producer_sealed_epoch_retention(),
            Some(Duration::from_secs(
                tiangz_dbproxy_storage::DEFAULT_PRODUCER_SEALED_EPOCH_RETENTION_SECS
            ))
        );
        assert!(pg_default.storage.lease_fencing_enabled());
        assert!(pg_default.storage.lease_request_purge_enabled());
        assert_eq!(
            pg_default.storage.lease_request_purge_policy().unwrap(),
            crate::LeaseRequestPurgePolicy::default()
        );

        let pg_disabled_path = write_config(
            r#"{
              "configVersion": 1,
              "server": { "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" },
              "storage": {
                "backend": "postgresRedis",
                "postgresUrlEnv": "PG",
                "redisUrlEnv": "REDIS",
                "producerWatermarkEnabled": false,
                "producerSealedEpochRetentionSecs": 7200,
                "leaseFencingEnabled": false,
                "leaseRequestPurgeEnabled": false,
                "leaseRequestRetentionSecs": 3600,
                "leaseRequestPurgeBatchSize": 250,
                "leaseRequestPurgeIntervalSecs": 15
              }
            }"#,
        );
        let pg_disabled = load_config_with(&pg_disabled_path, |name| match name {
            "AUTH" => Some("0123456789abcdef".to_string()),
            "PG" => Some("postgres://ok".to_string()),
            "REDIS" => Some("redis://ok".to_string()),
            _ => None,
        })
        .unwrap();
        fs::remove_file(pg_disabled_path).unwrap();
        assert!(!pg_disabled.storage.producer_watermark_enabled());
        assert_eq!(
            pg_disabled.storage.producer_sealed_epoch_retention(),
            Some(Duration::from_secs(7200))
        );
        assert!(!pg_disabled.storage.lease_fencing_enabled());
        assert!(!pg_disabled.storage.lease_request_purge_enabled());
        assert_eq!(
            pg_disabled.storage.lease_request_purge_policy().unwrap(),
            crate::LeaseRequestPurgePolicy {
                retention: Duration::from_secs(3600),
                batch_size: 250,
                interval: Duration::from_secs(15),
            }
        );

        // 4. Out-of-bounds lease/producer purge retention settings fail before secret lookup.
        for (bad_field, expected_key) in [
            (r#""leaseRequestRetentionSecs": 0"#, "leaseRequest"),
            (r#""leaseRequestRetentionSecs": 315360001"#, "leaseRequest"),
            (r#""leaseRequestPurgeBatchSize": 0"#, "leaseRequest"),
            (r#""leaseRequestPurgeBatchSize": 10001"#, "leaseRequest"),
            (r#""leaseRequestPurgeIntervalSecs": 0"#, "leaseRequest"),
            (r#""leaseRequestPurgeIntervalSecs": 86401"#, "leaseRequest"),
            (
                r#""producerSealedEpochRetentionSecs": 0"#,
                "producerSealedEpochRetentionSecs",
            ),
            (
                r#""producerSealedEpochRetentionSecs": 3599"#,
                "producerSealedEpochRetentionSecs",
            ),
            (
                r#""producerSealedEpochRetentionSecs": 315360001"#,
                "producerSealedEpochRetentionSecs",
            ),
        ] {
            let bad_path = write_config(&format!(
                r#"{{
                  "configVersion": 1,
                  "server": {{ "listenAddr": "127.0.0.1:7800", "authTokenEnv": "AUTH" }},
                  "storage": {{
                    "backend": "postgresRedis",
                    "postgresUrlEnv": "PG",
                    "redisUrlEnv": "REDIS",
                    {bad_field}
                  }}
                }}"#
            ));
            let err = load_config_with(&bad_path, |name| {
                if name == "AUTH" {
                    Some("0123456789abcdef".to_string())
                } else {
                    panic!("invalid purge config must fail before reading storage secrets")
                }
            })
            .unwrap_err();
            fs::remove_file(bad_path).unwrap();
            assert!(
                err.to_string().contains(expected_key),
                "unexpected error for {bad_field}: {err}"
            );
        }
    }
}
