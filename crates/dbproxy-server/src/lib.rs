//! DBProxy 网络服务实现。
//! DBProxy network service implementation.
//!
//! 服务端只调度通用快照、记录事务和交易持久化原语。游戏 Repository、Entity 生命周期与业务校验
//! 必须留在 TiangZ。The server only dispatches generic snapshots, record transactions, and trade persistence primitives;
//! game repositories, entity lifecycle, and business validation stay in TiangZ.

pub mod config;
pub mod crash_diagnostics;
pub mod lease_authority;
pub mod tenancy;
pub mod tenant_config;
#[cfg(test)]
mod tenant_config_tests;
pub use tenancy::TenantBackend;
#[cfg(test)]
mod connection_limit_tests;
mod memory_backend;
mod observability;
mod outbox_worker;
mod request_timing;
pub use request_timing::RequestStageSnapshot;
pub mod relay_config;
pub mod relay_metrics;

pub use lease_authority::{
    DbProxyServiceMode, LeaseAuthorityService, LeaseRequestPurgePolicy, LeaseRequestPurger,
    MemoryLeaseAuthorityBackend, MemoryLeaseSnapshot, MemoryLeaseStore,
    PostgresLeaseAuthorityBackend, run_lease_request_purge_worker,
};
pub use memory_backend::{MemoryBackend, MemoryDurableSnapshot};
pub use observability::{DbProxyMetrics, ObservabilityServer};

use std::{
    collections::{HashMap, HashSet},
    fmt,
    hash::{Hash, Hasher},
    io,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use thiserror::Error;
use tiangz_dbproxy_core::CommitEffects;
use tiangz_dbproxy_core::{
    AcquireLeaseRequest, ActivateLeaseRequest, AdvanceProducerWatermarkRequest,
    AsyncMultiRecordTransactionStore, AsyncSnapshotStore, AsyncTradeStore, AsyncTransactionalStore,
    FactArchiveStats, GetLeaseOutcome, GetLeaseRequest, GetProducerStreamResultRequest,
    LEASE_FENCING_CAPABILITY, LeaseFenceToken, LeaseMutationOutcome, MAX_LEASE_FENCES,
    MultiRecordTransactionalWrite, MultiRecordTransactionalWriteOutcome, OpenProducerStreamRequest,
    PRODUCER_WATERMARK_CAPABILITY, ProducerEpochSealOutcome, ProducerMultiTransactionOutcome,
    ProducerMultiTransactionalWrite, ProducerStreamResultRecord, ProducerStreamState,
    ProducerWatermarkAdvanceOutcome, ProducerWatermarkStats, RecordKey, ReleaseLeaseRequest,
    RenewLeaseRequest, Revision, RotateLeaseAuthorityEraOutcome, RotateLeaseAuthorityEraRequest,
    RotateProducerStreamEraOutcome, RotateProducerStreamEraRequest, SealProducerEpochRequest,
    SkipProducerSeqOutcome, SkipProducerStreamSeqRequest, SnapshotEnvelope, SnapshotWrite,
    SnapshotWriteOutcome, StoreError, TradeEnvelope, TradeReceipt, TradeTransaction,
    TradeTransactionOutcome, TransactionReceipt, TransactionalRecordWrite, TransactionalWrite,
    TransactionalWriteOutcome, format_producer_operation_id, reject_reserved_producer_operation_id,
};
use tiangz_dbproxy_protocol::{
    DEFAULT_MAX_FRAME_BYTES, DEFAULT_MAX_PAYLOAD_BYTES, MAX_AUTH_TOKEN_BYTES,
    MAX_BATCH_LOAD_RECORDS, MAX_BATCH_SNAPSHOT_WRITES, MAX_CLIENT_NAME_BYTES,
    MAX_HANDSHAKE_FRAME_BYTES, MAX_LEDGER_POSTINGS, MAX_OUTBOX_EVENTS, MAX_TRANSACTION_RECORDS,
    PROTOCOL_FINGERPRINT, PROTOCOL_VERSION, ProtocolError, encoded_frame_len,
    is_compatible_protocol_fingerprint, parse_wire_lease_fences, read_message,
    validate_capability_list, wire, write_message,
};
use tiangz_dbproxy_storage::{
    CacheRepairAcknowledgements, CacheRepairStats, DEFAULT_OUTBOX_STREAM_PREFIX,
    DEFAULT_PRODUCER_RESULT_PURGE_BATCH_SIZE, EnqueueBatchConfig, OutboxStats,
    PostgresCacheRepairQueue, PostgresOutboxQueue, PostgresSnapshotStore,
    ProducerStreamObservation, RedisOutboxPublisher, RedisSnapshotBacklog,
    RedisSnapshotBacklogStats, SnapshotBacklogAck, StorageError, StorageMetrics,
    TieredSnapshotStore, TieredSnapshotStoreConfig,
};
use tokio::{
    net::{
        TcpListener, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch},
    task::JoinSet,
    time::{sleep, timeout},
};
use tracing::Instrument;

use observability::{
    BacklogMetricResult, DurableQueueMetricKind, DurableQueueMetricResult, HandshakeRejection,
    RpcOperation,
};

const BACKLOG_FLUSH_BATCH_SIZE: usize = 64;

#[derive(Debug, Error)]
pub enum BackendError {
    #[error("invalid backend configuration: {0}")]
    InvalidConfig(&'static str),
    #[error("capability {0} is not supported by this backend")]
    UnsupportedCapability(&'static str),
    #[error(transparent)]
    Core(#[from] StoreError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("backend worker failed: {0}")]
    Worker(String),
}

impl BackendError {
    fn is_permanent_backlog_item_error(&self) -> bool {
        match self {
            Self::Core(
                StoreError::InvalidKey(_)
                | StoreError::InvalidField(_)
                | StoreError::EmptyRequestId
                | StoreError::QueuedSnapshotRequiresUnconditionalWrite { .. }
                | StoreError::IdempotencyConflict { .. }
                | StoreError::RevisionExhausted { .. },
            ) => true,
            Self::Storage(error) => error.is_permanent_backlog_item_error(),
            _ => false,
        }
    }
}

/// 网络层依赖的最小后端接口。实现不能把业务对象泄漏到 DBProxy。
/// Minimal backend used by the network layer; implementations must remain business-agnostic.
#[async_trait]
pub trait DbProxyBackend: Send + Sync + 'static {
    async fn commit_records(
        &self,
        request: MultiRecordTransactionalWrite,
        effects: CommitEffects,
    ) -> Result<MultiRecordTransactionalWriteOutcome, BackendError> {
        let _ = (request, effects);
        Err(BackendError::InvalidConfig(
            "generic commits are not supported by this backend",
        ))
    }
    async fn load(&self, record: &RecordKey) -> Result<Option<SnapshotEnvelope>, BackendError>;
    async fn load_multi(
        &self,
        records: &[RecordKey],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, BackendError> {
        let mut snapshots = Vec::with_capacity(records.len());
        for record in records {
            snapshots.push(self.load(record).await?);
        }
        Ok(snapshots)
    }
    /// 显式缓存读取允许旧数据；没有缓存的后端仍可返回权威状态。
    /// Explicit cache reads allow stale data; uncached backends may return authority.
    async fn load_cached(
        &self,
        record: &RecordKey,
    ) -> Result<Option<SnapshotEnvelope>, BackendError> {
        self.load(record).await
    }
    async fn load_cached_multi(
        &self,
        records: &[RecordKey],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, BackendError> {
        self.load_multi(records).await
    }
    async fn save(&self, request: SnapshotWrite) -> Result<SnapshotWriteOutcome, BackendError>;
    async fn save_multi(
        &self,
        requests: Vec<SnapshotWrite>,
    ) -> Result<Vec<Result<SnapshotWriteOutcome, BackendError>>, BackendError> {
        let mut outcomes = Vec::with_capacity(requests.len());
        for request in requests {
            outcomes.push(self.save(request).await);
        }
        Ok(outcomes)
    }
    async fn enqueue_snapshot(&self, request: SnapshotWrite) -> Result<(), BackendError>;
    async fn enqueue_multi_snapshot(
        &self,
        requests: Vec<SnapshotWrite>,
    ) -> Result<Vec<Result<(), BackendError>>, BackendError> {
        let mut outcomes = Vec::with_capacity(requests.len());
        for request in requests {
            outcomes.push(self.enqueue_snapshot(request).await);
        }
        Ok(outcomes)
    }
    async fn apply_transaction(
        &self,
        request: TransactionalWrite,
    ) -> Result<TransactionalWriteOutcome, BackendError>;
    async fn load_transaction(
        &self,
        operation_id: &str,
        record: &RecordKey,
    ) -> Result<Option<TransactionReceipt>, BackendError>;
    async fn apply_multi_transaction(
        &self,
        request: MultiRecordTransactionalWrite,
    ) -> Result<MultiRecordTransactionalWriteOutcome, BackendError> {
        let _ = request;
        Err(BackendError::InvalidConfig(
            "multi-record transactions are not supported by this backend",
        ))
    }
    async fn load_multi_transaction(
        &self,
        operation_id: &str,
        records: &[RecordKey],
    ) -> Result<Option<tiangz_dbproxy_core::MultiRecordTransactionReceipt>, BackendError> {
        let _ = (operation_id, records);
        Err(BackendError::InvalidConfig(
            "multi-record transactions are not supported by this backend",
        ))
    }
    async fn load_trade(&self, trade_id: &str) -> Result<Option<TradeEnvelope>, BackendError> {
        let _ = trade_id;
        Err(BackendError::InvalidConfig(
            "trade transactions are not supported by this backend",
        ))
    }
    async fn apply_trade_transaction(
        &self,
        request: TradeTransaction,
    ) -> Result<TradeTransactionOutcome, BackendError> {
        let _ = request;
        Err(BackendError::InvalidConfig(
            "trade transactions are not supported by this backend",
        ))
    }
    async fn load_trade_transaction(
        &self,
        operation_id: &str,
        trade_id: &str,
    ) -> Result<Option<TradeReceipt>, BackendError> {
        let _ = (operation_id, trade_id);
        Err(BackendError::InvalidConfig(
            "trade transactions are not supported by this backend",
        ))
    }
    /// 声明当前后端是否支持 `producer_watermark_v1` 能力；默认关闭以保证旧后端或未升级适配器安全拒收。
    /// Returns true when this backend supports `producer_watermark_v1`; defaults to false for fail-closed negotiation.
    fn supports_producer_watermark(&self) -> bool {
        false
    }
    async fn open_producer_stream(
        &self,
        tenant_id: &str,
        request: OpenProducerStreamRequest,
    ) -> Result<ProducerStreamState, BackendError> {
        let _ = (tenant_id, request);
        Err(BackendError::UnsupportedCapability(
            PRODUCER_WATERMARK_CAPABILITY,
        ))
    }
    async fn write_producer_multi_transaction(
        &self,
        tenant_id: &str,
        request: ProducerMultiTransactionalWrite,
    ) -> Result<(ProducerMultiTransactionOutcome, ProducerStreamObservation), BackendError> {
        let _ = (tenant_id, request);
        Err(BackendError::UnsupportedCapability(
            PRODUCER_WATERMARK_CAPABILITY,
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
        let _ = (tenant_id, request);
        Err(BackendError::UnsupportedCapability(
            PRODUCER_WATERMARK_CAPABILITY,
        ))
    }
    async fn skip_producer_stream_seq(
        &self,
        tenant_id: &str,
        request: SkipProducerStreamSeqRequest,
    ) -> Result<SkipProducerSeqOutcome, BackendError> {
        let _ = (tenant_id, request);
        Err(BackendError::UnsupportedCapability(
            PRODUCER_WATERMARK_CAPABILITY,
        ))
    }
    async fn advance_producer_watermark(
        &self,
        tenant_id: &str,
        request: AdvanceProducerWatermarkRequest,
    ) -> Result<ProducerWatermarkAdvanceOutcome, BackendError> {
        let _ = (tenant_id, request);
        Err(BackendError::UnsupportedCapability(
            PRODUCER_WATERMARK_CAPABILITY,
        ))
    }
    async fn seal_producer_epoch(
        &self,
        tenant_id: &str,
        request: SealProducerEpochRequest,
    ) -> Result<ProducerEpochSealOutcome, BackendError> {
        let _ = (tenant_id, request);
        Err(BackendError::UnsupportedCapability(
            PRODUCER_WATERMARK_CAPABILITY,
        ))
    }
    async fn rotate_producer_stream_era(
        &self,
        tenant_id: &str,
        request: RotateProducerStreamEraRequest,
    ) -> Result<RotateProducerStreamEraOutcome, BackendError> {
        let _ = (tenant_id, request);
        Err(BackendError::UnsupportedCapability(
            PRODUCER_WATERMARK_CAPABILITY,
        ))
    }
    async fn producer_watermark_stats(&self) -> Result<ProducerWatermarkStats, BackendError> {
        Ok(ProducerWatermarkStats::default())
    }
    async fn fact_archive_stats(&self) -> Result<FactArchiveStats, BackendError> {
        Ok(FactArchiveStats::default())
    }
    /// 声明当前后端是否支持 `lease_fencing_v1` 能力；默认关闭以确保未升级后端安全拒收。
    /// Returns true when this backend supports `lease_fencing_v1`; defaults to false for fail-closed negotiation.
    fn supports_lease_fencing(&self) -> bool {
        false
    }
    async fn save_with_lease_fences(
        &self,
        tenant_id: &str,
        request: SnapshotWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<SnapshotWriteOutcome, BackendError> {
        if lease_fences.is_empty() {
            return self.save(request).await;
        }
        let _ = tenant_id;
        Err(BackendError::UnsupportedCapability(
            LEASE_FENCING_CAPABILITY,
        ))
    }
    async fn save_multi_with_lease_fences(
        &self,
        tenant_id: &str,
        requests: Vec<SnapshotWrite>,
        batch_fences: &[LeaseFenceToken],
        per_item_fences: &[Vec<LeaseFenceToken>],
    ) -> Result<Vec<Result<SnapshotWriteOutcome, BackendError>>, BackendError> {
        if batch_fences.is_empty() && per_item_fences.iter().all(Vec::is_empty) {
            return self.save_multi(requests).await;
        }
        let _ = tenant_id;
        Err(BackendError::UnsupportedCapability(
            LEASE_FENCING_CAPABILITY,
        ))
    }
    async fn apply_transaction_with_lease_fences(
        &self,
        tenant_id: &str,
        request: TransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<TransactionalWriteOutcome, BackendError> {
        if lease_fences.is_empty() {
            return self.apply_transaction(request).await;
        }
        let _ = tenant_id;
        Err(BackendError::UnsupportedCapability(
            LEASE_FENCING_CAPABILITY,
        ))
    }
    async fn apply_multi_transaction_with_lease_fences(
        &self,
        tenant_id: &str,
        request: MultiRecordTransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<MultiRecordTransactionalWriteOutcome, BackendError> {
        if lease_fences.is_empty() {
            return self.apply_multi_transaction(request).await;
        }
        let _ = tenant_id;
        Err(BackendError::UnsupportedCapability(
            LEASE_FENCING_CAPABILITY,
        ))
    }
    async fn commit_records_with_lease_fences(
        &self,
        tenant_id: &str,
        request: MultiRecordTransactionalWrite,
        effects: CommitEffects,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<MultiRecordTransactionalWriteOutcome, BackendError> {
        if lease_fences.is_empty() {
            return self.commit_records(request, effects).await;
        }
        let _ = tenant_id;
        Err(BackendError::UnsupportedCapability(
            LEASE_FENCING_CAPABILITY,
        ))
    }
    async fn write_producer_multi_transaction_with_lease_fences(
        &self,
        tenant_id: &str,
        request: ProducerMultiTransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<(ProducerMultiTransactionOutcome, ProducerStreamObservation), BackendError> {
        if lease_fences.is_empty() {
            return self
                .write_producer_multi_transaction(tenant_id, request)
                .await;
        }
        Err(BackendError::UnsupportedCapability(
            LEASE_FENCING_CAPABILITY,
        ))
    }
    async fn acquire_lease(
        &self,
        tenant_id: &str,
        request: AcquireLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        let _ = (tenant_id, request);
        Err(BackendError::UnsupportedCapability(
            LEASE_FENCING_CAPABILITY,
        ))
    }
    async fn activate_lease(
        &self,
        tenant_id: &str,
        request: ActivateLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        let _ = (tenant_id, request);
        Err(BackendError::UnsupportedCapability(
            LEASE_FENCING_CAPABILITY,
        ))
    }
    async fn renew_lease(
        &self,
        tenant_id: &str,
        request: RenewLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        let _ = (tenant_id, request);
        Err(BackendError::UnsupportedCapability(
            LEASE_FENCING_CAPABILITY,
        ))
    }
    async fn release_lease(
        &self,
        tenant_id: &str,
        request: ReleaseLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        let _ = (tenant_id, request);
        Err(BackendError::UnsupportedCapability(
            LEASE_FENCING_CAPABILITY,
        ))
    }
    async fn get_lease(
        &self,
        tenant_id: &str,
        request: GetLeaseRequest,
    ) -> Result<GetLeaseOutcome, BackendError> {
        let _ = (tenant_id, request);
        Err(BackendError::UnsupportedCapability(
            LEASE_FENCING_CAPABILITY,
        ))
    }
    async fn rotate_lease_authority_era(
        &self,
        tenant_id: &str,
        request: RotateLeaseAuthorityEraRequest,
    ) -> Result<RotateLeaseAuthorityEraOutcome, BackendError> {
        let _ = (tenant_id, request);
        Err(BackendError::UnsupportedCapability(
            LEASE_FENCING_CAPABILITY,
        ))
    }
}

/// 真实 PostgreSQL/Redis 后端。每个 shard 使用独立数据库连接，并按 RecordKey 稳定路由，
/// 避免整个服务被单个 `tokio-postgres::Client` 的事务锁串行化。
/// Real PostgreSQL/Redis backend. Stable record sharding avoids one global client lock.
pub struct StorageBackend {
    shards: Vec<TieredSnapshotStore>,
    /// Shared primary read pool; `None` when reads share the shard write connections.
    read_pool: Option<tiangz_dbproxy_storage::PostgresReadPool>,
    authoritative_read_namespaces: Vec<String>,
    backlog: RedisSnapshotBacklog,
    cache_repairs: PostgresCacheRepairQueue,
    receipt_cleanup: PostgresSnapshotStore,
    cache_acknowledgements: CacheRepairAcknowledgements,
    outbox: PostgresOutboxQueue,
    outbox_publishers: HashMap<String, Arc<dyn tiangz_dbproxy_storage::Publisher>>,
    outbox_publish_timeout: Duration,
    pub outbox_relay_metrics: Arc<relay_metrics::RelayMetrics>,
    metrics: Arc<StorageMetrics>,
    producer_watermark_enabled: bool,
    lease_fencing_enabled: bool,
    lease_authority_writable: Arc<AtomicBool>,
}

/// Dedicated PostgreSQL connections per tenant per process beyond shards and the read pool:
/// one shared by the outbox/cache-repair queues and one for ordinary receipt cleanup.
pub const MAINTENANCE_POSTGRES_CONNECTIONS: usize = 2;

impl StorageBackendConfig {
    /// Resident PostgreSQL connections one process opens for one tenant with this layout.
    pub const fn postgres_connection_budget(&self) -> usize {
        self.shard_count + self.read_connection_count + MAINTENANCE_POSTGRES_CONNECTIONS
    }
}

/// Connection layout and cache policies for the real storage backend.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StorageBackendConfig {
    pub shard_count: usize,
    /// Shared primary read pool per tenant; zero retains legacy shared connections.
    pub read_connection_count: usize,
    pub tiered: TieredSnapshotStoreConfig,
    /// 普通快照入队的组提交与确认档位。 / Group commit and acknowledgement level for ordinary snapshot enqueues.
    pub enqueue: EnqueueBatchConfig,
}

impl StorageBackend {
    /// 创建固定数量的连接分片。分片数是启动配置，运行时不能热改。
    /// Create a fixed connection-shard count; changing it requires a service restart.
    pub async fn connect(
        postgres_url: &str,
        redis_url: &str,
        shard_count: usize,
    ) -> Result<Self, BackendError> {
        Self::connect_with_config(
            postgres_url,
            redis_url,
            StorageBackendConfig {
                shard_count,
                read_connection_count: 2,
                tiered: TieredSnapshotStoreConfig::default(),
                enqueue: EnqueueBatchConfig::default(),
            },
        )
        .await
    }

    /// Create fixed connection shards with explicit cache policies.
    pub async fn connect_with_config(
        postgres_url: &str,
        redis_url: &str,
        config: StorageBackendConfig,
    ) -> Result<Self, BackendError> {
        Self::connect_with_redis_urls(postgres_url, redis_url, redis_url, config).await
    }

    /// Connect with separate Redis endpoints for durable queues and the disposable snapshot cache.
    /// Keeping them equal preserves the original single-Redis deployment.
    pub async fn connect_with_redis_urls(
        postgres_url: &str,
        redis_url: &str,
        cache_redis_url: &str,
        config: StorageBackendConfig,
    ) -> Result<Self, BackendError> {
        Self::connect_with_outbox(
            postgres_url,
            redis_url,
            cache_redis_url,
            config,
            &relay_config::ResolvedOutboxRelay::default(),
        )
        .await
    }

    /// 路由必须先注册再接流量；旧配置保留 legacy Publisher。
    /// Registers immutable routes before serving traffic, preserving the legacy publisher.
    pub async fn connect_with_outbox(
        postgres_url: &str,
        redis_url: &str,
        cache_redis_url: &str,
        config: StorageBackendConfig,
        relay: &relay_config::ResolvedOutboxRelay,
    ) -> Result<Self, BackendError> {
        if config.shard_count == 0 {
            return Err(BackendError::InvalidConfig("storage shard count is zero"));
        }
        if config.read_connection_count > 64 {
            return Err(BackendError::InvalidConfig(
                "read connection count exceeds 64",
            ));
        }
        let metrics = Arc::new(StorageMetrics::default());
        let cache_acknowledgements = CacheRepairAcknowledgements::default();
        let lease_authority_writable = Arc::new(AtomicBool::new(true));
        let mut shards = Vec::with_capacity(config.shard_count);
        for _ in 0..config.shard_count {
            shards.push(
                TieredSnapshotStore::connect_with_config(
                    postgres_url,
                    cache_redis_url,
                    config.tiered,
                    Arc::clone(&metrics),
                )
                .await?
                .with_lease_authority_writable(Arc::clone(&lease_authority_writable)),
            );
        }
        for (index, shard) in shards.iter().enumerate() {
            shard.identify_connection(index).await?;
        }
        let mut read_pool = None;
        if config.read_connection_count > 0 {
            let reads = tiangz_dbproxy_storage::PostgresReadPool::connect(
                postgres_url,
                config.read_connection_count,
                config.tiered.postgres,
            )
            .await?;
            shards = shards
                .into_iter()
                .map(|s| s.with_read_pool(reads.clone()))
                .collect();
            read_pool = Some(reads);
        }
        // Queue polling uses one dedicated PostgreSQL connection so background maintenance never
        // holds the mutex of a request shard. Both queues share it because claims are short.
        // Receipt cleanup takes the second one. Keep MAINTENANCE_POSTGRES_CONNECTIONS in step.
        let maintenance = PostgresSnapshotStore::connect(postgres_url).await?;
        maintenance.identify_connection(None).await?;
        let receipt_cleanup = PostgresSnapshotStore::connect_existing(postgres_url)
            .await?
            .with_lease_authority_writable(Arc::clone(&lease_authority_writable));
        receipt_cleanup.identify_connection(None).await?;
        let cache_repairs = maintenance.cache_repair_queue();
        let outbox = maintenance.outbox_queue();
        outbox
            .ensure_unregistered_routes(&relay.disabled_routes)
            .await?;
        let mut outbox_publishers: HashMap<String, Arc<dyn tiangz_dbproxy_storage::Publisher>> =
            HashMap::new();
        for (id, url) in std::iter::once(("legacy", redis_url)).chain(
            relay
                .publishers
                .iter()
                .map(|p| (p.id.as_str(), p.url.as_str())),
        ) {
            outbox
                .register_publisher(
                    id,
                    &tiangz_dbproxy_storage::redis_endpoint_fingerprint(url)?,
                )
                .await?;
            outbox_publishers.insert(
                id.to_string(),
                Arc::new(
                    RedisOutboxPublisher::connect_with_config(
                        url,
                        DEFAULT_OUTBOX_STREAM_PREFIX,
                        relay.durability,
                        Duration::from_millis(relay.publish_timeout_ms),
                        metrics.clone(),
                    )
                    .await?,
                ),
            );
        }
        for route in &relay.routes {
            outbox.register_route(route).await?;
        }
        for id in outbox.required_publishers().await? {
            if !outbox_publishers.contains_key(&id) {
                return Err(BackendError::InvalidConfig(
                    "a registered route or pending event requires a missing publisher",
                ));
            }
        }
        for shard in &mut shards {
            shard.defer_cache_acknowledgements(cache_acknowledgements.clone());
        }
        let backlog =
            RedisSnapshotBacklog::connect_with_metrics(redis_url, config.enqueue, metrics.clone())
                .await?;
        let seeded_requests = backlog
            .backfill_committed_idempotency_from_postgres(&maintenance)
            .await?;
        if seeded_requests > 0 {
            tracing::info!(
                seeded_requests,
                "backfilled recent committed idempotency markers into Redis backlog"
            );
        }
        Ok(Self {
            shards,
            read_pool,
            authoritative_read_namespaces: Vec::new(),
            backlog,
            cache_repairs,
            receipt_cleanup,
            cache_acknowledgements,
            outbox,
            outbox_publishers,
            outbox_publish_timeout: Duration::from_millis(relay.publish_timeout_ms),
            outbox_relay_metrics: Arc::new(relay_metrics::RelayMetrics::new(&relay.routes)),
            metrics,
            producer_watermark_enabled: true,
            lease_fencing_enabled: true,
            lease_authority_writable,
        })
    }

    /// 启动前显式开关 `producer_watermark_v1` 能力；关闭后握手与流请求均明确拒绝。
    /// Explicitly toggles `producer_watermark_v1` capability before serving traffic.
    pub fn with_producer_watermark_enabled(mut self, enabled: bool) -> Self {
        self.producer_watermark_enabled = enabled;
        self
    }

    /// 启动前显式开关 `lease_fencing_v1` 能力；关闭后握手、租约原语与携带凭证的写入均明确拒绝。
    /// Explicitly toggles `lease_fencing_v1` capability before serving traffic.
    pub fn with_lease_fencing_enabled(mut self, enabled: bool) -> Self {
        self.lease_fencing_enabled = enabled;
        self
    }

    /// 切换本地租约权威可写开关（用于所有分片共享的失主/只读快速阻断）。
    /// Toggles local lease authority writability across all shards of this backend.
    pub fn set_lease_authority_writable(&self, writable: bool) {
        self.lease_authority_writable
            .store(writable, Ordering::Release);
    }

    pub fn is_lease_authority_writable(&self) -> bool {
        self.lease_authority_writable.load(Ordering::Acquire)
    }

    /// 在维护连接上执行一批有界已退休生产者回执清理。
    /// Runs one bounded batch purge of retired producer results on the maintenance connection.
    pub async fn purge_retired_producer_results(&self, limit: u64) -> Result<u64, BackendError> {
        Ok(self
            .receipt_cleanup
            .purge_retired_producer_results(limit)
            .await?)
    }

    /// 在同一维护连接上执行一批有界超期已封代次记录（`dbproxy_producer_sealed_epochs`）清理。
    /// Runs one bounded batch purge of expired producer sealed epochs on the same maintenance connection.
    pub async fn purge_expired_producer_sealed_epochs(
        &self,
        cutoff_ms: u64,
        limit: u64,
    ) -> Result<u64, BackendError> {
        Ok(self
            .receipt_cleanup
            .purge_expired_producer_sealed_epochs(cutoff_ms, limit)
            .await?)
    }

    /// 在维护连接上执行一批过期租约幂等回执清理。
    /// Runs one bounded batch purge of expired lease request receipts on the maintenance connection.
    pub async fn purge_expired_lease_requests(
        &self,
        cutoff_ms: u64,
        batch_size: u64,
    ) -> Result<u64, BackendError> {
        Ok(self
            .receipt_cleanup
            .purge_expired_lease_requests(cutoff_ms, batch_size)
            .await?)
    }

    /// 启动前配置精确命名空间匹配；不使用通配符，也不运行时切换。
    /// Configure exact namespace matches before serving; no wildcard or live switching.
    pub fn with_authoritative_read_namespaces(
        mut self,
        namespaces: Vec<String>,
    ) -> Result<Self, BackendError> {
        if namespaces.len() > 64
            || namespaces
                .iter()
                .any(|n| n.is_empty() || n.trim() != n || n.len() > 256)
        {
            return Err(BackendError::InvalidConfig(
                "invalid authoritative read namespaces",
            ));
        }
        self.authoritative_read_namespaces = namespaces;
        Ok(self)
    }

    pub fn metrics(&self) -> &StorageMetrics {
        &self.metrics
    }

    /// Sampled read pool occupancy; `None` when reads share write connections.
    pub fn read_pool_usage(&self) -> Option<tiangz_dbproxy_storage::ReadPoolUsage> {
        self.read_pool.as_ref().map(|pool| pool.usage())
    }

    pub async fn backlog_stats(&self) -> Result<RedisSnapshotBacklogStats, BackendError> {
        Ok(self.backlog.stats().await?)
    }

    pub async fn cache_repair_stats(&self) -> Result<CacheRepairStats, BackendError> {
        Ok(self.cache_repairs.stats().await?)
    }

    pub async fn outbox_stats(&self) -> Result<OutboxStats, BackendError> {
        Ok(self.outbox.stats().await?)
    }

    fn shard_index(&self, record: &RecordKey) -> usize {
        let mut hasher = StableHasher::default();
        record.hash(&mut hasher);
        (hasher.finish() as usize) % self.shards.len()
    }

    fn shard(&self, record: &RecordKey) -> TieredSnapshotStore {
        self.shards[self.shard_index(record)].clone()
    }

    /// 积压落库：带防护序号保存，迟到的旧值不会覆盖已落库的新值。升级前入队的旧条目没有序号，按0处理。
    /// Backlog flush: fenced saves so a late older value never overwrites a newer one. Legacy entries enqueued before
    /// the upgrade have no sequence and flush as 0.
    async fn save_backlog_leases(
        &self,
        leases: &[tiangz_dbproxy_storage::SnapshotBacklogLease],
    ) -> Result<Vec<Result<SnapshotWriteOutcome, BackendError>>, BackendError> {
        let Some(first) = leases.first() else {
            return Ok(Vec::new());
        };
        let mut shard = self.shard(&first.request.record);
        let mut indexed: Vec<_> = leases.iter().enumerate().collect();
        // 与 save_multi 相同：按记录排序取锁，响应恢复调用者顺序。 / As save_multi: lock in record order, restore order below.
        indexed.sort_by(|(_, a), (_, b)| {
            a.request
                .record
                .namespace
                .cmp(&b.request.record.namespace)
                .then_with(|| a.request.record.key.cmp(&b.request.record.key))
        });
        let indexes = indexed.iter().map(|(index, _)| *index).collect::<Vec<_>>();
        let requests = indexed
            .iter()
            .map(|(_, lease)| lease.request.clone())
            .collect::<Vec<_>>();
        let sequences = indexed
            .iter()
            .map(|(_, lease)| lease.fence_sequence.unwrap_or(0))
            .collect::<Vec<_>>();
        let outcomes = shard.save_queued_batch(requests, sequences).await?;
        if outcomes.len() != indexes.len() {
            return Err(BackendError::Worker(
                "queued batch save result count mismatch".to_string(),
            ));
        }
        let mut indexed: Vec<_> = indexes.into_iter().zip(outcomes).collect();
        indexed.sort_by_key(|(index, _)| *index);
        Ok(indexed
            .into_iter()
            .map(|(_, outcome)| outcome.map_err(BackendError::from))
            .collect())
    }

    fn shard_for_operation(&self, operation_id: &str) -> TieredSnapshotStore {
        let mut hasher = StableHasher::default();
        operation_id.hash(&mut hasher);
        self.shards[(hasher.finish() as usize) % self.shards.len()].clone()
    }

    /// 处理一条 Redis backlog。数据库成功但 ACK 失败时不能伪装成完全成功；lease 到期后
    /// 会以原 request_id 重试并命中 PostgreSQL 幂等记录。
    /// Process one durable backlog item. A failed ACK is recovered by lease expiry and idempotency.
    pub async fn process_backlog_once(
        &self,
        lease_ms: u64,
    ) -> Result<BacklogProcessOutcome, BackendError> {
        let Some(lease) = self.backlog.claim(lease_ms).await? else {
            return Ok(BacklogProcessOutcome::Empty);
        };
        let mut outcomes = match self.save_backlog_leases(std::slice::from_ref(&lease)).await {
            Ok(outcomes) => outcomes,
            Err(error) => {
                if let Err(release_error) = self.backlog.release(&lease).await {
                    tracing::error!(%release_error, "failed to release snapshot backlog lease");
                }
                return Err(error);
            }
        };
        match outcomes.pop() {
            Some(Ok(_)) => {
                let ack = self.backlog.ack(&lease).await?;
                Ok(BacklogProcessOutcome::Committed(ack))
            }
            Some(Err(error)) if error.is_permanent_backlog_item_error() => {
                let reason = error.to_string();
                match self.backlog.quarantine_multi(&[(&lease, &reason)]).await {
                    Ok(acks) => {
                        let ack = acks
                            .into_iter()
                            .next()
                            .unwrap_or(SnapshotBacklogAck::Removed);
                        tracing::error!(
                            record = ?lease.request.record,
                            request_id = %lease.request.request_id,
                            ?ack,
                            %error,
                            "quarantined permanently unpersistable snapshot backlog entry"
                        );
                        Ok(BacklogProcessOutcome::Quarantined(ack))
                    }
                    Err(quarantine_error) => {
                        tracing::error!(
                            %quarantine_error,
                            %error,
                            "failed to quarantine permanently unpersistable snapshot backlog entry"
                        );
                        Err(quarantine_error.into())
                    }
                }
            }
            Some(Err(error)) => {
                if let Err(release_error) = self.backlog.release(&lease).await {
                    tracing::error!(%release_error, "failed to release snapshot backlog lease");
                }
                Err(error)
            }
            None => {
                if let Err(release_error) = self.backlog.release(&lease).await {
                    tracing::error!(%release_error, "failed to release malformed snapshot backlog lease");
                }
                Err(BackendError::Worker(
                    "snapshot backlog single save returned an empty result".to_string(),
                ))
            }
        }
    }

    /// Drain multiple ordinary snapshots with one Redis claim, one PostgreSQL save batch, and
    /// batched ACK/quarantine/release commands. Permanently unpersistable entries are isolated
    /// with lease and version checks while valid siblings commit.
    pub async fn process_backlog_batch(
        &self,
        lease_ms: u64,
        max_items: usize,
    ) -> Result<Vec<SnapshotBacklogAck>, BackendError> {
        let report = self
            .process_backlog_batch_outcomes(lease_ms, max_items)
            .await?;
        if let Some(error) = report.error {
            return Err(error);
        }
        Ok(report.committed)
    }

    async fn process_backlog_batch_outcomes(
        &self,
        lease_ms: u64,
        max_items: usize,
    ) -> Result<BacklogBatchReport, BackendError> {
        let (leases, claim_quarantined) = self
            .backlog
            .claim_multi_with_quarantined(lease_ms, max_items)
            .await?;
        let mut quarantined_items = count_quarantined_acks(&claim_quarantined);
        if leases.is_empty() {
            return Ok(BacklogBatchReport {
                committed: Vec::new(),
                quarantined_items,
                error: None,
            });
        }
        let outcomes = match self.save_backlog_leases(&leases).await {
            Ok(outcomes) => outcomes,
            Err(error) => {
                if let Err(release_error) = self.backlog.release_multi(&leases).await {
                    tracing::error!(%release_error, "failed to release snapshot backlog batch after storage failure");
                }
                return Ok(BacklogBatchReport {
                    committed: Vec::new(),
                    quarantined_items,
                    error: Some(error),
                });
            }
        };
        if outcomes.len() != leases.len() {
            if let Err(release_error) = self.backlog.release_multi(&leases).await {
                tracing::error!(%release_error, "failed to release malformed snapshot backlog batch");
            }
            return Ok(BacklogBatchReport {
                committed: Vec::new(),
                quarantined_items,
                error: Some(BackendError::Worker(
                    "snapshot backlog batch returned an invalid result count".to_string(),
                )),
            });
        }

        let mut committed = Vec::new();
        let mut quarantined = Vec::new();
        let mut failed = Vec::new();
        let mut first_transient_error = None;
        for (lease, outcome) in leases.into_iter().zip(outcomes) {
            match outcome {
                Ok(_) => committed.push(lease),
                Err(error) => {
                    if error.is_permanent_backlog_item_error() {
                        let reason = error.to_string();
                        tracing::error!(
                            record = ?lease.request.record,
                            request_id = %lease.request.request_id,
                            %error,
                            "quarantining permanently unpersistable snapshot backlog entry"
                        );
                        quarantined.push((lease, reason));
                    } else {
                        if first_transient_error.is_none() {
                            first_transient_error = Some(error);
                        }
                        failed.push(lease);
                    }
                }
            }
        }
        let acknowledgements = match self.backlog.ack_multi(&committed).await {
            Ok(acks) => acks,
            Err(error) => {
                return Ok(BacklogBatchReport {
                    committed: Vec::new(),
                    quarantined_items,
                    error: Some(error.into()),
                });
            }
        };
        let quarantine_outcome = if quarantined.is_empty() {
            Ok(Vec::new())
        } else {
            let refs = quarantined
                .iter()
                .map(|(lease, reason)| (lease, reason.as_str()))
                .collect::<Vec<_>>();
            self.backlog.quarantine_multi(&refs).await
        };
        if !failed.is_empty()
            && let Err(release_error) = self.backlog.release_multi(&failed).await
        {
            tracing::error!(%release_error, record_count = failed.len(), "failed to release snapshot backlog batch entries");
        }
        match quarantine_outcome {
            Ok(acks) => {
                quarantined_items += count_quarantined_acks(&acks);
            }
            Err(quarantine_error) => {
                tracing::error!(
                    %quarantine_error,
                    record_count = quarantined.len(),
                    "failed to quarantine unpersistable snapshot backlog entries"
                );
                return Ok(BacklogBatchReport {
                    committed: acknowledgements,
                    quarantined_items,
                    error: Some(quarantine_error.into()),
                });
            }
        }
        Ok(BacklogBatchReport {
            committed: acknowledgements,
            quarantined_items,
            error: first_transient_error,
        })
    }

    pub async fn process_cache_repair_once(
        &self,
        worker_id: &str,
        policy: RetryWorkerPolicy,
    ) -> Result<DurableQueueProcessOutcome, BackendError> {
        let policy = policy.validate()?;
        // 每轮先批量清理成功提示，再处理一条持久修复，避免提示持续到达饿死恢复。
        // Flush one bounded hint batch, then service a durable repair even under continuous writes.
        self.cache_acknowledgements
            .flush(&self.cache_repairs, &self.metrics)
            .await?;
        let Some(lease) = self.cache_repairs.claim(worker_id, policy.lease_ms).await? else {
            return Ok(DurableQueueProcessOutcome::Empty);
        };
        match self.shard(&lease.record).repair_cache(&lease.record).await {
            Ok(repaired_revision) => {
                if self
                    .cache_repairs
                    .acknowledge(&lease, repaired_revision)
                    .await?
                {
                    Ok(DurableQueueProcessOutcome::Committed)
                } else {
                    Ok(DurableQueueProcessOutcome::LeaseLost)
                }
            }
            Err(error) => {
                let dead_lettered =
                    lease.attempt_count.saturating_add(1) >= u64::from(policy.max_attempts);
                let retry_delay = policy.retry_delay_ms(lease.attempt_count);
                if !self
                    .cache_repairs
                    .fail(&lease, &error.to_string(), retry_delay, policy.max_attempts)
                    .await?
                {
                    return Ok(DurableQueueProcessOutcome::LeaseLost);
                }
                if dead_lettered {
                    Ok(DurableQueueProcessOutcome::DeadLettered)
                } else {
                    Ok(DurableQueueProcessOutcome::RetryScheduled)
                }
            }
        }
    }
}

#[async_trait]
impl DbProxyBackend for StorageBackend {
    async fn load(&self, record: &RecordKey) -> Result<Option<SnapshotEnvelope>, BackendError> {
        Ok(self.shard(record).load(record).await?)
    }

    async fn load_multi(
        &self,
        records: &[RecordKey],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, BackendError> {
        let Some(first) = records.first() else {
            return Ok(Vec::new());
        };
        // 所有分片连接同一主库；整批只执行一次查询以保证同一快照。
        // Shards connect to one primary; one query preserves a single batch snapshot.
        Ok(self.shard(first).load_multi(records).await?)
    }

    async fn load_cached(
        &self,
        record: &RecordKey,
    ) -> Result<Option<SnapshotEnvelope>, BackendError> {
        if self
            .authoritative_read_namespaces
            .contains(&record.namespace)
        {
            return self.load(record).await;
        }
        Ok(self.shard(record).load_cached(record).await?)
    }

    async fn load_cached_multi(
        &self,
        records: &[RecordKey],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, BackendError> {
        let Some(first) = records.first() else {
            return Ok(Vec::new());
        };
        if records
            .iter()
            .any(|r| self.authoritative_read_namespaces.contains(&r.namespace))
        {
            return self.load_multi(records).await;
        }
        Ok(self.shard(first).load_cached_multi(records).await?)
    }

    async fn save(&self, request: SnapshotWrite) -> Result<SnapshotWriteOutcome, BackendError> {
        let mut store = self.shard(&request.record);
        Ok(store.save(request).await?)
    }

    async fn save_multi(
        &self,
        requests: Vec<SnapshotWrite>,
    ) -> Result<Vec<Result<SnapshotWriteOutcome, BackendError>>, BackendError> {
        let Some(first) = requests.first() else {
            return Ok(Vec::new());
        };
        // 分片是同库连接，整批只需一次提交；逐条 CAS/幂等结果仍由 save_batch 保留。
        // These shards are connections to one database: commit the batch once while preserving
        // independent CAS/idempotency outcomes. One RPC must not occupy every request connection.
        let mut shard = self.shard(&first.record);
        let mut indexed: Vec<_> = requests.into_iter().enumerate().collect();
        // 跨连接的重叠批次按记录排序取锁，响应恢复调用者顺序。
        // Lock overlapping batches in record order across connections; restore caller order below.
        indexed.sort_by(|(_, a), (_, b)| {
            a.record
                .namespace
                .cmp(&b.record.namespace)
                .then_with(|| a.record.key.cmp(&b.record.key))
        });
        let (indexes, requests): (Vec<_>, Vec<_>) = indexed.into_iter().unzip();
        let outcomes = shard.save_batch(requests).await?;
        if outcomes.len() != indexes.len() {
            return Err(BackendError::Worker(
                "batch save result count mismatch".to_string(),
            ));
        }
        let mut indexed: Vec<_> = indexes.into_iter().zip(outcomes).collect();
        indexed.sort_by_key(|(index, _)| *index);
        Ok(indexed
            .into_iter()
            .map(|(_, outcome)| outcome.map_err(BackendError::from))
            .collect())
    }

    async fn enqueue_snapshot(&self, request: SnapshotWrite) -> Result<(), BackendError> {
        Ok(self.backlog.enqueue(request).await?)
    }

    async fn enqueue_multi_snapshot(
        &self,
        requests: Vec<SnapshotWrite>,
    ) -> Result<Vec<Result<(), BackendError>>, BackendError> {
        Ok(self
            .backlog
            .enqueue_multi_outcomes(&requests)
            .await?
            .into_iter()
            .map(|outcome| outcome.map_err(BackendError::from))
            .collect())
    }

    async fn apply_transaction(
        &self,
        request: TransactionalWrite,
    ) -> Result<TransactionalWriteOutcome, BackendError> {
        let mut store = self.shard(&request.record);
        #[cfg(feature = "acceptance-trace")]
        {
            let operation_id = request.operation_id.clone();
            return Ok(tiangz_dbproxy_storage::acceptance_trace::capture(
                &operation_id,
                store.apply(request),
            )
            .await?);
        }
        #[cfg(not(feature = "acceptance-trace"))]
        Ok(store.apply(request).await?)
    }

    async fn load_transaction(
        &self,
        operation_id: &str,
        record: &RecordKey,
    ) -> Result<Option<TransactionReceipt>, BackendError> {
        Ok(self
            .shard(record)
            .load_receipt(operation_id, record)
            .await?)
    }

    async fn apply_multi_transaction(
        &self,
        request: MultiRecordTransactionalWrite,
    ) -> Result<MultiRecordTransactionalWriteOutcome, BackendError> {
        let mut store = self.shard_for_operation(&request.operation_id);
        Ok(store.apply_multi(request).await?)
    }

    async fn commit_records(
        &self,
        request: MultiRecordTransactionalWrite,
        effects: CommitEffects,
    ) -> Result<MultiRecordTransactionalWriteOutcome, BackendError> {
        let mut store = self.shard_for_operation(&request.operation_id);
        Ok(store.commit_records(request, effects).await?)
    }

    async fn load_multi_transaction(
        &self,
        operation_id: &str,
        records: &[RecordKey],
    ) -> Result<Option<tiangz_dbproxy_core::MultiRecordTransactionReceipt>, BackendError> {
        Ok(self
            .shard_for_operation(operation_id)
            .load_multi_receipt(operation_id, records)
            .await?)
    }

    async fn load_trade(&self, trade_id: &str) -> Result<Option<TradeEnvelope>, BackendError> {
        Ok(self
            .shard_for_operation(trade_id)
            .load_trade(trade_id)
            .await?)
    }

    async fn apply_trade_transaction(
        &self,
        request: TradeTransaction,
    ) -> Result<TradeTransactionOutcome, BackendError> {
        let mut store = self.shard_for_operation(&request.operation_id);
        Ok(store.apply_trade(request).await?)
    }

    async fn load_trade_transaction(
        &self,
        operation_id: &str,
        trade_id: &str,
    ) -> Result<Option<TradeReceipt>, BackendError> {
        Ok(self
            .shard_for_operation(operation_id)
            .load_trade_receipt(operation_id, trade_id)
            .await?)
    }

    fn supports_producer_watermark(&self) -> bool {
        self.producer_watermark_enabled
    }

    async fn open_producer_stream(
        &self,
        tenant_id: &str,
        request: OpenProducerStreamRequest,
    ) -> Result<ProducerStreamState, BackendError> {
        if !self.producer_watermark_enabled {
            return Err(BackendError::UnsupportedCapability(
                PRODUCER_WATERMARK_CAPABILITY,
            ));
        }
        let store = self.shard_for_operation(&request.producer_id);
        Ok(store.open_producer_stream(tenant_id, request).await?)
    }

    async fn write_producer_multi_transaction(
        &self,
        tenant_id: &str,
        request: ProducerMultiTransactionalWrite,
    ) -> Result<(ProducerMultiTransactionOutcome, ProducerStreamObservation), BackendError> {
        if !self.producer_watermark_enabled {
            return Err(BackendError::UnsupportedCapability(
                PRODUCER_WATERMARK_CAPABILITY,
            ));
        }
        let mut store = self.shard_for_operation(&request.producer_id);
        Ok(store
            .write_producer_multi_transaction(tenant_id, request)
            .await?)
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
        if !self.producer_watermark_enabled {
            return Err(BackendError::UnsupportedCapability(
                PRODUCER_WATERMARK_CAPABILITY,
            ));
        }
        let store = self.shard_for_operation(&request.producer_id);
        Ok(store.get_producer_stream_result(tenant_id, request).await?)
    }

    async fn skip_producer_stream_seq(
        &self,
        tenant_id: &str,
        request: SkipProducerStreamSeqRequest,
    ) -> Result<SkipProducerSeqOutcome, BackendError> {
        if !self.producer_watermark_enabled {
            return Err(BackendError::UnsupportedCapability(
                PRODUCER_WATERMARK_CAPABILITY,
            ));
        }
        let mut store = self.shard_for_operation(&request.producer_id);
        Ok(store.skip_producer_stream_seq(tenant_id, request).await?)
    }

    async fn advance_producer_watermark(
        &self,
        tenant_id: &str,
        request: AdvanceProducerWatermarkRequest,
    ) -> Result<ProducerWatermarkAdvanceOutcome, BackendError> {
        if !self.producer_watermark_enabled {
            return Err(BackendError::UnsupportedCapability(
                PRODUCER_WATERMARK_CAPABILITY,
            ));
        }
        let mut store = self.shard_for_operation(&request.producer_id);
        Ok(store.advance_producer_watermark(tenant_id, request).await?)
    }

    async fn seal_producer_epoch(
        &self,
        tenant_id: &str,
        request: SealProducerEpochRequest,
    ) -> Result<ProducerEpochSealOutcome, BackendError> {
        if !self.producer_watermark_enabled {
            return Err(BackendError::UnsupportedCapability(
                PRODUCER_WATERMARK_CAPABILITY,
            ));
        }
        let mut store = self.shard_for_operation(&request.producer_id);
        Ok(store.seal_producer_epoch(tenant_id, request).await?)
    }

    async fn rotate_producer_stream_era(
        &self,
        tenant_id: &str,
        request: RotateProducerStreamEraRequest,
    ) -> Result<RotateProducerStreamEraOutcome, BackendError> {
        if !self.producer_watermark_enabled {
            return Err(BackendError::UnsupportedCapability(
                PRODUCER_WATERMARK_CAPABILITY,
            ));
        }
        let store = self.shard_for_operation(tenant_id);
        Ok(store.rotate_producer_stream_era(tenant_id, request).await?)
    }

    async fn producer_watermark_stats(&self) -> Result<ProducerWatermarkStats, BackendError> {
        Ok(self.receipt_cleanup.producer_watermark_stats().await?)
    }

    async fn fact_archive_stats(&self) -> Result<FactArchiveStats, BackendError> {
        Ok(self.receipt_cleanup.fact_archive_stats().await?)
    }

    fn supports_lease_fencing(&self) -> bool {
        self.lease_fencing_enabled
    }

    async fn save_with_lease_fences(
        &self,
        tenant_id: &str,
        request: SnapshotWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<SnapshotWriteOutcome, BackendError> {
        if lease_fences.is_empty() {
            return self.save(request).await;
        }
        if !self.lease_fencing_enabled {
            return Err(BackendError::UnsupportedCapability(
                LEASE_FENCING_CAPABILITY,
            ));
        }
        let mut store = self.shard(&request.record);
        let mut outcomes = store
            .save_batch_with_lease_fences(tenant_id, vec![request], lease_fences, &[])
            .await?;
        let outcome = outcomes.pop().ok_or_else(|| {
            BackendError::Worker("single lease-fenced save result is missing".to_string())
        })?;
        Ok(outcome?)
    }

    async fn save_multi_with_lease_fences(
        &self,
        tenant_id: &str,
        requests: Vec<SnapshotWrite>,
        batch_fences: &[LeaseFenceToken],
        per_item_fences: &[Vec<LeaseFenceToken>],
    ) -> Result<Vec<Result<SnapshotWriteOutcome, BackendError>>, BackendError> {
        let has_any_fences =
            !batch_fences.is_empty() || per_item_fences.iter().any(|items| !items.is_empty());
        if !has_any_fences {
            return self.save_multi(requests).await;
        }
        if !self.lease_fencing_enabled {
            return Err(BackendError::UnsupportedCapability(
                LEASE_FENCING_CAPABILITY,
            ));
        }
        let Some(first) = requests.first() else {
            return Ok(Vec::new());
        };
        if !per_item_fences.is_empty() && per_item_fences.len() != requests.len() {
            return Err(BackendError::InvalidConfig(
                "per-item lease fences length does not match requests",
            ));
        }
        let mut shard = self.shard(&first.record);
        let mut indexed: Vec<_> = requests
            .into_iter()
            .enumerate()
            .map(|(index, request)| {
                let fences = per_item_fences.get(index).cloned().unwrap_or_default();
                (index, request, fences)
            })
            .collect();
        indexed.sort_by(|(_, a, _), (_, b, _)| {
            a.record
                .namespace
                .cmp(&b.record.namespace)
                .then_with(|| a.record.key.cmp(&b.record.key))
        });
        let mut indexes = Vec::with_capacity(indexed.len());
        let mut sorted_requests = Vec::with_capacity(indexed.len());
        let mut sorted_item_fences = Vec::with_capacity(indexed.len());
        for (index, request, fences) in indexed {
            indexes.push(index);
            sorted_requests.push(request);
            sorted_item_fences.push(fences);
        }
        let outcomes = shard
            .save_batch_with_lease_fences(
                tenant_id,
                sorted_requests,
                batch_fences,
                &sorted_item_fences,
            )
            .await?;
        if outcomes.len() != indexes.len() {
            return Err(BackendError::Worker(
                "batch lease-fenced save result count mismatch".to_string(),
            ));
        }
        let mut indexed: Vec<_> = indexes.into_iter().zip(outcomes).collect();
        indexed.sort_by_key(|(index, _)| *index);
        Ok(indexed
            .into_iter()
            .map(|(_, outcome)| outcome.map_err(BackendError::from))
            .collect())
    }

    async fn apply_transaction_with_lease_fences(
        &self,
        tenant_id: &str,
        request: TransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<TransactionalWriteOutcome, BackendError> {
        if lease_fences.is_empty() {
            return self.apply_transaction(request).await;
        }
        if !self.lease_fencing_enabled {
            return Err(BackendError::UnsupportedCapability(
                LEASE_FENCING_CAPABILITY,
            ));
        }
        let mut store = self.shard(&request.record);
        Ok(store
            .apply_transaction_with_lease_fences(tenant_id, request, lease_fences)
            .await?)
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

    async fn commit_records_with_lease_fences(
        &self,
        tenant_id: &str,
        request: MultiRecordTransactionalWrite,
        effects: CommitEffects,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<MultiRecordTransactionalWriteOutcome, BackendError> {
        if lease_fences.is_empty() {
            return self.commit_records(request, effects).await;
        }
        if !self.lease_fencing_enabled {
            return Err(BackendError::UnsupportedCapability(
                LEASE_FENCING_CAPABILITY,
            ));
        }
        let mut store = self.shard_for_operation(&request.operation_id);
        Ok(store
            .commit_records_with_lease_fences(tenant_id, request, effects, lease_fences)
            .await?)
    }

    async fn write_producer_multi_transaction_with_lease_fences(
        &self,
        tenant_id: &str,
        request: ProducerMultiTransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<(ProducerMultiTransactionOutcome, ProducerStreamObservation), BackendError> {
        if !self.producer_watermark_enabled {
            return Err(BackendError::UnsupportedCapability(
                PRODUCER_WATERMARK_CAPABILITY,
            ));
        }
        if !lease_fences.is_empty() && !self.lease_fencing_enabled {
            return Err(BackendError::UnsupportedCapability(
                LEASE_FENCING_CAPABILITY,
            ));
        }
        let mut store = self.shard_for_operation(&request.producer_id);
        Ok(store
            .write_producer_multi_transaction_with_lease_fences(tenant_id, request, lease_fences)
            .await?)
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
        let key = format!("{}/{}", request.resource_type, request.resource_id);
        let store = self.shard_for_operation(&key);
        Ok(store.acquire_lease(tenant_id, request).await?)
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
        let key = format!("{}/{}", request.resource_type, request.resource_id);
        let store = self.shard_for_operation(&key);
        Ok(store.activate_lease(tenant_id, request).await?)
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
        let key = format!("{}/{}", request.resource_type, request.resource_id);
        let store = self.shard_for_operation(&key);
        Ok(store.renew_lease(tenant_id, request).await?)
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
        let key = format!("{}/{}", request.resource_type, request.resource_id);
        let store = self.shard_for_operation(&key);
        Ok(store.release_lease(tenant_id, request).await?)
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
        let key = format!("{}/{}", request.resource_type, request.resource_id);
        let store = self.shard_for_operation(&key);
        Ok(store.get_lease(tenant_id, request).await?)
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
        let store = self.shard_for_operation(tenant_id);
        Ok(store.rotate_lease_authority_era(tenant_id, request).await?)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BacklogProcessOutcome {
    Empty,
    Committed(SnapshotBacklogAck),
    Quarantined(SnapshotBacklogAck),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetryWorkerPolicy {
    pub lease_ms: u64,
    pub base_retry_delay_ms: u64,
    pub max_retry_delay_ms: u64,
    pub max_attempts: u32,
}

impl RetryWorkerPolicy {
    /// 对同一事件/次数稳定的半幅抖动，避免整批事件同步重试。
    /// Stable per-event jitter prevents synchronized retry waves.
    fn outbox_retry_delay_ms(self, event_id: &str, attempt: u64) -> u64 {
        use sha2::{Digest, Sha256};
        let cap = self.retry_delay_ms(attempt);
        let floor = cap.div_ceil(2);
        let digest = Sha256::digest(format!("{event_id}/{attempt}").as_bytes());
        let entropy = u64::from_le_bytes(digest[..8].try_into().expect("eight digest bytes"));
        floor + entropy % (cap - floor + 1)
    }
    fn validate(self) -> Result<Self, BackendError> {
        if self.lease_ms == 0
            || self.base_retry_delay_ms == 0
            || self.max_retry_delay_ms < self.base_retry_delay_ms
            || self.max_attempts == 0
        {
            return Err(BackendError::InvalidConfig(
                "durable retry worker policy is invalid",
            ));
        }
        Ok(self)
    }

    fn retry_delay_ms(self, previous_attempts: u64) -> u64 {
        let exponent = u32::try_from(previous_attempts.min(20)).unwrap_or(20);
        self.base_retry_delay_ms
            .saturating_mul(1_u64 << exponent)
            .min(self.max_retry_delay_ms)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DurableQueueProcessOutcome {
    Empty,
    Committed,
    RetryScheduled,
    DeadLettered,
    LeaseLost,
}

#[derive(Clone, Copy)]
enum DurableWorkerKind {
    CacheRepair,
    Outbox,
}

/// 持续消费普通快照积压。停机只停止领取新项；已领取项要么完成 ACK，要么由 lease 回收。
/// Continuously consume ordinary snapshots. Shutdown stops new claims; leases recover interrupted work.
pub async fn run_backlog_worker(
    backend: Arc<StorageBackend>,
    lease_ms: u64,
    idle_delay: Duration,
    failure_delay: Duration,
    shutdown: watch::Receiver<bool>,
) {
    run_backlog_worker_observed(backend, lease_ms, idle_delay, failure_delay, shutdown, None).await;
}

struct BacklogBatchReport {
    committed: Vec<SnapshotBacklogAck>,
    quarantined_items: u64,
    error: Option<BackendError>,
}

fn count_quarantined_acks(acks: &[SnapshotBacklogAck]) -> u64 {
    acks.iter()
        .filter(|ack| !matches!(ack, SnapshotBacklogAck::LeaseLost))
        .count() as u64
}

fn record_backlog_batch_metrics(
    metrics: &DbProxyMetrics,
    committed: usize,
    quarantined_items: u64,
    failed: bool,
    elapsed: Duration,
) {
    if quarantined_items > 0 {
        metrics.backlog_quarantined_items(quarantined_items);
    }
    let outcome = if failed {
        BacklogMetricResult::Failure
    } else if committed > 0 {
        BacklogMetricResult::Committed
    } else if quarantined_items > 0 {
        BacklogMetricResult::Quarantined
    } else {
        BacklogMetricResult::Empty
    };
    metrics.backlog_finished(outcome, elapsed);
}

/// 运行带Prometheus观测的积压消费者；指标不得影响Lease或ACK语义。
/// Run an observed backlog consumer without changing lease or ACK semantics.
pub async fn run_backlog_worker_observed(
    backend: Arc<StorageBackend>,
    lease_ms: u64,
    idle_delay: Duration,
    failure_delay: Duration,
    mut shutdown: watch::Receiver<bool>,
    metrics: Option<Arc<DbProxyMetrics>>,
) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        let started_at = Instant::now();
        match backend
            .process_backlog_batch_outcomes(lease_ms, BACKLOG_FLUSH_BATCH_SIZE)
            .await
        {
            Ok(report) => {
                let failed = report.error.is_some();
                if let Some(metrics) = &metrics {
                    record_backlog_batch_metrics(
                        metrics,
                        report.committed.len(),
                        report.quarantined_items,
                        failed,
                        started_at.elapsed(),
                    );
                }
                if let Some(error) = report.error {
                    tracing::error!(%error, "snapshot backlog flush failed");
                    tokio::select! {
                        _ = sleep(failure_delay) => {}
                        _ = shutdown.changed() => return,
                    }
                } else if !report.committed.is_empty() || report.quarantined_items > 0 {
                    continue;
                } else {
                    tokio::select! {
                        _ = sleep(idle_delay) => {}
                        _ = shutdown.changed() => return,
                    }
                }
            }
            Err(error) => {
                if let Some(metrics) = &metrics {
                    record_backlog_batch_metrics(metrics, 0, 0, true, started_at.elapsed());
                }
                tracing::error!(%error, "snapshot backlog flush failed");
                tokio::select! {
                    _ = sleep(failure_delay) => {}
                    _ = shutdown.changed() => return,
                }
            }
        }
    }
}

pub async fn run_cache_repair_worker_observed(
    backend: Arc<StorageBackend>,
    worker_id: String,
    policy: RetryWorkerPolicy,
    idle_delay: Duration,
    shutdown: watch::Receiver<bool>,
    metrics: Option<Arc<DbProxyMetrics>>,
) {
    run_durable_queue_worker(
        backend,
        DurableWorkerKind::CacheRepair,
        worker_id,
        policy,
        idle_delay,
        shutdown,
        metrics,
    )
    .await;
}

pub async fn run_outbox_worker_observed(
    backend: Arc<StorageBackend>,
    worker_id: String,
    policy: RetryWorkerPolicy,
    idle_delay: Duration,
    shutdown: watch::Receiver<bool>,
    metrics: Option<Arc<DbProxyMetrics>>,
) {
    run_durable_queue_worker(
        backend,
        DurableWorkerKind::Outbox,
        worker_id,
        policy,
        idle_delay,
        shutdown,
        metrics,
    )
    .await;
}

async fn run_durable_queue_worker(
    backend: Arc<StorageBackend>,
    kind: DurableWorkerKind,
    worker_id: String,
    policy: RetryWorkerPolicy,
    idle_delay: Duration,
    mut shutdown: watch::Receiver<bool>,
    metrics: Option<Arc<DbProxyMetrics>>,
) {
    let metric_kind = match kind {
        DurableWorkerKind::CacheRepair => DurableQueueMetricKind::CacheRepair,
        DurableWorkerKind::Outbox => DurableQueueMetricKind::Outbox,
    };
    let queue_name = match kind {
        DurableWorkerKind::CacheRepair => "cache repair",
        DurableWorkerKind::Outbox => "outbox",
    };
    loop {
        if *shutdown.borrow() {
            return;
        }
        let outcomes = match kind {
            DurableWorkerKind::CacheRepair => backend
                .process_cache_repair_once(&worker_id, policy)
                .await
                .map(|outcome| vec![Ok(outcome)]),
            DurableWorkerKind::Outbox => backend.process_outbox_batch(&worker_id, policy).await,
        };
        let outcomes = match outcomes {
            Ok(outcomes) if !outcomes.is_empty() => outcomes,
            Ok(_) => vec![Ok(DurableQueueProcessOutcome::Empty)],
            Err(error) => vec![Err(error)],
        };
        let mut idle = None;
        for outcome in outcomes {
            let (metric_result, should_idle) = match outcome {
                Ok(DurableQueueProcessOutcome::Committed) => {
                    (DurableQueueMetricResult::Committed, false)
                }
                Ok(DurableQueueProcessOutcome::RetryScheduled) => {
                    (DurableQueueMetricResult::RetryScheduled, false)
                }
                Ok(DurableQueueProcessOutcome::DeadLettered) => {
                    tracing::error!(worker = %worker_id, queue = queue_name, "durable queue item moved to dead letter");
                    (DurableQueueMetricResult::DeadLettered, false)
                }
                Ok(DurableQueueProcessOutcome::LeaseLost) => {
                    (DurableQueueMetricResult::LeaseLost, false)
                }
                Ok(DurableQueueProcessOutcome::Empty) => (DurableQueueMetricResult::Empty, true),
                Err(error) => {
                    // 死锁/序列化冲突只回滚了本轮，持久行仍在，按原退避重试；记 WARN 以免与真故障混淆，
                    // 指标单独记 retryable_conflict，持续冲突仍可告警。
                    // A deadlock/serialization conflict only rolled back this round; durable rows
                    // remain and the usual backoff retries them. Log it below real failures and
                    // count it under its own label so persistent conflicts stay alertable.
                    if matches!(&error, BackendError::Storage(storage) if storage.is_retryable_conflict())
                    {
                        tracing::warn!(%error, worker = %worker_id, queue = queue_name, "durable queue worker hit a retryable PostgreSQL conflict; retrying");
                        (DurableQueueMetricResult::RetryableConflict, true)
                    } else {
                        tracing::error!(%error, worker = %worker_id, queue = queue_name, "durable queue worker failed");
                        (DurableQueueMetricResult::Failure, true)
                    }
                }
            };
            if let Some(metrics) = &metrics {
                metrics.durable_queue_finished(metric_kind, metric_result);
            }
            if should_idle {
                idle = Some(
                    if matches!(
                        metric_result,
                        DurableQueueMetricResult::Failure
                            | DurableQueueMetricResult::RetryableConflict
                    ) {
                        Duration::from_millis(policy.base_retry_delay_ms)
                    } else {
                        idle_delay
                    },
                );
            }
        }
        if let Some(delay) = idle {
            tokio::select! {
                _ = sleep(delay) => {}
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return;
                    }
                }
            }
        }
    }
}

/// Periodically refresh storage counters and durable backlog gauges for the Prometheus endpoint.
///
/// Storage counters are maintained in the storage layer so every connection shard contributes to
/// one aggregate. Backlog depth is sampled instead of attached to each request, which keeps the
/// request path free of extra Redis round trips.
pub async fn run_storage_metrics_poller(
    backend: Arc<StorageBackend>,
    metrics: Arc<DbProxyMetrics>,
    interval: Duration,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        metrics.storage_metrics_updated(backend.metrics().snapshot());
        metrics.storage_latencies_updated(backend.metrics().latency_snapshot());
        metrics.read_pool_usage_updated(backend.read_pool_usage());
        match backend.backlog_stats().await {
            Ok(stats) => {
                metrics.redis_dependency_updated(true);
                metrics.backlog_depth_updated(
                    stats.pending,
                    stats.processing,
                    stats.quarantined,
                    stats.oldest_pending_age_ms,
                );
            }
            Err(error) => {
                metrics.redis_dependency_updated(false);
                tracing::warn!(%error, "failed to sample snapshot backlog metrics");
            }
        }
        let postgres_healthy = match backend.cache_repair_stats().await {
            Ok(stats) => {
                metrics.cache_repair_depth_updated(
                    stats.pending,
                    stats.processing,
                    stats.dead_lettered,
                    stats.oldest_age_ms,
                );
                match backend.outbox_stats().await {
                    Ok(stats) => {
                        metrics.outbox_depth_updated(
                            stats.pending,
                            stats.processing,
                            stats.dead_lettered,
                            stats.oldest_age_ms,
                        );
                        true
                    }
                    Err(error) => {
                        tracing::warn!(%error, "failed to sample outbox metrics");
                        false
                    }
                }
            }
            Err(error) => {
                // Both queues share one maintenance connection. Avoid a second reconnect attempt
                // in the same poll when PostgreSQL is already known to be unavailable.
                tracing::warn!(%error, "failed to sample cache repair metrics");
                false
            }
        };
        metrics.postgres_dependency_updated(postgres_healthy);
        if postgres_healthy {
            match backend.outbox.source_stats().await {
                Ok(stats) => backend.outbox_relay_metrics.depths(stats),
                Err(error) => tracing::warn!(%error,"failed to sample outbox source metrics"),
            }
            if backend.supports_producer_watermark() {
                match backend.producer_watermark_stats().await {
                    Ok(stats) => metrics.producer_watermark_stats_updated(stats),
                    Err(error) => {
                        tracing::warn!(%error, "failed to sample producer watermark metrics")
                    }
                }
            }
            match backend.fact_archive_stats().await {
                Ok(stats) => metrics.fact_archive_stats_updated(stats),
                Err(error) => {
                    tracing::warn!(%error, "failed to sample fact archive metrics")
                }
            }
        }
        tokio::select! {
            _ = sleep(interval) => {}
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
        }
    }
}

/// Per-instance TCP admission limit, including unauthenticated handshakes.
pub const DEFAULT_MAX_CONNECTIONS: usize = 256;
/// 每条连接默认同时处理的请求数。 / Default concurrent requests per connection.
pub const DEFAULT_MAX_IN_FLIGHT_PER_CONNECTION: usize = 64;
/// 每条连接同时处理请求数的上限。 / Upper bound for concurrent requests per connection.
pub const MAX_IN_FLIGHT_PER_CONNECTION: usize = 4_096;

/// TCP 服务配置。认证令牌必须通过部署密钥注入，禁止使用仓库中的本地示例密码。
/// TCP server settings. Inject the auth token as a deployment secret, never from sample credentials.
#[derive(Clone)]
pub struct ServerConfig {
    pub listen_addr: SocketAddr,
    pub auth_token: String,
    pub max_frame_bytes: usize,
    pub max_payload_bytes: usize,
    pub max_connections: usize,
    /// 每条连接同时处理的请求上限。 / Concurrent requests per connection.
    pub max_in_flight_per_connection: usize,
    pub handshake_timeout: Duration,
    pub shutdown_grace: Duration,
    pub metrics: Arc<DbProxyMetrics>,
    /// 服务运行模式：完整数据面+控制面，或仅租约控制面（独立 `LeaseAuthority`）。
    /// Service mode: full data+control plane, or dedicated lease-authority-only mode.
    pub service_mode: DbProxyServiceMode,
}

impl fmt::Debug for ServerConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ServerConfig")
            .field("listen_addr", &self.listen_addr)
            .field("auth_token", &"[REDACTED]")
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("max_payload_bytes", &self.max_payload_bytes)
            .field("max_connections", &self.max_connections)
            .field(
                "max_in_flight_per_connection",
                &self.max_in_flight_per_connection,
            )
            .field("handshake_timeout", &self.handshake_timeout)
            .field("shutdown_grace", &self.shutdown_grace)
            .field("metrics", &"[PROMETHEUS]")
            .field("service_mode", &self.service_mode)
            .finish()
    }
}

impl ServerConfig {
    pub fn new(listen_addr: SocketAddr, auth_token: impl Into<String>) -> Self {
        Self {
            listen_addr,
            auth_token: auth_token.into(),
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            max_payload_bytes: DEFAULT_MAX_PAYLOAD_BYTES,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            max_in_flight_per_connection: DEFAULT_MAX_IN_FLIGHT_PER_CONNECTION,
            handshake_timeout: Duration::from_secs(5),
            shutdown_grace: Duration::from_secs(5),
            metrics: Arc::new(DbProxyMetrics::default()),
            service_mode: DbProxyServiceMode::Full,
        }
    }

    fn validate(&self) -> Result<(), ServerError> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&self.max_connections) {
            return Err(ServerError::InvalidConfig(
                "max connections is outside the supported range",
            ));
        }
        if !(1..=MAX_IN_FLIGHT_PER_CONNECTION).contains(&self.max_in_flight_per_connection) {
            return Err(ServerError::InvalidConfig(
                "max in-flight requests per connection is outside the supported range",
            ));
        }
        if !(16..=MAX_AUTH_TOKEN_BYTES).contains(&self.auth_token.len()) {
            return Err(ServerError::InvalidConfig(
                "auth token length is outside 16..=512 bytes",
            ));
        }
        if self.max_frame_bytes == 0 {
            return Err(ServerError::InvalidConfig("max frame bytes is zero"));
        }
        if self.max_payload_bytes == 0 {
            return Err(ServerError::InvalidConfig("max payload bytes is zero"));
        }
        if self.max_payload_bytes > self.max_frame_bytes {
            return Err(ServerError::InvalidConfig(
                "max payload bytes exceeds max frame bytes",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum ServerError {
    #[error("invalid server configuration: {0}")]
    InvalidConfig(&'static str),
    #[error(transparent)]
    Io(#[from] io::Error),
}

pub struct DbProxyServer {
    listener: TcpListener,
    config: Arc<ServerConfig>,
    backend: Arc<dyn DbProxyBackend>,
    tenants: Arc<Vec<TenantBackend>>,
}

// Own the permit and gauge together, including panic, cancellation and unpolled task drop.
struct ConnectionSlot {
    _permit: OwnedSemaphorePermit,
    metrics: Arc<DbProxyMetrics>,
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        self.metrics.connection_closed();
    }
}

impl DbProxyServer {
    pub async fn bind(
        config: ServerConfig,
        backend: Arc<dyn DbProxyBackend>,
    ) -> Result<Self, ServerError> {
        config.validate()?;
        let listener = TcpListener::bind(config.listen_addr).await?;
        config
            .metrics
            .connection_limit_updated(config.max_connections);
        Ok(Self {
            listener,
            config: Arc::new(config),
            backend,
            tenants: Arc::new(Vec::new()),
        })
    }

    /// 多租户模式不存在默认凭据后门；后端必须由可信部署独立提供。
    /// Multi-tenant mode has no default-token fallback; deployment owns backend isolation.
    pub async fn bind_tenants(
        mut config: ServerConfig,
        tenants: Vec<TenantBackend>,
    ) -> Result<Self, ServerError> {
        tenancy::validate_tenants(&tenants)?;
        config.auth_token = "unused-multi-tenant-placeholder".into();
        let mut server = Self::bind(config, Arc::clone(&tenants[0].backend)).await?;
        server.tenants = Arc::new(tenants);
        Ok(server)
    }

    pub fn local_addr(&self) -> Result<SocketAddr, ServerError> {
        Ok(self.listener.local_addr()?)
    }

    /// 接收连接直到收到 shutdown 或出现永久监听故障；随后通知存量连接任务并在有限宽限内排空或强制回收。
    /// Accept until shutdown or a permanent listener failure, then signal and drain active connections within grace.
    pub async fn serve(self, shutdown: watch::Receiver<bool>) -> Result<(), ServerError> {
        serve_with_listener(
            self.listener,
            self.config,
            self.backend,
            self.tenants,
            shutdown,
            ACCEPT_ERROR_BACKOFF,
        )
        .await
    }
}

const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

pub(crate) trait RpcAcceptListener: Send + Sync {
    fn accept(
        &self,
    ) -> impl std::future::Future<Output = io::Result<(TcpStream, SocketAddr)>> + Send;
}

impl RpcAcceptListener for TcpListener {
    async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        TcpListener::accept(self).await
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AcceptErrorAction {
    /// 单连接握手前重置/网络错误：内核已丢弃问题套接字，立即继续接受后续连接，禁止退避休眠避免慢速 RST DoS。
    /// Per-peer or inherited network error: retry immediately without sleeping so TCP resets cannot stall accept().
    RetryImmediately,
    /// 进程句柄或内核缓冲/内存耗尽：退避 100ms 防止空转打满 CPU。
    /// FD or kernel memory/buffer exhaustion: sleep briefly to avoid busy-spinning.
    Backoff,
    /// 监听套接字自身失效或参数错误：停止监听并优雅排空在途连接。
    /// Broken listener descriptor: stop accepting and drain active connections.
    Permanent,
}

pub(crate) fn classify_accept_error(error: &io::Error) -> AcceptErrorAction {
    match error.kind() {
        io::ErrorKind::ConnectionRefused
        | io::ErrorKind::ConnectionAborted
        | io::ErrorKind::ConnectionReset
        | io::ErrorKind::Interrupted
        | io::ErrorKind::WouldBlock
        | io::ErrorKind::TimedOut
        | io::ErrorKind::HostUnreachable
        | io::ErrorKind::NetworkUnreachable
        | io::ErrorKind::NetworkDown => return AcceptErrorAction::RetryImmediately,
        io::ErrorKind::OutOfMemory => return AcceptErrorAction::Backoff,
        io::ErrorKind::InvalidInput
        | io::ErrorKind::NotConnected
        | io::ErrorKind::BrokenPipe
        | io::ErrorKind::PermissionDenied
        | io::ErrorKind::AddrNotAvailable => return AcceptErrorAction::Permanent,
        _ => {}
    }
    #[cfg(unix)]
    if let Some(code) = error.raw_os_error() {
        if matches!(
            code,
            libc::ENOMEM | libc::ENFILE | libc::EMFILE | libc::ENOBUFS
        ) {
            return AcceptErrorAction::Backoff;
        }
        if matches!(
            code,
            libc::ECONNABORTED
                | libc::ECONNRESET
                | libc::ECONNREFUSED
                | libc::EINTR
                | libc::ETIMEDOUT
                | libc::EPROTO
                | libc::ENOPROTOOPT
                | libc::EHOSTDOWN
                | libc::EHOSTUNREACH
                | libc::EOPNOTSUPP
                | libc::ENETDOWN
                | libc::ENETUNREACH
        ) {
            return AcceptErrorAction::RetryImmediately;
        }
        #[cfg(target_os = "linux")]
        if code == libc::ENONET {
            return AcceptErrorAction::RetryImmediately;
        }
    }
    #[cfg(windows)]
    if let Some(code) = error.raw_os_error() {
        // WSAEMFILE (10024), WSAENOBUFS (10055)
        if matches!(code, 10024 | 10055) {
            return AcceptErrorAction::Backoff;
        }
        // Per-connection Winsock resets, aborts, network/host transient errors, and WSATRY_AGAIN
        if matches!(
            code,
            10004
                | 10035
                | 10050
                | 10051
                | 10052
                | 10053
                | 10054
                | 10060
                | 10061
                | 10064
                | 10065
                | 11002
        ) {
            return AcceptErrorAction::RetryImmediately;
        }
    }
    AcceptErrorAction::Permanent
}

async fn serve_with_listener<L: RpcAcceptListener>(
    listener: L,
    config: Arc<ServerConfig>,
    backend: Arc<dyn DbProxyBackend>,
    tenants: Arc<Vec<TenantBackend>>,
    mut shutdown: watch::Receiver<bool>,
    accept_backoff: Duration,
) -> Result<(), ServerError> {
    let mut connections = JoinSet::new();
    let slots = Arc::new(Semaphore::new(config.max_connections));
    let (conn_shutdown_tx, conn_shutdown_rx) = watch::channel(*shutdown.borrow());
    let mut accept_error: Option<ServerError> = None;
    loop {
        while let Some(joined) = connections.try_join_next() {
            if let Err(error) = joined {
                config.metrics.connection_failed();
                tracing::error!(%error, "DBProxy connection task panicked");
            }
        }
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(error) => match classify_accept_error(&error) {
                        AcceptErrorAction::RetryImmediately => {
                            tracing::debug!(%error, "DBProxy listener discarded transient peer accept error");
                            continue;
                        }
                        AcceptErrorAction::Backoff => {
                            tracing::warn!(%error, "DBProxy listener resource-constrained on accept; backing off");
                            tokio::select! {
                                changed = shutdown.changed() => {
                                    if changed.is_err() || *shutdown.borrow() {
                                        break;
                                    }
                                }
                                _ = sleep(accept_backoff) => {}
                            }
                            continue;
                        }
                        AcceptErrorAction::Permanent => {
                            tracing::error!(%error, "DBProxy listener failed permanently; draining active connections");
                            accept_error = Some(ServerError::Io(error));
                            break;
                        }
                    },
                };
                let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
                    config.metrics.connection_rejected();
                    drop(stream);
                    continue;
                };
                config.metrics.connection_opened();
                let slot = ConnectionSlot { _permit: permit, metrics: Arc::clone(&config.metrics) };
                let config = Arc::clone(&config);
                let backend = Arc::clone(&backend);
                let tenants = Arc::clone(&tenants);
                let connection_shutdown = conn_shutdown_rx.clone();
                connections.spawn(async move {
                    let _slot = slot;
                    let result = handle_connection(
                        stream,
                        Arc::clone(&config),
                        backend,
                        tenants,
                        connection_shutdown,
                    ).await;
                    if let Err(error) = result {
                        config.metrics.connection_failed();
                        tracing::warn!(%peer, %error, "DBProxy connection closed with an error");
                    }
                });
            }
        }
    }

    let _ = conn_shutdown_tx.send(true);
    let grace = config.shutdown_grace;
    if timeout(grace, async {
        while let Some(joined) = connections.join_next().await {
            if let Err(error) = joined {
                tracing::error!(%error, "DBProxy connection task panicked during shutdown");
            }
        }
    })
    .await
    .is_err()
    {
        connections.abort_all();
        while connections.join_next().await.is_some() {}
        tracing::warn!(?grace, "DBProxy connection shutdown grace expired");
    }
    if let Some(error) = accept_error {
        return Err(error);
    }
    Ok(())
}

#[derive(Debug, Error)]
enum ConnectionError {
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
    #[error("connection closed before the handshake")]
    ClosedBeforeHandshake,
    #[error("handshake timed out")]
    HandshakeTimeout,
    #[error("first frame was not a handshake")]
    MissingHandshake,
}

async fn handle_connection(
    mut stream: TcpStream,
    config: Arc<ServerConfig>,
    backend: Arc<dyn DbProxyBackend>,
    tenants: Arc<Vec<TenantBackend>>,
    shutdown: watch::Receiver<bool>,
) -> Result<(), ConnectionError> {
    stream.set_nodelay(true).map_err(ProtocolError::from)?;
    let handshake_limit = config.max_frame_bytes.min(MAX_HANDSHAKE_FRAME_BYTES);
    let first = timeout(
        config.handshake_timeout,
        read_message::<_, wire::ClientFrame>(&mut stream, handshake_limit),
    )
    .await
    .map_err(|_| ConnectionError::HandshakeTimeout)??
    .ok_or(ConnectionError::ClosedBeforeHandshake)?;
    let wire::client_frame::Body::Hello(hello) =
        first.body.ok_or(ConnectionError::MissingHandshake)?
    else {
        return Err(ConnectionError::MissingHandshake);
    };

    if hello.protocol_version != PROTOCOL_VERSION
        || !is_compatible_protocol_fingerprint(&hello.protocol_fingerprint)
    {
        config
            .metrics
            .handshake_rejected(HandshakeRejection::ProtocolMismatch);
        write_hello_rejection(
            &mut stream,
            config.max_frame_bytes,
            wire::ErrorCode::ProtocolMismatch,
            "DBProxy protocol version or fingerprint does not match",
        )
        .await?;
        return Ok(());
    }
    if hello.auth_token.len() > MAX_AUTH_TOKEN_BYTES {
        config
            .metrics
            .handshake_rejected(HandshakeRejection::Unauthorized);
        write_hello_rejection(
            &mut stream,
            config.max_frame_bytes,
            wire::ErrorCode::Unauthorized,
            "DBProxy authentication failed",
        )
        .await?;
        return Ok(());
    }
    let mut selected = None;
    for tenant in tenants.iter() {
        if constant_time_token_eq(tenant.token.as_bytes(), hello.auth_token.as_bytes()) {
            selected = Some(tenant);
        }
    }
    if (!tenants.is_empty() && selected.is_none())
        || (tenants.is_empty()
            && !constant_time_token_eq(config.auth_token.as_bytes(), hello.auth_token.as_bytes()))
    {
        config
            .metrics
            .handshake_rejected(HandshakeRejection::Unauthorized);
        write_hello_rejection(
            &mut stream,
            config.max_frame_bytes,
            wire::ErrorCode::Unauthorized,
            "DBProxy authentication failed",
        )
        .await?;
        return Ok(());
    }
    if hello.client_name.trim().is_empty() || hello.client_name.len() > MAX_CLIENT_NAME_BYTES {
        config
            .metrics
            .handshake_rejected(HandshakeRejection::InvalidClient);
        write_hello_rejection(
            &mut stream,
            config.max_frame_bytes,
            wire::ErrorCode::InvalidRequest,
            "DBProxy client name is empty or too long",
        )
        .await?;
        return Ok(());
    }
    if validate_capability_list(&hello.capabilities, "hello.capabilities").is_err()
        || validate_capability_list(&hello.required_capabilities, "hello.required_capabilities")
            .is_err()
    {
        config
            .metrics
            .handshake_rejected(HandshakeRejection::InvalidClient);
        write_hello_rejection(
            &mut stream,
            config.max_frame_bytes,
            wire::ErrorCode::InvalidRequest,
            "DBProxy client capability declaration is invalid",
        )
        .await?;
        return Ok(());
    }

    let mut tenant_slot = None;
    let tenant_id: Arc<str> = selected
        .map(|tenant| Arc::from(tenant.id.as_str()))
        .unwrap_or_else(|| Arc::from("default"));
    let (backend, request_metrics) = if let Some(tenant) = selected {
        let Ok(permit) = Arc::clone(&tenant.slots).try_acquire_owned() else {
            tenant.metrics.connection_rejected();
            write_hello_rejection(
                &mut stream,
                config.max_frame_bytes,
                wire::ErrorCode::StorageUnavailable,
                "Tenant connection capacity exhausted",
            )
            .await?;
            return Ok(());
        };
        tenant.metrics.connection_opened();
        tenant_slot = Some(ConnectionSlot {
            _permit: permit,
            metrics: Arc::clone(&tenant.metrics),
        });
        (Arc::clone(&tenant.backend), Arc::clone(&tenant.metrics))
    } else {
        (backend, Arc::clone(&config.metrics))
    };
    let _tenant_slot = tenant_slot;
    let mut server_capabilities = Vec::new();
    match config.service_mode {
        DbProxyServiceMode::Full => {
            if backend.supports_producer_watermark() {
                server_capabilities.push(PRODUCER_WATERMARK_CAPABILITY.to_string());
            }
            if backend.supports_lease_fencing() {
                server_capabilities.push(LEASE_FENCING_CAPABILITY.to_string());
            }
        }
        DbProxyServiceMode::LeaseAuthorityOnly => {
            if backend.supports_lease_fencing() {
                server_capabilities.push(LEASE_FENCING_CAPABILITY.to_string());
            }
        }
    }
    if let Some(missing) = hello
        .required_capabilities
        .iter()
        .find(|required| !server_capabilities.iter().any(|cap| cap == *required))
    {
        request_metrics.handshake_rejected(HandshakeRejection::UnsupportedCapability);
        write_hello_rejection(
            &mut stream,
            config.max_frame_bytes,
            wire::ErrorCode::UnsupportedCapability,
            &format!("DBProxy backend does not support required capability: {missing}"),
        )
        .await?;
        return Ok(());
    }
    let span = tenant_span(selected.map(|tenant| tenant.id.as_str()));
    let accepted = wire::ServerFrame {
        body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
            supports_outbox_relay: true,
            protocol_version: PROTOCOL_VERSION,
            protocol_fingerprint: hello.protocol_fingerprint.clone(),
            accepted: true,
            error: None,
            capabilities: server_capabilities,
        })),
    };
    write_message(&mut stream, &accepted, config.max_frame_bytes).await?;
    tracing::debug!(client_name = %hello.client_name, "DBProxy client authenticated");

    let (reader, writer) = stream.into_split();
    serve_requests(
        reader,
        writer,
        config,
        backend,
        tenant_id,
        request_metrics,
        shutdown,
    )
    .instrument(span)
    .await
}

/// 多租户时给请求处理与后台任务的日志加上租户名；单租户不加。
/// Span that tags every log line of one tenant's request handling and background workers. ERROR
/// level so it stays enabled whenever any event is: a span disabled by the filter would drop the
/// tenant from WARN/ERROR lines inside it. Single-tenant deployments get no span.
pub fn tenant_span(tenant: Option<&str>) -> tracing::Span {
    match tenant {
        Some(tenant) => tracing::error_span!("tenant", tenant = %tenant),
        None => tracing::Span::none(),
    }
}

struct AbortOnDrop<T>(Option<tokio::task::JoinHandle<T>>);

impl<T> AbortOnDrop<T> {
    fn new(handle: tokio::task::JoinHandle<T>) -> Self {
        Self(Some(handle))
    }

    async fn finish(mut self) -> Result<T, tokio::task::JoinError> {
        // Keep the JoinHandle inside `self.0` while awaiting so cancelling `finish().await`
        // (e.g. when shutdown grace expires) still triggers `Drop` -> `handle.abort()`.
        let handle = self.0.as_mut().expect("responder handle already finished");
        let result = handle.await;
        self.0 = None;
        result
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

struct WriterExitSignal(watch::Sender<bool>);

impl Drop for WriterExitSignal {
    fn drop(&mut self) {
        let _ = self.0.send(true);
    }
}

/// 一条连接上并发处理多个请求，响应按完成顺序返回并以 rpc_id 对应；
/// 涉及同一记录、操作或交易的请求按到达顺序执行。
/// Serve several requests of one connection concurrently. Responses return in completion order and are
/// matched by rpc_id; requests sharing a record, operation or trade run in arrival order.
async fn serve_requests(
    mut reader: OwnedReadHalf,
    writer: OwnedWriteHalf,
    config: Arc<ServerConfig>,
    backend: Arc<dyn DbProxyBackend>,
    tenant_id: Arc<str>,
    metrics: Arc<DbProxyMetrics>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), ConnectionError> {
    let limit = config.max_in_flight_per_connection;
    let permits = Arc::new(Semaphore::new(limit));
    let (responses, outgoing) = mpsc::channel(limit);
    let (writer_closed_tx, mut writer_closed_rx) = watch::channel(false);
    let write_timeout = config.shutdown_grace.max(Duration::from_secs(30));
    let responder = AbortOnDrop::new(tokio::spawn(
        write_responses(
            writer,
            outgoing,
            config.max_frame_bytes,
            write_timeout,
            writer_closed_tx,
        )
        .in_current_span(),
    ));
    let mut requests = JoinSet::new();
    let mut ordering = RequestOrdering::default();
    let read_result = loop {
        while let Some(joined) = requests.try_join_next() {
            log_request_panic(joined);
        }
        if *writer_closed_rx.borrow() {
            break Ok(());
        }
        let permit = tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break Ok(());
                }
                continue;
            }
            changed = writer_closed_rx.changed() => {
                if changed.is_err() || *writer_closed_rx.borrow() {
                    break Ok(());
                }
                continue;
            }
            permit = Arc::clone(&permits).acquire_owned() => {
                permit.expect("the request semaphore is never closed")
            }
        };
        let frame = tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break Ok(());
                }
                continue;
            }
            changed = writer_closed_rx.changed() => {
                if changed.is_err() || *writer_closed_rx.borrow() {
                    break Ok(());
                }
                continue;
            }
            frame = read_message::<_, wire::ClientFrame>(&mut reader, config.max_frame_bytes) => frame,
        };
        let frame = match frame {
            Ok(Some(frame)) => frame,
            Ok(None) => break Ok(()),
            Err(error) => break Err(ConnectionError::from(error)),
        };
        let Some(wire::client_frame::Body::Request(request)) = frame.body else {
            break Err(ConnectionError::MissingHandshake);
        };
        let admitted_at = std::time::Instant::now();
        #[cfg(feature = "acceptance-trace")]
        let response_trace = if tiangz_dbproxy_storage::acceptance_trace::enabled() {
            match request.body.as_ref() {
                Some(wire::request_envelope::Body::ApplyTransaction(tx)) => {
                    use sha2::{Digest, Sha256};
                    Some(format!("{:x}", Sha256::digest(tx.operation_id.as_bytes())))
                }
                _ => None,
            }
        } else {
            None
        };
        let operation = observability::RpcOperation::from_body(request.body.as_ref());
        let tracks_lease_unknown = is_lease_mutating_or_fenced_write(request.body.as_ref());
        // 先检查批大小上限再登记排序键，避免超限非法请求把成千上万个伪造键灌入 ordering.tails。
        // Validate batch/record counts before admitting order keys so oversized invalid requests cannot bloat ordering.tails.
        let (predecessors, completion) = if request_exceeds_ordering_limits(request.body.as_ref()) {
            (Vec::new(), None)
        } else {
            let (preds, done) = ordering.admit(order_keys(request.body.as_ref()));
            (preds, Some(done))
        };
        let backend = Arc::clone(&backend);
        let tenant_id = Arc::clone(&tenant_id);
        let metrics = Arc::clone(&metrics);
        let responses = responses.clone();
        let max_payload_bytes = config.max_payload_bytes;
        let service_mode = config.service_mode;
        let rpc_id = request.rpc_id;
        requests.spawn(
            async move {
                let _permit = permit;
                metrics.request_timings.record(
                    operation,
                    request_timing::RequestStage::Schedule,
                    admitted_at.elapsed(),
                );
                let ordered_at = std::time::Instant::now();
                for mut predecessor in predecessors {
                    // 前序请求结束时丢弃发送端，changed 随即返回错误。 / A finished predecessor drops its sender.
                    while predecessor.changed().await.is_ok() {}
                }
                metrics.request_timings.record(
                    operation,
                    request_timing::RequestStage::Order,
                    ordered_at.elapsed(),
                );
                let handler_at = std::time::Instant::now();
                let response = dispatch_isolated(
                    request,
                    backend.as_ref(),
                    tenant_id.as_ref(),
                    &metrics,
                    max_payload_bytes,
                    service_mode,
                )
                .await;
                metrics.request_timings.record(
                    operation,
                    request_timing::RequestStage::Handler,
                    handler_at.elapsed(),
                );
                drop(completion);
                #[cfg(feature = "acceptance-trace")]
                let response = (
                    response,
                    response_trace.map(|digest| ResponseTrace {
                        digest,
                        admitted_at,
                        handler_at,
                        queued_at: Instant::now(),
                    }),
                );
                // 写出任务已退出时连接已失效，记录后丢弃响应。 / The writer has failed, so the connection is gone.
                if responses.send(response).await.is_err() {
                    if tracks_lease_unknown {
                        metrics.lease_result_unknown();
                    }
                    tracing::debug!(
                        rpc_id,
                        "connection writer closed before response could be sent"
                    );
                }
            }
            .in_current_span(),
        );
    };
    // 已接收的请求都执行完并尽量写回响应，与逐个处理时收尾一致。
    // Finish every accepted request and try to write its response, as the sequential loop did.
    while let Some(joined) = requests.join_next().await {
        log_request_panic(joined);
    }
    drop(responses);
    let write_result = match responder.finish().await {
        Ok(result) => result.map_err(ConnectionError::from),
        Err(error) => {
            tracing::error!(%error, "DBProxy response writer panicked");
            Ok(())
        }
    };
    read_result.and(write_result)
}

/// 后端panic只让这一个请求失败并收到明确错误，同连接其他请求不受影响。
/// A backend panic fails only this request, with an explicit error; other requests of the connection continue.
async fn dispatch_isolated(
    request: wire::RequestEnvelope,
    backend: &dyn DbProxyBackend,
    tenant_id: &str,
    metrics: &DbProxyMetrics,
    max_payload_bytes: usize,
    service_mode: DbProxyServiceMode,
) -> wire::ServerFrame {
    let rpc_id = request.rpc_id;
    let mut dispatched = std::pin::pin!(dispatch(
        request,
        backend,
        tenant_id,
        metrics,
        max_payload_bytes,
        service_mode,
    ));
    let outcome = std::future::poll_fn(|context| {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            dispatched.as_mut().poll(context)
        })) {
            Ok(std::task::Poll::Ready(response)) => std::task::Poll::Ready(Some(response)),
            Ok(std::task::Poll::Pending) => std::task::Poll::Pending,
            Err(_) => std::task::Poll::Ready(None),
        }
    })
    .await;
    outcome.unwrap_or_else(|| {
        tracing::error!(rpc_id, "DBProxy request handler panicked");
        wire::ServerFrame {
            body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                rpc_id,
                error: Some(wire_error(
                    wire::ErrorCode::Internal,
                    "DBProxy request handler failed; the outcome is unknown, retry with the same idempotency key",
                    None,
                )),
                body: None,
            })),
        }
    })
}

#[cfg(not(feature = "acceptance-trace"))]
type OutgoingResponse = wire::ServerFrame;
#[cfg(feature = "acceptance-trace")]
type OutgoingResponse = (wire::ServerFrame, Option<ResponseTrace>);
#[cfg(feature = "acceptance-trace")]
struct ResponseTrace {
    digest: String,
    admitted_at: Instant,
    handler_at: Instant,
    queued_at: Instant,
}

fn is_read_only_response_body(body: &wire::response_envelope::Body) -> bool {
    use wire::response_envelope::Body;
    match body {
        Body::LoadSnapshot(_)
        | Body::LoadMultiSnapshot(_)
        | Body::LoadTransaction(_)
        | Body::LoadMultiTransaction(_)
        | Body::LoadTrade(_)
        | Body::LoadTradeTransaction(_)
        | Body::GetProducerStreamResult(_)
        | Body::GetLease(_) => true,
        Body::SaveSnapshot(_)
        | Body::SaveMultiSnapshot(_)
        | Body::EnqueueSnapshot(_)
        | Body::EnqueueMultiSnapshot(_)
        | Body::ApplyTransaction(_)
        | Body::ApplyMultiTransaction(_)
        | Body::CommitRecords(_)
        | Body::ApplyTradeTransaction(_)
        | Body::OpenProducerStream(_)
        | Body::WriteProducerMultiTransaction(_)
        | Body::SkipProducerStreamSeq(_)
        | Body::AdvanceProducerWatermark(_)
        | Body::SealProducerEpoch(_)
        | Body::RotateProducerStreamEra(_)
        | Body::AcquireLease(_)
        | Body::ActivateLease(_)
        | Body::RenewLease(_)
        | Body::ReleaseLease(_)
        | Body::RotateLeaseAuthorityEra(_) => false,
    }
}

async fn write_responses(
    mut writer: OwnedWriteHalf,
    mut outgoing: mpsc::Receiver<OutgoingResponse>,
    maximum: usize,
    write_timeout: Duration,
    writer_closed: watch::Sender<bool>,
) -> Result<(), ProtocolError> {
    let _closed_signal = WriterExitSignal(writer_closed);
    while let Some(response) = outgoing.recv().await {
        #[cfg(feature = "acceptance-trace")]
        let (response, trace) = response;
        #[cfg(feature = "acceptance-trace")]
        let write_at = Instant::now();
        let actual_len = encoded_frame_len(&response);
        let frame_to_send = if actual_len > maximum {
            if let Some(wire::server_frame::Body::Response(envelope)) = &response.body {
                if envelope
                    .body
                    .as_ref()
                    .is_some_and(is_read_only_response_body)
                {
                    tracing::warn!(
                        rpc_id = envelope.rpc_id,
                        actual_len,
                        maximum,
                        "DBProxy read response exceeded max_frame_bytes; returning error response without closing connection"
                    );
                    wire::ServerFrame {
                        body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                            rpc_id: envelope.rpc_id,
                            error: Some(wire_error(
                                wire::ErrorCode::InvalidRequest,
                                &format!(
                                    "DBProxy response exceeds max_frame_bytes ({actual_len} > {maximum})"
                                ),
                                None,
                            )),
                            body: None,
                        })),
                    }
                } else {
                    // Committed write responses must NOT be downgraded to InvalidRequest (which tells the SDK
                    // the write definitely did not commit); let write_message fail and close the connection
                    // so the caller sees unknown outcome and retries idempotently.
                    tracing::error!(
                        rpc_id = envelope.rpc_id,
                        actual_len,
                        maximum,
                        "DBProxy committed/non-read response exceeded max_frame_bytes; closing connection"
                    );
                    response
                }
            } else {
                response
            }
        } else {
            response
        };
        match tokio::time::timeout(
            write_timeout,
            write_message(&mut writer, &frame_to_send, maximum),
        )
        .await
        {
            Ok(result) => result?,
            Err(_) => {
                return Err(ProtocolError::Io(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!(
                        "DBProxy response write timed out after {}ms",
                        write_timeout.as_millis()
                    ),
                )));
            }
        }
        #[cfg(feature = "acceptance-trace")]
        if let Some(t) = trace {
            let finished_at = Instant::now();
            tracing::info!(
                "ACCEPTANCE_TX_RESPONSE {}",
                serde_json::json!({
                    "schema_version":1,"operation_sha256":t.digest,
                    "handler_begin_us":t.handler_at.duration_since(t.admitted_at).as_micros(),
                    "queued_us":t.queued_at.duration_since(t.admitted_at).as_micros(),
                    "write_begin_us":write_at.duration_since(t.admitted_at).as_micros(),
                    "write_end_us":finished_at.duration_since(t.admitted_at).as_micros()
                })
            );
        }
    }
    Ok(())
}

fn request_exceeds_ordering_limits(body: Option<&wire::request_envelope::Body>) -> bool {
    use wire::request_envelope::Body;
    match body {
        None => true,
        Some(Body::LoadMultiSnapshot(r)) => {
            r.records.is_empty() || r.records.len() > MAX_BATCH_LOAD_RECORDS
        }
        Some(Body::SaveSnapshot(r)) => r.lease_fences.len() > MAX_LEASE_FENCES,
        Some(Body::SaveMultiSnapshot(r)) => {
            r.writes.is_empty()
                || r.writes.len() > MAX_BATCH_SNAPSHOT_WRITES
                || r.lease_fences.len() > MAX_LEASE_FENCES
                || r.writes
                    .iter()
                    .any(|w| w.lease_fences.len() > MAX_LEASE_FENCES)
        }
        Some(Body::EnqueueMultiSnapshot(r)) => {
            r.writes.is_empty() || r.writes.len() > MAX_BATCH_SNAPSHOT_WRITES
        }
        Some(Body::ApplyTransaction(r)) => r.lease_fences.len() > MAX_LEASE_FENCES,
        Some(Body::ApplyMultiTransaction(r)) => {
            r.writes.is_empty()
                || r.writes.len() > MAX_TRANSACTION_RECORDS
                || r.lease_fences.len() > MAX_LEASE_FENCES
        }
        Some(Body::CommitRecords(r)) => {
            r.writes.is_empty()
                || r.writes.len() > MAX_TRANSACTION_RECORDS
                || r.appends.len() > MAX_TRANSACTION_RECORDS
                || r.outbox_events.len() > MAX_OUTBOX_EVENTS
                || r.lease_fences.len() > MAX_LEASE_FENCES
        }
        Some(Body::LoadMultiTransaction(r)) => {
            r.records.is_empty() || r.records.len() > MAX_TRANSACTION_RECORDS
        }
        Some(Body::ApplyTradeTransaction(r)) => {
            r.writes.is_empty()
                || r.writes.len() > MAX_TRANSACTION_RECORDS
                || r.ledger_postings.len() > MAX_LEDGER_POSTINGS
                || r.outbox_events.len() > MAX_OUTBOX_EVENTS
        }
        Some(Body::WriteProducerMultiTransaction(r)) => {
            r.writes.is_empty()
                || r.writes.len() > MAX_TRANSACTION_RECORDS
                || r.lease_fences.len() > MAX_LEASE_FENCES
        }
        _ => false,
    }
}

fn log_request_panic(joined: Result<(), tokio::task::JoinError>) {
    if let Err(error) = joined {
        tracing::error!(%error, "DBProxy request task panicked");
    }
}

/// 请求排序键：同一连接上共享任一键的请求按到达顺序执行。
/// Ordering key: requests of one connection that share any key run in arrival order.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
enum OrderKey {
    Record(String, String),
    Operation(String),
    Trade(String),
    Producer(String),
    ProducerAuthority,
    LeaseResource(String, String),
    LeaseAuthority,
}

fn order_keys(body: Option<&wire::request_envelope::Body>) -> HashSet<OrderKey> {
    use wire::request_envelope::Body;
    fn record(keys: &mut HashSet<OrderKey>, record: Option<&wire::RecordKey>) {
        if let Some(record) = record {
            keys.insert(OrderKey::Record(
                record.namespace.clone(),
                record.key.clone(),
            ));
        }
    }
    fn operation(keys: &mut HashSet<OrderKey>, operation_id: &str) {
        keys.insert(OrderKey::Operation(operation_id.to_string()));
    }
    fn lease_fences(keys: &mut HashSet<OrderKey>, fences: &[wire::LeaseFenceToken]) {
        for fence in fences {
            keys.insert(OrderKey::LeaseResource(
                fence.resource_type.clone(),
                fence.resource_id.clone(),
            ));
        }
    }
    let mut keys = HashSet::new();
    match body {
        None => {}
        Some(Body::LoadSnapshot(request)) => record(&mut keys, request.record.as_ref()),
        Some(Body::LoadMultiSnapshot(request)) => {
            for item in &request.records {
                record(&mut keys, Some(item));
            }
        }
        Some(Body::SaveSnapshot(request)) => {
            record(&mut keys, request.record.as_ref());
            lease_fences(&mut keys, &request.lease_fences);
        }
        Some(Body::SaveMultiSnapshot(request)) => {
            lease_fences(&mut keys, &request.lease_fences);
            for write in &request.writes {
                record(&mut keys, write.record.as_ref());
                lease_fences(&mut keys, &write.lease_fences);
            }
        }
        Some(Body::EnqueueSnapshot(request)) => {
            record(
                &mut keys,
                request
                    .write
                    .as_ref()
                    .and_then(|write| write.record.as_ref()),
            );
        }
        Some(Body::EnqueueMultiSnapshot(request)) => {
            for write in &request.writes {
                record(&mut keys, write.record.as_ref());
            }
        }
        Some(Body::ApplyTransaction(request)) => {
            operation(&mut keys, &request.operation_id);
            record(&mut keys, request.record.as_ref());
            lease_fences(&mut keys, &request.lease_fences);
        }
        Some(Body::LoadTransaction(request)) => {
            operation(&mut keys, &request.operation_id);
            record(&mut keys, request.record.as_ref());
        }
        Some(Body::ApplyMultiTransaction(request)) => {
            operation(&mut keys, &request.operation_id);
            lease_fences(&mut keys, &request.lease_fences);
            for write in &request.writes {
                record(&mut keys, write.record.as_ref());
            }
        }
        Some(Body::CommitRecords(request)) => {
            operation(&mut keys, &request.operation_id);
            lease_fences(&mut keys, &request.lease_fences);
            for write in &request.writes {
                record(&mut keys, write.record.as_ref());
            }
        }
        Some(Body::LoadMultiTransaction(request)) => {
            operation(&mut keys, &request.operation_id);
            for item in &request.records {
                record(&mut keys, Some(item));
            }
        }
        Some(Body::ApplyTradeTransaction(request)) => {
            operation(&mut keys, &request.operation_id);
            if let Some(transition) = &request.transition {
                keys.insert(OrderKey::Trade(transition.trade_id.clone()));
            }
            for write in &request.writes {
                record(&mut keys, write.record.as_ref());
            }
        }
        Some(Body::LoadTrade(request)) => {
            keys.insert(OrderKey::Trade(request.trade_id.clone()));
        }
        Some(Body::LoadTradeTransaction(request)) => {
            operation(&mut keys, &request.operation_id);
            keys.insert(OrderKey::Trade(request.trade_id.clone()));
        }
        Some(Body::OpenProducerStream(request)) => {
            keys.insert(OrderKey::Producer(request.producer_id.clone()));
        }
        Some(Body::WriteProducerMultiTransaction(request)) => {
            keys.insert(OrderKey::Producer(request.producer_id.clone()));
            lease_fences(&mut keys, &request.lease_fences);
            if let Ok(op_id) =
                format_producer_operation_id(&request.producer_id, request.epoch, request.seq)
            {
                operation(&mut keys, &op_id);
            }
            for write in &request.writes {
                record(&mut keys, write.record.as_ref());
            }
        }
        Some(Body::GetProducerStreamResult(request)) => {
            keys.insert(OrderKey::Producer(request.producer_id.clone()));
        }
        Some(Body::SkipProducerStreamSeq(request)) => {
            keys.insert(OrderKey::Producer(request.producer_id.clone()));
        }
        Some(Body::AdvanceProducerWatermark(request)) => {
            keys.insert(OrderKey::Producer(request.producer_id.clone()));
        }
        Some(Body::SealProducerEpoch(request)) => {
            keys.insert(OrderKey::Producer(request.producer_id.clone()));
        }
        Some(Body::RotateProducerStreamEra(_)) => {
            keys.insert(OrderKey::ProducerAuthority);
        }
        Some(Body::AcquireLease(request)) => {
            keys.insert(OrderKey::LeaseResource(
                request.resource_type.clone(),
                request.resource_id.clone(),
            ));
        }
        Some(Body::ActivateLease(request)) => {
            keys.insert(OrderKey::LeaseResource(
                request.resource_type.clone(),
                request.resource_id.clone(),
            ));
        }
        Some(Body::RenewLease(request)) => {
            keys.insert(OrderKey::LeaseResource(
                request.resource_type.clone(),
                request.resource_id.clone(),
            ));
        }
        Some(Body::ReleaseLease(request)) => {
            keys.insert(OrderKey::LeaseResource(
                request.resource_type.clone(),
                request.resource_id.clone(),
            ));
        }
        Some(Body::GetLease(request)) => {
            keys.insert(OrderKey::LeaseResource(
                request.resource_type.clone(),
                request.resource_id.clone(),
            ));
        }
        Some(Body::RotateLeaseAuthorityEra(_)) => {
            keys.insert(OrderKey::LeaseAuthority);
        }
    }
    keys
}

const ORDERING_PRUNE_FLOOR: usize = 1_024;

fn is_lease_mutating_or_fenced_write(body: Option<&wire::request_envelope::Body>) -> bool {
    use wire::request_envelope::Body;
    match body {
        Some(
            Body::AcquireLease(_)
            | Body::ActivateLease(_)
            | Body::RenewLease(_)
            | Body::ReleaseLease(_)
            | Body::RotateLeaseAuthorityEra(_),
        ) => true,
        Some(Body::SaveSnapshot(r)) => !r.lease_fences.is_empty(),
        Some(Body::SaveMultiSnapshot(r)) => {
            !r.lease_fences.is_empty() || r.writes.iter().any(|w| !w.lease_fences.is_empty())
        }
        Some(Body::ApplyTransaction(r)) => !r.lease_fences.is_empty(),
        Some(Body::ApplyMultiTransaction(r)) => !r.lease_fences.is_empty(),
        Some(Body::CommitRecords(r)) => !r.lease_fences.is_empty(),
        Some(Body::WriteProducerMultiTransaction(r)) => !r.lease_fences.is_empty(),
        _ => false,
    }
}

/// 每个键只记住最后一个请求的完成信号；请求结束时丢弃发送端。
/// Remembers only the completion signal of the latest request per key; a request drops its sender when done.
struct RequestOrdering {
    tails: HashMap<OrderKey, watch::Receiver<()>>,
    /// 同连接上最新一次 `RotateProducerStreamEra` 的屏障尾节点；与所有 `Producer` 请求互为先后屏障。
    /// Latest `RotateProducerStreamEra` barrier tail on this connection; serializes with all `Producer` requests.
    producer_authority_tail: Option<watch::Receiver<()>>,
    /// 同连接上最新一次 `RotateLeaseAuthorityEra` 的屏障尾节点；与所有 `LeaseResource` 请求互为先后屏障。
    /// Latest `RotateLeaseAuthorityEra` barrier tail on this connection; serializes with all `LeaseResource` requests.
    lease_authority_tail: Option<watch::Receiver<()>>,
    prune_at: usize,
}

impl Default for RequestOrdering {
    fn default() -> Self {
        Self {
            tails: HashMap::new(),
            producer_authority_tail: None,
            lease_authority_tail: None,
            prune_at: ORDERING_PRUNE_FLOOR,
        }
    }
}

impl RequestOrdering {
    /// 返回尚未结束的前序请求，以及本请求结束时要丢弃的完成信号。
    /// Returns unfinished predecessors and this request's completion signal, dropped when it finishes.
    fn admit(&mut self, keys: HashSet<OrderKey>) -> (Vec<watch::Receiver<()>>, watch::Sender<()>) {
        let (completion, done) = watch::channel(());
        let mut predecessors = Vec::new();
        let push_unique = |list: &mut Vec<watch::Receiver<()>>, candidate: watch::Receiver<()>| {
            if candidate.has_changed().is_ok()
                && !list.iter().any(|known| known.same_channel(&candidate))
            {
                list.push(candidate);
            }
        };
        let is_producer_authority_barrier = keys.contains(&OrderKey::ProducerAuthority);
        let touches_producer = keys.iter().any(|key| matches!(key, OrderKey::Producer(_)));
        if is_producer_authority_barrier {
            for (existing_key, tail) in &self.tails {
                if matches!(existing_key, OrderKey::Producer(_)) {
                    push_unique(&mut predecessors, tail.clone());
                }
            }
            if let Some(previous_barrier) = self.producer_authority_tail.replace(done.clone()) {
                push_unique(&mut predecessors, previous_barrier);
            }
        } else if touches_producer && let Some(barrier) = self.producer_authority_tail.as_ref() {
            if barrier.has_changed().is_ok() {
                push_unique(&mut predecessors, barrier.clone());
            } else {
                self.producer_authority_tail = None;
            }
        }
        let is_authority_barrier = keys.contains(&OrderKey::LeaseAuthority);
        let touches_lease_resource = keys
            .iter()
            .any(|key| matches!(key, OrderKey::LeaseResource(_, _)));
        if is_authority_barrier {
            // `RotateLeaseAuthorityEra` 必须等待同连接上所有未完成的单资源租约/受保护写完成，并阻挡后续同连接租约请求。
            // `RotateLeaseAuthorityEra` acts as a barrier over all in-flight and subsequent lease-resource RPCs on this connection.
            for (existing_key, tail) in &self.tails {
                if matches!(existing_key, OrderKey::LeaseResource(_, _)) {
                    push_unique(&mut predecessors, tail.clone());
                }
            }
            if let Some(previous_barrier) = self.lease_authority_tail.replace(done.clone()) {
                push_unique(&mut predecessors, previous_barrier);
            }
        } else if touches_lease_resource && let Some(barrier) = self.lease_authority_tail.as_ref() {
            if barrier.has_changed().is_ok() {
                push_unique(&mut predecessors, barrier.clone());
            } else {
                self.lease_authority_tail = None;
            }
        }
        for key in keys {
            if let Some(previous) = self.tails.insert(key, done.clone()) {
                push_unique(&mut predecessors, previous);
            }
        }
        if self.tails.len() > self.prune_at {
            self.tails.retain(|_, tail| tail.has_changed().is_ok());
            self.prune_at = (self.tails.len() * 2).max(ORDERING_PRUNE_FLOOR);
        }
        (predecessors, completion)
    }
}

async fn write_hello_rejection(
    stream: &mut TcpStream,
    maximum: usize,
    code: wire::ErrorCode,
    message: &str,
) -> Result<(), ProtocolError> {
    write_message(
        stream,
        &wire::ServerFrame {
            body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                supports_outbox_relay: false,
                protocol_version: PROTOCOL_VERSION,
                protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                accepted: false,
                error: Some(wire_error(code, message, None)),
                capabilities: Vec::new(),
            })),
        },
        maximum,
    )
    .await
}

struct InFlightRequest<'a>(Option<&'a DbProxyMetrics>);
impl Drop for InFlightRequest<'_> {
    fn drop(&mut self) {
        if let Some(metrics) = self.0 {
            metrics.request_abandoned();
        }
    }
}

async fn dispatch(
    request: wire::RequestEnvelope,
    backend: &dyn DbProxyBackend,
    tenant_id: &str,
    metrics: &DbProxyMetrics,
    max_payload_bytes: usize,
    service_mode: DbProxyServiceMode,
) -> wire::ServerFrame {
    let rpc_id = request.rpc_id;
    let operation = RpcOperation::from_body(request.body.as_ref());
    let tracks_lease_unknown = is_lease_mutating_or_fenced_write(request.body.as_ref());
    let record_count = RpcOperation::record_count(request.body.as_ref());
    let payload_bytes = RpcOperation::payload_bytes(request.body.as_ref());
    let started_at = Instant::now();
    metrics.request_started();
    let mut in_flight = InFlightRequest(Some(metrics));
    let result = dispatch_body(
        request.body,
        backend,
        tenant_id,
        metrics,
        max_payload_bytes,
        service_mode,
    )
    .await;
    let error_code = result.as_ref().err().map(|failure| failure.code);
    if let Some(code) = error_code {
        metrics.lease_error_observed(code);
        if tracks_lease_unknown
            && matches!(
                code,
                wire::ErrorCode::StorageUnavailable | wire::ErrorCode::Internal
            )
        {
            metrics.lease_result_unknown();
        }
    }
    metrics.request_finished(
        operation,
        record_count,
        payload_bytes,
        started_at.elapsed(),
        error_code,
    );
    in_flight.0 = None;
    tracing::debug!(
        rpc_id,
        operation = operation.name(),
        record_count,
        result = if error_code.is_some() { "error" } else { "ok" },
        duration_ms = started_at.elapsed().as_secs_f64() * 1000.0,
        "DBProxy RPC completed"
    );
    let response = match result {
        Ok(body) => wire::ResponseEnvelope {
            rpc_id,
            error: None,
            body: Some(body),
        },
        Err(failure) => wire::ResponseEnvelope {
            rpc_id,
            error: Some(wire_error(
                failure.code,
                &failure.public_message,
                failure.actual_revision,
            )),
            body: None,
        },
    };
    wire::ServerFrame {
        body: Some(wire::server_frame::Body::Response(response)),
    }
}

// 零下限允许缺失；正下限要求实际记录达到该版本。
// Zero allows absence; a positive fence requires an existing sufficiently new record.
fn meets_read_fence(snapshot: &Option<SnapshotEnvelope>, minimum: u64) -> bool {
    minimum == 0 || snapshot.as_ref().is_some_and(|s| s.revision.0 >= minimum)
}

fn require_read_fence(snapshot: &Option<SnapshotEnvelope>, minimum: u64) -> Result<(), RpcFailure> {
    if meets_read_fence(snapshot, minimum) {
        return Ok(());
    }
    Err(RpcFailure {
        code: wire::ErrorCode::StorageUnavailable,
        public_message: "committed snapshot has not reached the requested revision; retry the read"
            .into(),
        actual_revision: snapshot.as_ref().map(|s| s.revision.0),
    })
}

async fn dispatch_body(
    body: Option<wire::request_envelope::Body>,
    backend: &dyn DbProxyBackend,
    tenant_id: &str,
    metrics: &DbProxyMetrics,
    max_payload_bytes: usize,
    service_mode: DbProxyServiceMode,
) -> Result<wire::response_envelope::Body, RpcFailure> {
    let body = body.ok_or_else(|| RpcFailure::invalid("request body is missing"))?;
    if service_mode == DbProxyServiceMode::LeaseAuthorityOnly
        && !matches!(
            body,
            wire::request_envelope::Body::AcquireLease(_)
                | wire::request_envelope::Body::ActivateLease(_)
                | wire::request_envelope::Body::RenewLease(_)
                | wire::request_envelope::Body::ReleaseLease(_)
                | wire::request_envelope::Body::GetLease(_)
                | wire::request_envelope::Body::RotateLeaseAuthorityEra(_)
        )
    {
        return Err(RpcFailure {
            code: wire::ErrorCode::UnsupportedCapability,
            public_message:
                "service is running in lease_authority_only mode; data-plane RPCs are disabled"
                    .to_string(),
            actual_revision: None,
        });
    }
    match body {
        wire::request_envelope::Body::LoadSnapshot(request) => {
            let record = request
                .record
                .ok_or_else(|| RpcFailure::invalid("load_snapshot.record is missing"))?
                .try_into()
                .map_err(RpcFailure::from_protocol)?;
            let mut snapshot = if request.allow_stale {
                backend.load_cached(&record).await
            } else {
                backend.load(&record).await
            }
            .map_err(RpcFailure::from_backend)?;
            let minimum = request.min_revision.unwrap_or(0);
            if request.allow_stale && !meets_read_fence(&snapshot, minimum) {
                snapshot = backend
                    .load(&record)
                    .await
                    .map_err(RpcFailure::from_backend)?;
            }
            require_read_fence(&snapshot, minimum)?;
            Ok(wire::response_envelope::Body::LoadSnapshot(
                wire::LoadSnapshotResponse {
                    snapshot: snapshot.as_ref().map(Into::into),
                },
            ))
        }
        wire::request_envelope::Body::LoadMultiSnapshot(request) => {
            if request.records.is_empty() {
                return Err(RpcFailure::invalid("load_multi_snapshot.records is empty"));
            }
            if request.records.len() > tiangz_dbproxy_protocol::MAX_BATCH_LOAD_RECORDS {
                return Err(RpcFailure::invalid(
                    "load_multi_snapshot.records exceeds the record limit",
                ));
            }
            let records = request
                .records
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<RecordKey>, _>>()
                .map_err(RpcFailure::from_protocol)?;
            if records.iter().collect::<HashSet<_>>().len() != records.len() {
                return Err(RpcFailure::invalid(
                    "load_multi_snapshot.records contains duplicates",
                ));
            }
            if !request.min_revisions.is_empty() && request.min_revisions.len() != records.len() {
                return Err(RpcFailure::invalid(
                    "min_revisions must be empty or match records",
                ));
            }
            let minima = if request.min_revisions.is_empty() {
                vec![0; records.len()]
            } else {
                request.min_revisions
            };
            let mut snapshots = if request.allow_stale {
                backend.load_cached_multi(&records).await
            } else {
                backend.load_multi(&records).await
            }
            .map_err(RpcFailure::from_backend)?;
            if request.allow_stale
                && snapshots
                    .iter()
                    .zip(&minima)
                    .any(|(s, m)| !meets_read_fence(s, *m))
            {
                // 任一栅栏不满足时整批回源，不能混合两次读取的结果。
                // Fall back as a whole batch rather than merging snapshots from two reads.
                snapshots = backend
                    .load_multi(&records)
                    .await
                    .map_err(RpcFailure::from_backend)?;
            }
            for (snapshot, minimum) in snapshots.iter().zip(minima) {
                require_read_fence(snapshot, minimum)?;
            }
            if snapshots.len() != records.len() {
                return Err(RpcFailure::internal(
                    "backend returned a mismatched batch load result",
                ));
            }
            Ok(wire::response_envelope::Body::LoadMultiSnapshot(
                wire::LoadMultiSnapshotResponse {
                    entries: snapshots
                        .iter()
                        .map(|snapshot| wire::LoadMultiSnapshotEntry {
                            snapshot: snapshot.as_ref().map(Into::into),
                        })
                        .collect(),
                },
            ))
        }
        wire::request_envelope::Body::SaveSnapshot(request) => {
            validate_payload_size(
                "save_snapshot.payload",
                request.payload.len(),
                max_payload_bytes,
            )?;
            let lease_fences = parse_wire_lease_fences(&request.lease_fences)
                .map_err(RpcFailure::from_protocol)?;
            if !lease_fences.is_empty() {
                require_lease_fencing_capability(backend)?;
            }
            let request = request.try_into().map_err(RpcFailure::from_protocol)?;
            let outcome = if lease_fences.is_empty() {
                backend.save(request).await
            } else {
                backend
                    .save_with_lease_fences(tenant_id, request, &lease_fences)
                    .await
            }
            .map_err(RpcFailure::from_backend)?;
            let (disposition, revision) = snapshot_outcome(outcome);
            Ok(wire::response_envelope::Body::SaveSnapshot(
                wire::SaveSnapshotResponse {
                    disposition: disposition.into(),
                    revision: revision.0,
                },
            ))
        }
        wire::request_envelope::Body::SaveMultiSnapshot(request) => {
            if request.writes.is_empty() {
                return Err(RpcFailure::invalid("save_multi_snapshot.writes is empty"));
            }
            if request.writes.len() > tiangz_dbproxy_protocol::MAX_BATCH_SNAPSHOT_WRITES {
                return Err(RpcFailure::invalid(
                    "save_multi_snapshot.writes exceeds the record limit",
                ));
            }
            let batch_fences = parse_wire_lease_fences(&request.lease_fences)
                .map_err(RpcFailure::from_protocol)?;
            let mut per_item_fences = Vec::with_capacity(request.writes.len());
            for write in &request.writes {
                per_item_fences.push(
                    parse_wire_lease_fences(&write.lease_fences)
                        .map_err(RpcFailure::from_protocol)?,
                );
            }
            let has_any_fences =
                !batch_fences.is_empty() || per_item_fences.iter().any(|items| !items.is_empty());
            if has_any_fences {
                require_lease_fencing_capability(backend)?;
            }
            let writes = request
                .writes
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<SnapshotWrite>, _>>()
                .map_err(RpcFailure::from_protocol)?;
            validate_snapshot_write_batch(&writes)?;
            validate_snapshot_payloads(&writes, max_payload_bytes)?;
            let expected_count = writes.len();
            let outcomes = if has_any_fences {
                backend
                    .save_multi_with_lease_fences(
                        tenant_id,
                        writes,
                        &batch_fences,
                        &per_item_fences,
                    )
                    .await
            } else {
                backend.save_multi(writes).await
            }
            .map_err(RpcFailure::from_backend)?;
            if outcomes.len() != expected_count {
                return Err(RpcFailure::internal(
                    "backend returned a mismatched batch save result",
                ));
            }
            let entries = outcomes
                .into_iter()
                .map(|outcome| match outcome {
                    Ok(outcome) => {
                        let (disposition, revision) = snapshot_outcome(outcome);
                        wire::SaveMultiSnapshotEntry {
                            result: Some(wire::SaveSnapshotResponse {
                                disposition: disposition.into(),
                                revision: revision.0,
                            }),
                            error: None,
                        }
                    }
                    Err(error) => {
                        let failure = RpcFailure::from_backend(error);
                        metrics.lease_error_observed(failure.code);
                        wire::SaveMultiSnapshotEntry {
                            result: None,
                            error: Some(failure.into_wire()),
                        }
                    }
                })
                .collect::<Vec<_>>();
            Ok(wire::response_envelope::Body::SaveMultiSnapshot(
                wire::SaveMultiSnapshotResponse { entries },
            ))
        }
        wire::request_envelope::Body::EnqueueSnapshot(request) => {
            let wire_write = request
                .write
                .ok_or_else(|| RpcFailure::invalid("enqueue_snapshot.write is missing"))?;
            if !wire_write.lease_fences.is_empty() {
                return Err(RpcFailure::invalid(
                    "enqueue_snapshot does not support same-transaction lease_fences",
                ));
            }
            let request: SnapshotWrite =
                wire_write.try_into().map_err(RpcFailure::from_protocol)?;
            validate_payload_size(
                "enqueue_snapshot.payload",
                request.payload.len(),
                max_payload_bytes,
            )?;
            backend
                .enqueue_snapshot(request)
                .await
                .map_err(RpcFailure::from_backend)?;
            Ok(wire::response_envelope::Body::EnqueueSnapshot(
                wire::EnqueueSnapshotResponse { accepted: true },
            ))
        }
        wire::request_envelope::Body::EnqueueMultiSnapshot(request) => {
            if request.writes.is_empty() {
                return Err(RpcFailure::invalid(
                    "enqueue_multi_snapshot.writes is empty",
                ));
            }
            if request.writes.len() > tiangz_dbproxy_protocol::MAX_BATCH_SNAPSHOT_WRITES {
                return Err(RpcFailure::invalid(
                    "enqueue_multi_snapshot.writes exceeds the record limit",
                ));
            }
            if request
                .writes
                .iter()
                .any(|write| !write.lease_fences.is_empty())
            {
                return Err(RpcFailure::invalid(
                    "enqueue_multi_snapshot does not support same-transaction lease_fences",
                ));
            }
            let writes = request
                .writes
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<SnapshotWrite>, _>>()
                .map_err(RpcFailure::from_protocol)?;
            validate_snapshot_write_batch(&writes)?;
            validate_snapshot_payloads(&writes, max_payload_bytes)?;
            let expected_count = writes.len();
            let outcomes = backend
                .enqueue_multi_snapshot(writes)
                .await
                .map_err(RpcFailure::from_backend)?;
            if outcomes.len() != expected_count {
                return Err(RpcFailure::internal(
                    "backend returned a mismatched batch enqueue result",
                ));
            }
            let entries = outcomes
                .into_iter()
                .map(|outcome| match outcome {
                    Ok(()) => wire::EnqueueMultiSnapshotEntry {
                        accepted: true,
                        error: None,
                    },
                    Err(error) => wire::EnqueueMultiSnapshotEntry {
                        accepted: false,
                        error: Some(RpcFailure::from_backend(error).into_wire()),
                    },
                })
                .collect::<Vec<_>>();
            Ok(wire::response_envelope::Body::EnqueueMultiSnapshot(
                wire::EnqueueMultiSnapshotResponse { entries },
            ))
        }
        wire::request_envelope::Body::ApplyTransaction(request) => {
            reject_reserved_producer_operation_id(&request.operation_id)
                .map_err(RpcFailure::from_store)?;
            validate_payload_size(
                "apply_transaction.payload",
                request.payload.len(),
                max_payload_bytes,
            )?;
            validate_payload_size(
                "apply_transaction.result",
                request.result.len(),
                max_payload_bytes,
            )?;
            let lease_fences = parse_wire_lease_fences(&request.lease_fences)
                .map_err(RpcFailure::from_protocol)?;
            if !lease_fences.is_empty() {
                require_lease_fencing_capability(backend)?;
            }
            let request = request.try_into().map_err(RpcFailure::from_protocol)?;
            let outcome = if lease_fences.is_empty() {
                backend.apply_transaction(request).await
            } else {
                backend
                    .apply_transaction_with_lease_fences(tenant_id, request, &lease_fences)
                    .await
            }
            .map_err(RpcFailure::from_backend)?;
            let (disposition, revision, result) = transaction_outcome(outcome);
            Ok(wire::response_envelope::Body::ApplyTransaction(
                wire::ApplyTransactionResponse {
                    disposition: disposition.into(),
                    new_revision: revision.0,
                    result,
                },
            ))
        }
        wire::request_envelope::Body::LoadTransaction(request) => {
            validate_text_field(
                "load_transaction.operation_id",
                &request.operation_id,
                tiangz_dbproxy_protocol::MAX_IDEMPOTENCY_KEY_BYTES,
            )?;
            reject_reserved_producer_operation_id(&request.operation_id)
                .map_err(RpcFailure::from_store)?;
            let record = request
                .record
                .ok_or_else(|| RpcFailure::invalid("load_transaction.record is missing"))?
                .try_into()
                .map_err(RpcFailure::from_protocol)?;
            let receipt = backend
                .load_transaction(&request.operation_id, &record)
                .await
                .map_err(RpcFailure::from_backend)?;
            Ok(wire::response_envelope::Body::LoadTransaction(
                wire::LoadTransactionResponse {
                    receipt: receipt.map(transaction_receipt),
                },
            ))
        }
        wire::request_envelope::Body::CommitRecords(request) => {
            validate_text_field(
                "commit.operation_id",
                &request.operation_id,
                tiangz_dbproxy_protocol::MAX_IDEMPOTENCY_KEY_BYTES,
            )?;
            reject_reserved_producer_operation_id(&request.operation_id)
                .map_err(RpcFailure::from_store)?;
            if request.writes.is_empty()
                || request.writes.len() > tiangz_dbproxy_protocol::MAX_TRANSACTION_RECORDS
                || request.appends.len() > tiangz_dbproxy_protocol::MAX_TRANSACTION_RECORDS
                || request.outbox_events.len() > tiangz_dbproxy_protocol::MAX_OUTBOX_EVENTS
            {
                return Err(RpcFailure::invalid("commit collection size exceeds limits"));
            }
            let writes = request
                .writes
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, _>>()
                .map_err(RpcFailure::from_protocol)?;
            validate_transaction_payloads(&writes, max_payload_bytes)?;
            validate_payload_size("commit.result", request.result.len(), max_payload_bytes)?;
            let appends = request
                .appends
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<tiangz_dbproxy_core::AppendRecord>, _>>()
                .map_err(RpcFailure::from_protocol)?;
            let events = request
                .outbox_events
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<tiangz_dbproxy_core::OutboxEvent>, _>>()
                .map_err(RpcFailure::from_protocol)?;
            for append in &appends {
                validate_payload_size("commit.append", append.payload.len(), max_payload_bytes)?;
            }
            for event in &events {
                validate_payload_size("commit.event", event.payload.len(), max_payload_bytes)?;
            }
            let lease_fences = parse_wire_lease_fences(&request.lease_fences)
                .map_err(RpcFailure::from_protocol)?;
            if !lease_fences.is_empty() {
                require_lease_fencing_capability(backend)?;
            }
            let tx_request = MultiRecordTransactionalWrite {
                operation_id: request.operation_id,
                writes,
                result: request.result,
            };
            let effects = CommitEffects {
                appends,
                outbox_events: events,
            };
            let outcome = if lease_fences.is_empty() {
                backend.commit_records(tx_request, effects).await
            } else {
                backend
                    .commit_records_with_lease_fences(tenant_id, tx_request, effects, &lease_fences)
                    .await
            }
            .map_err(RpcFailure::from_backend)?;
            Ok(wire::response_envelope::Body::CommitRecords(
                multi_transaction_outcome(outcome),
            ))
        }
        wire::request_envelope::Body::ApplyMultiTransaction(request) => {
            validate_text_field(
                "apply_multi_transaction.operation_id",
                &request.operation_id,
                tiangz_dbproxy_protocol::MAX_IDEMPOTENCY_KEY_BYTES,
            )?;
            reject_reserved_producer_operation_id(&request.operation_id)
                .map_err(RpcFailure::from_store)?;
            if request.writes.is_empty() {
                return Err(RpcFailure::invalid(
                    "apply_multi_transaction.writes is empty",
                ));
            }
            if request.writes.len() > tiangz_dbproxy_protocol::MAX_TRANSACTION_RECORDS {
                return Err(RpcFailure::invalid(
                    "apply_multi_transaction.writes exceeds the record limit",
                ));
            }
            let lease_fences = parse_wire_lease_fences(&request.lease_fences)
                .map_err(RpcFailure::from_protocol)?;
            if !lease_fences.is_empty() {
                require_lease_fencing_capability(backend)?;
            }
            let writes = request
                .writes
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, _>>()
                .map_err(RpcFailure::from_protocol)?;
            validate_transaction_payloads(&writes, max_payload_bytes)?;
            validate_payload_size(
                "apply_multi_transaction.result",
                request.result.len(),
                max_payload_bytes,
            )?;
            let tx_request = MultiRecordTransactionalWrite {
                operation_id: request.operation_id,
                writes,
                result: request.result,
            };
            let outcome = if lease_fences.is_empty() {
                backend.apply_multi_transaction(tx_request).await
            } else {
                backend
                    .apply_multi_transaction_with_lease_fences(tenant_id, tx_request, &lease_fences)
                    .await
            }
            .map_err(RpcFailure::from_backend)?;
            Ok(wire::response_envelope::Body::ApplyMultiTransaction(
                multi_transaction_outcome(outcome),
            ))
        }
        wire::request_envelope::Body::LoadMultiTransaction(request) => {
            validate_text_field(
                "load_multi_transaction.operation_id",
                &request.operation_id,
                tiangz_dbproxy_protocol::MAX_IDEMPOTENCY_KEY_BYTES,
            )?;
            reject_reserved_producer_operation_id(&request.operation_id)
                .map_err(RpcFailure::from_store)?;
            if request.records.is_empty() {
                return Err(RpcFailure::invalid(
                    "load_multi_transaction.records is empty",
                ));
            }
            if request.records.len() > tiangz_dbproxy_protocol::MAX_TRANSACTION_RECORDS {
                return Err(RpcFailure::invalid(
                    "load_multi_transaction.records exceeds the record limit",
                ));
            }
            let records = request
                .records
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, _>>()
                .map_err(RpcFailure::from_protocol)?;
            let receipt = backend
                .load_multi_transaction(&request.operation_id, &records)
                .await
                .map_err(RpcFailure::from_backend)?;
            Ok(wire::response_envelope::Body::LoadMultiTransaction(
                wire::LoadMultiTransactionResponse {
                    receipt: receipt.map(multi_transaction_receipt),
                },
            ))
        }
        wire::request_envelope::Body::ApplyTradeTransaction(request) => {
            reject_reserved_producer_operation_id(&request.operation_id)
                .map_err(RpcFailure::from_store)?;
            if let Some(transition) = &request.transition {
                validate_payload_size(
                    "apply_trade_transaction.transition.payload",
                    transition.payload.len(),
                    max_payload_bytes,
                )?;
            }
            for write in &request.writes {
                validate_payload_size(
                    "apply_trade_transaction.write.payload",
                    write.payload.len(),
                    max_payload_bytes,
                )?;
            }
            for posting in &request.ledger_postings {
                validate_payload_size(
                    "apply_trade_transaction.ledger_posting.metadata",
                    posting.metadata.len(),
                    max_payload_bytes,
                )?;
            }
            for event in &request.outbox_events {
                validate_payload_size(
                    "apply_trade_transaction.outbox_event.payload",
                    event.payload.len(),
                    max_payload_bytes,
                )?;
            }
            validate_payload_size(
                "apply_trade_transaction.result",
                request.result.len(),
                max_payload_bytes,
            )?;
            let request: TradeTransaction =
                request.try_into().map_err(RpcFailure::from_protocol)?;
            let outcome = backend
                .apply_trade_transaction(request)
                .await
                .map_err(RpcFailure::from_backend)?;
            Ok(wire::response_envelope::Body::ApplyTradeTransaction(
                trade_transaction_outcome(outcome),
            ))
        }
        wire::request_envelope::Body::LoadTrade(request) => {
            validate_text_field(
                "load_trade.trade_id",
                &request.trade_id,
                tiangz_dbproxy_protocol::MAX_TRADE_ID_BYTES,
            )?;
            let trade = backend
                .load_trade(&request.trade_id)
                .await
                .map_err(RpcFailure::from_backend)?;
            Ok(wire::response_envelope::Body::LoadTrade(
                wire::LoadTradeResponse {
                    trade: trade.as_ref().map(Into::into),
                },
            ))
        }
        wire::request_envelope::Body::LoadTradeTransaction(request) => {
            validate_text_field(
                "load_trade_transaction.operation_id",
                &request.operation_id,
                tiangz_dbproxy_protocol::MAX_IDEMPOTENCY_KEY_BYTES,
            )?;
            reject_reserved_producer_operation_id(&request.operation_id)
                .map_err(RpcFailure::from_store)?;
            validate_text_field(
                "load_trade_transaction.trade_id",
                &request.trade_id,
                tiangz_dbproxy_protocol::MAX_TRADE_ID_BYTES,
            )?;
            let receipt = backend
                .load_trade_transaction(&request.operation_id, &request.trade_id)
                .await
                .map_err(RpcFailure::from_backend)?;
            Ok(wire::response_envelope::Body::LoadTradeTransaction(
                wire::LoadTradeTransactionResponse {
                    receipt: receipt.as_ref().map(Into::into),
                },
            ))
        }
        wire::request_envelope::Body::OpenProducerStream(request) => {
            require_producer_watermark_capability(backend)?;
            let request: OpenProducerStreamRequest =
                request.try_into().map_err(RpcFailure::from_protocol)?;
            let stream = backend
                .open_producer_stream(tenant_id, request)
                .await
                .map_err(|error| record_producer_error(metrics, error))?;
            Ok(wire::response_envelope::Body::OpenProducerStream(
                wire::OpenProducerStreamResponse {
                    stream: Some((&stream).into()),
                },
            ))
        }
        wire::request_envelope::Body::WriteProducerMultiTransaction(request) => {
            require_producer_watermark_capability(backend)?;
            if request.writes.is_empty()
                || request.writes.len() > tiangz_dbproxy_protocol::MAX_TRANSACTION_RECORDS
            {
                return Err(RpcFailure::invalid(
                    "write_producer_multi_transaction.writes count is outside limits",
                ));
            }
            for write in &request.writes {
                validate_payload_size(
                    "write_producer_multi_transaction.payload",
                    write.payload.len(),
                    max_payload_bytes,
                )?;
            }
            validate_payload_size(
                "write_producer_multi_transaction.result",
                request.result.len(),
                max_payload_bytes,
            )?;
            let lease_fences = parse_wire_lease_fences(&request.lease_fences)
                .map_err(RpcFailure::from_protocol)?;
            if !lease_fences.is_empty() {
                require_lease_fencing_capability(backend)?;
            }
            let request: ProducerMultiTransactionalWrite =
                request.try_into().map_err(RpcFailure::from_protocol)?;
            let (outcome, observation) = if lease_fences.is_empty() {
                backend
                    .write_producer_multi_transaction(tenant_id, request)
                    .await
            } else {
                backend
                    .write_producer_multi_transaction_with_lease_fences(
                        tenant_id,
                        request,
                        &lease_fences,
                    )
                    .await
            }
            .map_err(|error| record_producer_error(metrics, error))?;
            if observation.observed_expired_prediction {
                metrics.producer_observed_expired_predicted();
            }
            Ok(wire::response_envelope::Body::WriteProducerMultiTransaction((&outcome).into()))
        }
        wire::request_envelope::Body::GetProducerStreamResult(request) => {
            require_producer_watermark_capability(backend)?;
            let request: GetProducerStreamResultRequest =
                request.try_into().map_err(RpcFailure::from_protocol)?;
            let (result, observation) = backend
                .get_producer_stream_result(tenant_id, request)
                .await
                .map_err(|error| record_producer_error(metrics, error))?;
            if observation.observed_expired_prediction {
                metrics.producer_observed_expired_predicted();
            }
            Ok(wire::response_envelope::Body::GetProducerStreamResult(
                wire::GetProducerStreamResultResponse {
                    result: result.as_ref().map(Into::into),
                },
            ))
        }
        wire::request_envelope::Body::SkipProducerStreamSeq(request) => {
            require_producer_watermark_capability(backend)?;
            let request: SkipProducerStreamSeqRequest =
                request.try_into().map_err(RpcFailure::from_protocol)?;
            let outcome = backend
                .skip_producer_stream_seq(tenant_id, request)
                .await
                .map_err(|error| record_producer_error(metrics, error))?;
            Ok(wire::response_envelope::Body::SkipProducerStreamSeq(
                (&outcome).into(),
            ))
        }
        wire::request_envelope::Body::AdvanceProducerWatermark(request) => {
            require_producer_watermark_capability(backend)?;
            let request: AdvanceProducerWatermarkRequest =
                request.try_into().map_err(RpcFailure::from_protocol)?;
            let outcome = backend
                .advance_producer_watermark(tenant_id, request)
                .await
                .map_err(|error| record_producer_error(metrics, error))?;
            Ok(wire::response_envelope::Body::AdvanceProducerWatermark(
                outcome.into(),
            ))
        }
        wire::request_envelope::Body::SealProducerEpoch(request) => {
            require_producer_watermark_capability(backend)?;
            let request: SealProducerEpochRequest =
                request.try_into().map_err(RpcFailure::from_protocol)?;
            let outcome = backend
                .seal_producer_epoch(tenant_id, request)
                .await
                .map_err(|error| record_producer_error(metrics, error))?;
            Ok(wire::response_envelope::Body::SealProducerEpoch(
                outcome.into(),
            ))
        }
        wire::request_envelope::Body::RotateProducerStreamEra(request) => {
            require_producer_watermark_capability(backend)?;
            let request: RotateProducerStreamEraRequest =
                request.try_into().map_err(RpcFailure::from_protocol)?;
            let outcome = backend
                .rotate_producer_stream_era(tenant_id, request)
                .await
                .map_err(|error| record_producer_error(metrics, error))?;
            Ok(wire::response_envelope::Body::RotateProducerStreamEra(
                outcome.into(),
            ))
        }
        wire::request_envelope::Body::AcquireLease(request) => {
            require_lease_fencing_capability(backend)?;
            let request: AcquireLeaseRequest =
                request.try_into().map_err(RpcFailure::from_protocol)?;
            let started = Instant::now();
            let outcome = backend
                .acquire_lease(tenant_id, request)
                .await
                .map_err(RpcFailure::from_backend)?;
            if !outcome.idempotent_replay {
                metrics.lease_granted(outcome.lease.epoch > 1, started.elapsed());
            }
            Ok(wire::response_envelope::Body::AcquireLease(
                wire::AcquireLeaseResponse {
                    lease: Some((&outcome.lease).into()),
                    idempotent_replay: outcome.idempotent_replay,
                },
            ))
        }
        wire::request_envelope::Body::ActivateLease(request) => {
            require_lease_fencing_capability(backend)?;
            let request: ActivateLeaseRequest =
                request.try_into().map_err(RpcFailure::from_protocol)?;
            let outcome = backend
                .activate_lease(tenant_id, request)
                .await
                .map_err(RpcFailure::from_backend)?;
            if !outcome.idempotent_replay {
                metrics.lease_activated(outcome.takeover_duration_ms);
            }
            Ok(wire::response_envelope::Body::ActivateLease(
                wire::ActivateLeaseResponse {
                    lease: Some((&outcome.lease).into()),
                    idempotent_replay: outcome.idempotent_replay,
                },
            ))
        }
        wire::request_envelope::Body::RenewLease(request) => {
            require_lease_fencing_capability(backend)?;
            let request: RenewLeaseRequest =
                request.try_into().map_err(RpcFailure::from_protocol)?;
            let outcome = backend
                .renew_lease(tenant_id, request)
                .await
                .map_err(RpcFailure::from_backend)?;
            if !outcome.idempotent_replay {
                metrics.lease_renewed();
            }
            Ok(wire::response_envelope::Body::RenewLease(
                wire::RenewLeaseResponse {
                    lease: Some((&outcome.lease).into()),
                    idempotent_replay: outcome.idempotent_replay,
                },
            ))
        }
        wire::request_envelope::Body::ReleaseLease(request) => {
            require_lease_fencing_capability(backend)?;
            let request: ReleaseLeaseRequest =
                request.try_into().map_err(RpcFailure::from_protocol)?;
            let outcome = backend
                .release_lease(tenant_id, request)
                .await
                .map_err(RpcFailure::from_backend)?;
            if !outcome.idempotent_replay {
                metrics.lease_released();
            }
            Ok(wire::response_envelope::Body::ReleaseLease(
                wire::ReleaseLeaseResponse {
                    lease: Some((&outcome.lease).into()),
                    idempotent_replay: outcome.idempotent_replay,
                },
            ))
        }
        wire::request_envelope::Body::GetLease(request) => {
            require_lease_fencing_capability(backend)?;
            let request: GetLeaseRequest = request.try_into().map_err(RpcFailure::from_protocol)?;
            let outcome = backend
                .get_lease(tenant_id, request)
                .await
                .map_err(RpcFailure::from_backend)?;
            Ok(wire::response_envelope::Body::GetLease((&outcome).into()))
        }
        wire::request_envelope::Body::RotateLeaseAuthorityEra(request) => {
            require_lease_fencing_capability(backend)?;
            let request: RotateLeaseAuthorityEraRequest =
                request.try_into().map_err(RpcFailure::from_protocol)?;
            let outcome = backend
                .rotate_lease_authority_era(tenant_id, request)
                .await
                .map_err(RpcFailure::from_backend)?;
            metrics.lease_era_rotated();
            Ok(wire::response_envelope::Body::RotateLeaseAuthorityEra(
                outcome.into(),
            ))
        }
    }
}

fn require_lease_fencing_capability(backend: &dyn DbProxyBackend) -> Result<(), RpcFailure> {
    if !backend.supports_lease_fencing() {
        return Err(RpcFailure {
            code: wire::ErrorCode::UnsupportedCapability,
            public_message: format!(
                "DBProxy backend does not support capability {LEASE_FENCING_CAPABILITY}"
            ),
            actual_revision: None,
        });
    }
    Ok(())
}

fn require_producer_watermark_capability(backend: &dyn DbProxyBackend) -> Result<(), RpcFailure> {
    if !backend.supports_producer_watermark() {
        return Err(RpcFailure {
            code: wire::ErrorCode::UnsupportedCapability,
            public_message: format!(
                "DBProxy backend does not support capability {PRODUCER_WATERMARK_CAPABILITY}"
            ),
            actual_revision: None,
        });
    }
    Ok(())
}

fn record_producer_error(metrics: &DbProxyMetrics, error: BackendError) -> RpcFailure {
    let failure = RpcFailure::from_backend(error);
    match failure.code {
        wire::ErrorCode::OperationExpired => metrics.producer_expired_rejected(),
        wire::ErrorCode::OperationConflict => metrics.producer_digest_conflict(),
        wire::ErrorCode::ProducerFenced => metrics.producer_fenced_rejected(),
        wire::ErrorCode::ProducerWindowExceeded => metrics.producer_window_rejected(),
        _ => {}
    }
    failure
}

fn trade_transaction_outcome(
    outcome: TradeTransactionOutcome,
) -> wire::ApplyTradeTransactionResponse {
    let (disposition, receipt) = match outcome {
        TradeTransactionOutcome::Applied(receipt) => (wire::WriteDisposition::Applied, receipt),
        TradeTransactionOutcome::Duplicate(receipt) => (wire::WriteDisposition::Duplicate, receipt),
    };
    wire::ApplyTradeTransactionResponse {
        disposition: disposition.into(),
        receipt: Some((&receipt).into()),
    }
}

fn multi_transaction_record_receipt(
    receipt: tiangz_dbproxy_core::TransactionRecordReceipt,
) -> wire::MultiTransactionRecordReceipt {
    wire::MultiTransactionRecordReceipt {
        record: Some((&receipt.record).into()),
        new_revision: receipt.new_revision.0,
    }
}

fn multi_transaction_receipt(
    receipt: tiangz_dbproxy_core::MultiRecordTransactionReceipt,
) -> wire::MultiTransactionReceipt {
    wire::MultiTransactionReceipt {
        operation_id: receipt.operation_id,
        records: receipt
            .records
            .into_iter()
            .map(multi_transaction_record_receipt)
            .collect(),
        result: receipt.result,
    }
}

fn multi_transaction_outcome(
    outcome: MultiRecordTransactionalWriteOutcome,
) -> wire::ApplyMultiTransactionResponse {
    let (disposition, records, result) = match outcome {
        MultiRecordTransactionalWriteOutcome::Applied { records, result } => {
            (wire::WriteDisposition::Applied, records, result)
        }
        MultiRecordTransactionalWriteOutcome::Duplicate { records, result } => {
            (wire::WriteDisposition::Duplicate, records, result)
        }
    };
    wire::ApplyMultiTransactionResponse {
        disposition: disposition.into(),
        records: records
            .into_iter()
            .map(multi_transaction_record_receipt)
            .collect(),
        result,
    }
}

fn transaction_receipt(receipt: TransactionReceipt) -> wire::TransactionReceipt {
    wire::TransactionReceipt {
        operation_id: receipt.operation_id,
        record: Some((&receipt.record).into()),
        new_revision: receipt.new_revision.0,
        result: receipt.result,
    }
}

fn snapshot_outcome(outcome: SnapshotWriteOutcome) -> (wire::WriteDisposition, Revision) {
    match outcome {
        SnapshotWriteOutcome::Applied { revision } => (wire::WriteDisposition::Applied, revision),
        SnapshotWriteOutcome::Duplicate { revision } => {
            (wire::WriteDisposition::Duplicate, revision)
        }
    }
}

fn validate_snapshot_write_batch(writes: &[SnapshotWrite]) -> Result<(), RpcFailure> {
    if writes
        .iter()
        .map(|write| &write.record)
        .collect::<HashSet<_>>()
        .len()
        != writes.len()
    {
        return Err(RpcFailure::invalid(
            "snapshot batch contains duplicate records",
        ));
    }
    if writes
        .iter()
        .map(|write| write.request_id.as_str())
        .collect::<HashSet<_>>()
        .len()
        != writes.len()
    {
        return Err(RpcFailure::invalid(
            "snapshot batch contains duplicate request ids",
        ));
    }
    Ok(())
}

fn validate_snapshot_payloads(
    writes: &[SnapshotWrite],
    max_payload_bytes: usize,
) -> Result<(), RpcFailure> {
    for write in writes {
        validate_payload_size("snapshot payload", write.payload.len(), max_payload_bytes)?;
    }
    Ok(())
}

fn validate_transaction_payloads(
    writes: &[TransactionalRecordWrite],
    max_payload_bytes: usize,
) -> Result<(), RpcFailure> {
    for write in writes {
        validate_payload_size(
            "transaction payload",
            write.payload.len(),
            max_payload_bytes,
        )?;
    }
    Ok(())
}

fn validate_payload_size(field: &str, length: usize, maximum: usize) -> Result<(), RpcFailure> {
    if length > maximum {
        return Err(RpcFailure::invalid(format!(
            "{field} exceeds maxPayloadBytes ({length} > {maximum})"
        )));
    }
    Ok(())
}

fn validate_text_field(field: &str, value: &str, maximum: usize) -> Result<(), RpcFailure> {
    if value.trim().is_empty() || value.len() > maximum || value.contains('\0') {
        return Err(RpcFailure::invalid(format!(
            "{field} is empty, contains NUL, or exceeds {maximum} bytes"
        )));
    }
    Ok(())
}

fn transaction_outcome(
    outcome: TransactionalWriteOutcome,
) -> (wire::WriteDisposition, Revision, Vec<u8>) {
    match outcome {
        TransactionalWriteOutcome::Applied {
            new_revision,
            result,
        } => (wire::WriteDisposition::Applied, new_revision, result),
        TransactionalWriteOutcome::Duplicate {
            new_revision,
            result,
        } => (wire::WriteDisposition::Duplicate, new_revision, result),
    }
}

struct RpcFailure {
    code: wire::ErrorCode,
    public_message: String,
    actual_revision: Option<u64>,
}

impl RpcFailure {
    fn into_wire(self) -> wire::RpcError {
        wire_error(self.code, &self.public_message, self.actual_revision)
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: wire::ErrorCode::InvalidRequest,
            public_message: message.into(),
            actual_revision: None,
        }
    }

    fn internal(message: impl Into<String>) -> Self {
        Self {
            code: wire::ErrorCode::Internal,
            public_message: message.into(),
            actual_revision: None,
        }
    }

    fn from_protocol(error: ProtocolError) -> Self {
        match error {
            ProtocolError::Store(error) => Self::from_store(error),
            ProtocolError::MissingField(field) => Self::invalid(format!("missing field: {field}")),
            ProtocolError::InvalidField(field) => Self::invalid(format!("invalid field: {field}")),
            other => {
                tracing::error!(%other, "unexpected request conversion error");
                Self {
                    code: wire::ErrorCode::Internal,
                    public_message: "request conversion failed".to_string(),
                    actual_revision: None,
                }
            }
        }
    }

    fn from_backend(error: BackendError) -> Self {
        match error {
            BackendError::InvalidConfig(message) => {
                tracing::error!(%message, "invalid DBProxy backend configuration reached RPC dispatch");
                Self {
                    code: wire::ErrorCode::Internal,
                    public_message: "DBProxy backend is misconfigured".to_string(),
                    actual_revision: None,
                }
            }
            BackendError::UnsupportedCapability(capability) => Self {
                code: wire::ErrorCode::UnsupportedCapability,
                public_message: format!("DBProxy backend does not support capability {capability}"),
                actual_revision: None,
            },
            BackendError::Core(error) | BackendError::Storage(StorageError::Core(error)) => {
                Self::from_store(error)
            }
            BackendError::Storage(
                error @ (StorageError::RevisionTooLarge { .. }
                | StorageError::TimestampTooLarge { .. }
                | StorageError::SchemaVersionTooLarge { .. }
                | StorageError::TradeVersionTooLarge { .. }),
            ) => Self::invalid(error.to_string()),
            BackendError::Storage(error) => {
                tracing::error!(%error, "DBProxy storage operation failed");
                Self {
                    code: wire::ErrorCode::StorageUnavailable,
                    public_message: "storage operation failed; retry with the same idempotency key"
                        .to_string(),
                    actual_revision: None,
                }
            }
            BackendError::Worker(error) => {
                tracing::error!(%error, "DBProxy backend worker failed");
                Self::internal("DBProxy backend worker failed")
            }
        }
    }

    fn from_store(error: StoreError) -> Self {
        match error {
            StoreError::InvalidKey(_)
            | StoreError::InvalidField(_)
            | StoreError::EmptyRequestId
            | StoreError::EmptyOperationId
            | StoreError::EmptyTransactionRecords
            | StoreError::EmptyTradeId
            | StoreError::EmptyTradeRecords
            | StoreError::DuplicateTransactionRecord { .. }
            | StoreError::InvalidTradeStateTransition { .. }
            | StoreError::InvalidLedgerPosting(_)
            | StoreError::DuplicateLedgerPosting { .. }
            | StoreError::UnbalancedLedger { .. }
            | StoreError::InvalidOutboxEvent(_)
            | StoreError::DuplicateOutboxEvent { .. }
            | StoreError::QueuedSnapshotRequiresUnconditionalWrite { .. }
            | StoreError::ReservedOperationIdNamespace { .. }
            | StoreError::ProducerStreamNotFound { .. }
            | StoreError::ProducerEnforcementDowngrade { .. }
            | StoreError::FactArchivePartitionNotFound { .. }
            | StoreError::FactArchiveInvalidTransition { .. }
            | StoreError::FactArchivePartitionClosed { .. }
            | StoreError::FactArchiveDetachBlocked { .. } => Self::invalid(error.to_string()),
            StoreError::FactArchiveIntegrityError { .. }
            | StoreError::FactArchiveIndexMissing { .. } => {
                tracing::error!(%error, "DBProxy fact archive integrity or index check failed");
                Self::internal("fact archive integrity verification failed")
            }
            StoreError::ProducerOwnerEpochStale { .. }
            | StoreError::ProducerStreamEraStale { .. } => Self {
                code: wire::ErrorCode::ProducerFenced,
                public_message: error.to_string(),
                actual_revision: None,
            },
            StoreError::ProducerWatermarkConflict { .. }
            | StoreError::ProducerWatermarkGap { .. }
            | StoreError::ProducerSealExceedsLastSeq { .. }
            | StoreError::ProducerSealedEpochConflict { .. } => Self {
                code: wire::ErrorCode::ProducerWatermarkConflict,
                public_message: error.to_string(),
                actual_revision: None,
            },
            StoreError::ProducerEpochNotAllocated { .. }
            | StoreError::ProducerWindowExceeded { .. } => Self {
                code: wire::ErrorCode::ProducerWindowExceeded,
                public_message: error.to_string(),
                actual_revision: None,
            },
            StoreError::IdempotencyConflict { .. } => Self {
                code: wire::ErrorCode::IdempotencyConflict,
                public_message: error.to_string(),
                actual_revision: None,
            },
            StoreError::OperationIdConflict { .. } | StoreError::AppendRecordConflict { .. } => {
                Self {
                    code: wire::ErrorCode::OperationConflict,
                    public_message: error.to_string(),
                    actual_revision: None,
                }
            }
            StoreError::OperationExpired { .. } => Self {
                code: wire::ErrorCode::OperationExpired,
                public_message: error.to_string(),
                actual_revision: None,
            },
            StoreError::RevisionConflict { actual, .. } => Self {
                code: wire::ErrorCode::RevisionConflict,
                public_message: error.to_string(),
                actual_revision: Some(actual.0),
            },
            StoreError::TradeVersionConflict { actual, .. } => Self {
                code: wire::ErrorCode::TradeConflict,
                public_message: error.to_string(),
                actual_revision: Some(actual.0),
            },
            StoreError::TradeStateConflict { .. } => Self {
                code: wire::ErrorCode::TradeConflict,
                public_message: error.to_string(),
                actual_revision: None,
            },
            StoreError::LedgerPostingConflict { .. } => Self {
                code: wire::ErrorCode::LedgerConflict,
                public_message: error.to_string(),
                actual_revision: None,
            },
            StoreError::OutboxEventConflict { .. } => Self {
                code: wire::ErrorCode::OutboxConflict,
                public_message: error.to_string(),
                actual_revision: None,
            },
            StoreError::FlushQueueFull { .. } => Self {
                code: wire::ErrorCode::StorageUnavailable,
                public_message: error.to_string(),
                actual_revision: None,
            },
            StoreError::LeaseFenced { .. } => Self {
                code: wire::ErrorCode::LeaseFenced,
                public_message: error.to_string(),
                actual_revision: None,
            },
            StoreError::LeaseHeldByOther { .. } | StoreError::LeaseRequestConflict { .. } => Self {
                code: wire::ErrorCode::LeaseConflict,
                public_message: error.to_string(),
                actual_revision: None,
            },
            StoreError::LeaseAuthorityUnavailable { .. } => Self {
                code: wire::ErrorCode::LeaseAuthorityUnavailable,
                public_message: error.to_string(),
                actual_revision: None,
            },
            StoreError::RevisionExhausted { .. }
            | StoreError::TradeVersionExhausted { .. }
            | StoreError::ProducerStreamEraExhausted { .. }
            | StoreError::LeaseEpochExhausted { .. }
            | StoreError::LeaseRevisionExhausted { .. }
            | StoreError::LeaseEraExhausted { .. } => {
                tracing::error!(%error, "DBProxy monotonic counter exhausted");
                Self {
                    code: wire::ErrorCode::Internal,
                    public_message: "monotonic counter exhausted".to_string(),
                    actual_revision: None,
                }
            }
        }
    }
}

fn wire_error(
    code: wire::ErrorCode,
    message: &str,
    actual_revision: Option<u64>,
) -> wire::RpcError {
    wire::RpcError {
        code: code.into(),
        message: message.to_string(),
        actual_revision,
    }
}

/// 比较固定密钥时遍历两侧最大长度，避免在第一个不同字节提前返回。
/// Compare the full maximum length so mismatches do not return at the first differing byte.
fn constant_time_token_eq(expected: &[u8], actual: &[u8]) -> bool {
    let mut difference = expected.len() ^ actual.len();
    let maximum = expected.len().max(actual.len());
    for index in 0..maximum {
        let left = expected.get(index).copied().unwrap_or_default();
        let right = actual.get(index).copied().unwrap_or_default();
        difference |= usize::from(left ^ right);
    }
    difference == 0
}

struct StableHasher(u64);

impl Default for StableHasher {
    fn default() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }
}

impl Hasher for StableHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 ^= u64::from(*byte);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
}

/// One bounded cleanup batch per tenant; separate from request and queue connections.
/// Full batches pause for one second, idle/failing batches for one minute. `retention` is the
/// configured `storage.receiptRetentionHours`; an out-of-range value fails every batch loudly.
pub async fn run_receipt_cleanup_worker(
    backend: Arc<StorageBackend>,
    tenant: String,
    retention: Duration,
    metrics: Arc<DbProxyMetrics>,
    mut shutdown: watch::Receiver<bool>,
) {
    tracing::info!(
        %tenant,
        retention_hours = retention.as_secs_f64() / 3600.0,
        "ordinary receipt cleanup started"
    );
    loop {
        if *shutdown.borrow() {
            return;
        }
        let started = std::time::Instant::now();
        let delay = match backend
            .receipt_cleanup
            .cleanup_expired_receipts(retention)
            .await
        {
            Ok(deleted) => {
                metrics.receipt_cleanup_completed(Some(deleted));
                if deleted > 0 {
                    tracing::info!(%tenant, deleted, elapsed_ms = started.elapsed().as_millis() as u64, "ordinary receipt cleanup completed");
                }
                if deleted == tiangz_dbproxy_storage::RECEIPT_CLEANUP_BATCH_SIZE {
                    Duration::from_secs(1)
                } else {
                    Duration::from_secs(60)
                }
            }
            Err(error) => {
                metrics.receipt_cleanup_completed(None);
                tracing::warn!(%tenant, %error, "ordinary receipt cleanup failed; retry in 60 seconds");
                Duration::from_secs(60)
            }
        };
        tokio::select! {
            _ = sleep(delay) => {},
            _ = shutdown.changed() => { if *shutdown.borrow() || shutdown.has_changed().is_err() { return; } }
        }
    }
}

/// 多记录事务回执退休：每租户一个任务，与普通回执清理共用维护连接（互斥串行）。满批停 1 秒，空闲或失败停 1 分钟。
/// Multi-record receipt retirement, one task per tenant, sharing the receipt-cleanup maintenance
/// connection (serialized by its lock). Full batches pause one second, idle/failing ones a minute.
/// 退休到期的多记录事务回执，再删除超过第二保留期的退休标记；任一步满批时 1 秒后继续，否则 60 秒。
/// Retires expired multi-record receipts, then deletes retired markers past their own retention;
/// a full batch in either step continues after 1 second, otherwise the worker waits 60 seconds.
pub async fn run_operation_retirement_worker(
    backend: Arc<StorageBackend>,
    tenant: String,
    retention: Duration,
    marker_retention: Duration,
    metrics: Arc<DbProxyMetrics>,
    mut shutdown: watch::Receiver<bool>,
) {
    tracing::info!(
        %tenant,
        retention_days = retention.as_secs_f64() / 86_400.0,
        marker_retention_days = marker_retention.as_secs_f64() / 86_400.0,
        "multi-record receipt retirement started"
    );
    loop {
        if *shutdown.borrow() {
            return;
        }
        let full = tiangz_dbproxy_storage::OPERATION_RETIREMENT_BATCH_SIZE;
        let started = std::time::Instant::now();
        let retired_full = match backend
            .receipt_cleanup
            .retire_expired_operations(retention)
            .await
        {
            Ok(retired) => {
                metrics.operation_retirement_completed(Some(retired));
                if retired > 0 {
                    tracing::info!(%tenant, retired, elapsed_ms = started.elapsed().as_millis() as u64, "multi-record receipts retired");
                }
                retired == full
            }
            Err(error) => {
                metrics.operation_retirement_completed(None);
                tracing::warn!(%tenant, %error, "multi-record receipt retirement failed; retry in 60 seconds");
                false
            }
        };
        let started = std::time::Instant::now();
        let purged_full = match backend
            .receipt_cleanup
            .purge_retired_operations(marker_retention)
            .await
        {
            Ok(purged) => {
                metrics.operation_marker_purge_completed(Some(purged));
                if purged > 0 {
                    tracing::info!(%tenant, purged, elapsed_ms = started.elapsed().as_millis() as u64, "retired operation markers deleted");
                }
                purged == full
            }
            Err(error) => {
                metrics.operation_marker_purge_completed(None);
                tracing::warn!(%tenant, %error, "retired operation marker purge failed; retry in 60 seconds");
                false
            }
        };
        let delay = if retired_full || purged_full {
            Duration::from_secs(1)
        } else {
            Duration::from_secs(60)
        };
        tokio::select! {
            _ = sleep(delay) => {},
            _ = shutdown.changed() => { if *shutdown.borrow() || shutdown.has_changed().is_err() { return; } }
        }
    }
}

/// 统一承载 `StorageBackend` 与 `MemoryBackend` 的生产者水位线清理接口（回执 + 超期已封代次）。
/// Common purge interface for producer watermark retired results and expired sealed epoch records.
#[async_trait]
pub trait ProducerWatermarkPurger: DbProxyBackend + Send + Sync {
    async fn purge_retired_producer_results(&self, limit: u64) -> Result<u64, BackendError>;

    async fn purge_expired_producer_sealed_epochs(
        &self,
        cutoff_ms: u64,
        limit: u64,
    ) -> Result<u64, BackendError>;

    fn current_unix_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| {
                duration.as_millis().min(u128::from(i64::MAX as u64)) as u64
            })
    }
}

#[async_trait]
impl ProducerWatermarkPurger for StorageBackend {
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
}

/// 生产者水位线合格回执与超期已封代次分批清理后台任务：在同一维护连接上先删除已持久提交的
/// `seq <= W` 或 `epoch <= sealed_max_epoch` 合格回执，再清理严格早于保留截止点且已无残留结果行的
/// `dbproxy_producer_sealed_epochs` 行；关闭本任务只停止后续物理删除，绝不影响服务端拒绝 `<= W` 或已封代次。
/// Bounded background purge worker for retired producer results and expired sealed epoch records on
/// the same maintenance connection; disabling it only stops physical deletions, never enforcement.
pub async fn run_producer_result_purge_worker<P: ProducerWatermarkPurger + 'static>(
    backend: Arc<P>,
    tenant: String,
    batch_size: u64,
    sealed_epoch_retention: Duration,
    metrics: Arc<DbProxyMetrics>,
    mut shutdown: watch::Receiver<bool>,
) {
    let batch_size = batch_size.clamp(
        1,
        tiangz_dbproxy_storage::MAX_PRODUCER_RESULT_PURGE_BATCH_SIZE,
    );
    let sealed_retention_ms = sealed_epoch_retention
        .as_millis()
        .min(u128::from(i64::MAX as u64)) as u64;
    tracing::info!(
        %tenant,
        batch_size,
        sealed_epoch_retention_secs = sealed_epoch_retention.as_secs(),
        "producer watermark retired result & sealed epoch purge worker started"
    );
    loop {
        if *shutdown.borrow() {
            return;
        }
        let started = std::time::Instant::now();
        let (results_full, results_failed) =
            match backend.purge_retired_producer_results(batch_size).await {
                Ok(deleted) => {
                    metrics.producer_result_purge_completed(Some(deleted));
                    if deleted > 0 {
                        tracing::info!(
                            %tenant,
                            deleted,
                            elapsed_ms = started.elapsed().as_millis() as u64,
                            "retired producer results purged"
                        );
                    }
                    (deleted == batch_size, false)
                }
                Err(error) => {
                    metrics.producer_result_purge_completed(None);
                    tracing::warn!(
                        %tenant,
                        %error,
                        "retired producer result purge failed; retry in 60 seconds"
                    );
                    (false, true)
                }
            };
        let sealed_cutoff_ms = backend
            .current_unix_ms()
            .saturating_sub(sealed_retention_ms);
        let started = std::time::Instant::now();
        let (sealed_full, sealed_failed) = match backend
            .purge_expired_producer_sealed_epochs(sealed_cutoff_ms, batch_size)
            .await
        {
            Ok(deleted) => {
                metrics.producer_sealed_epoch_purge_completed(Some(deleted));
                if deleted > 0 {
                    tracing::info!(
                        %tenant,
                        deleted,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "expired producer sealed epochs purged"
                    );
                }
                (deleted == batch_size, false)
            }
            Err(error) => {
                metrics.producer_sealed_epoch_purge_completed(None);
                tracing::warn!(
                    %tenant,
                    %error,
                    "expired producer sealed epoch purge failed; retry in 60 seconds"
                );
                (false, true)
            }
        };
        let delay = if results_full || sealed_full {
            Duration::from_secs(1)
        } else if results_failed || sealed_failed {
            Duration::from_secs(60)
        } else {
            Duration::from_secs(30)
        };
        if let Ok(stats) = backend.producer_watermark_stats().await {
            metrics.producer_watermark_stats_updated(stats);
        }
        tokio::select! {
            _ = sleep(delay) => {},
            _ = shutdown.changed() => { if *shutdown.borrow() || shutdown.has_changed().is_err() { return; } }
        }
    }
}

#[async_trait]
impl LeaseRequestPurger for StorageBackend {
    async fn purge_expired_lease_requests(
        &self,
        cutoff_ms: u64,
        batch_size: u64,
    ) -> Result<u64, BackendError> {
        Self::purge_expired_lease_requests(self, cutoff_ms, batch_size).await
    }
}

/// 生产默认使用的分批清理条数，便于启动装配直接引用。
/// Default producer result purge batch size re-exported for server bootstrap.
pub const DEFAULT_PRODUCER_PURGE_BATCH_SIZE: u64 = DEFAULT_PRODUCER_RESULT_PURGE_BATCH_SIZE;

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::{OrderKey, RequestOrdering};

    fn keys(items: &[&str]) -> HashSet<OrderKey> {
        items
            .iter()
            .map(|key| OrderKey::Record("player".into(), (*key).into()))
            .collect()
    }

    #[test]
    fn a_multi_record_request_waits_for_every_unfinished_predecessor_once() {
        let mut ordering = RequestOrdering::default();
        let (none, first) = ordering.admit(keys(&["a"]));
        assert!(none.is_empty());
        let (_, second) = ordering.admit(keys(&["b"]));
        let (both, third) = ordering.admit(keys(&["a", "b"]));
        assert_eq!(both.len(), 2);
        // 第四个请求的两个键都指向第三个请求，只等待一次。 / Both keys point at the third request; wait once.
        let (latest, _) = ordering.admit(keys(&["a", "b"]));
        assert_eq!(latest.len(), 1);
        drop((first, second, third));
        assert!(ordering.admit(keys(&["c"])).0.is_empty());
    }

    #[test]
    fn finished_requests_are_not_predecessors_and_are_pruned() {
        let mut ordering = RequestOrdering::default();
        for index in 0..5_000 {
            let (_, done) = ordering.admit(keys(&[&index.to_string()]));
            drop(done);
        }
        assert!(ordering.tails.len() <= super::ORDERING_PRUNE_FLOOR + 1);
        assert!(ordering.admit(keys(&["1"])).0.is_empty());
    }

    #[test]
    fn postgres_admission_errors_are_retryable_without_claiming_transaction_outcome() {
        for error in [
            super::StorageError::PostgresConnectionWaitTimeout { timeout_ms: 500 },
            super::StorageError::PostgresReconnectCooldown {
                retry_after_ms: 500,
            },
        ] {
            let failure = super::RpcFailure::from_backend(super::BackendError::Storage(error));
            assert_eq!(failure.code, super::wire::ErrorCode::StorageUnavailable);
            assert!(failure.public_message.contains("same idempotency key"));
            assert_eq!(failure.actual_revision, None);
        }
    }
    use super::*;

    #[test]
    fn token_comparison_handles_equal_and_different_lengths() {
        assert!(constant_time_token_eq(
            b"abcdefghijklmnop",
            b"abcdefghijklmnop"
        ));
        assert!(!constant_time_token_eq(
            b"abcdefghijklmnop",
            b"abcdefghijklmnoq"
        ));
        assert!(!constant_time_token_eq(b"abcdefghijklmnop", b"abc"));
    }

    #[test]
    fn text_fields_are_bounded_before_backend_dispatch() {
        assert!(validate_text_field("operation_id", "valid", 5).is_ok());
        assert!(validate_text_field("operation_id", "", 5).is_err());
        assert!(validate_text_field("operation_id", "123456", 5).is_err());
        assert!(validate_text_field("operation_id", "ab\0cd", 5).is_err());
    }

    #[test]
    fn stable_hasher_is_repeatable() {
        let record = RecordKey::new("player", "1001").unwrap();
        let mut first = StableHasher::default();
        let mut second = StableHasher::default();
        record.hash(&mut first);
        record.hash(&mut second);
        assert_eq!(first.finish(), second.finish());
    }

    #[test]
    fn server_config_debug_redacts_the_auth_token() {
        let token = "secret-server-token";
        let config = ServerConfig::new("127.0.0.1:7800".parse().unwrap(), token);
        let debug = format!("{config:?}");
        assert!(!debug.contains(token));
        assert!(debug.contains("[REDACTED]"));
    }

    #[test]
    fn server_rejects_short_or_oversized_tokens() {
        let mut config = ServerConfig::new("127.0.0.1:7800".parse().unwrap(), "short");
        assert!(matches!(
            config.validate(),
            Err(ServerError::InvalidConfig(_))
        ));
        config.auth_token = "x".repeat(MAX_AUTH_TOKEN_BYTES + 1);
        assert!(matches!(
            config.validate(),
            Err(ServerError::InvalidConfig(_))
        ));
    }

    #[test]
    fn server_rejects_invalid_payload_limits() {
        let mut config = ServerConfig::new("127.0.0.1:7800".parse().unwrap(), "0123456789abcdef");
        config.max_payload_bytes = 0;
        assert!(matches!(
            config.validate(),
            Err(ServerError::InvalidConfig("max payload bytes is zero"))
        ));

        config.max_payload_bytes = config.max_frame_bytes + 1;
        assert!(matches!(
            config.validate(),
            Err(ServerError::InvalidConfig(
                "max payload bytes exceeds max frame bytes"
            ))
        ));
    }

    #[test]
    fn durable_queue_retry_policy_is_bounded() {
        let policy = RetryWorkerPolicy {
            lease_ms: 30_000,
            base_retry_delay_ms: 1_000,
            max_retry_delay_ms: 60_000,
            max_attempts: 20,
        };
        assert!(policy.validate().is_ok());
        assert_eq!(policy.retry_delay_ms(0), 1_000);
        assert_eq!(policy.retry_delay_ms(1), 2_000);
        assert_eq!(policy.retry_delay_ms(6), 60_000);
        assert_eq!(policy.retry_delay_ms(u64::MAX), 60_000);
        for attempt in [0, 1, 6, u64::MAX] {
            let delays = (0..100)
                .map(|id| policy.outbox_retry_delay_ms(&format!("event-{id}"), attempt))
                .collect::<HashSet<_>>();
            assert!(delays.len() > 1);
            for delay in delays {
                assert!(
                    (policy.retry_delay_ms(attempt).div_ceil(2)..=policy.retry_delay_ms(attempt))
                        .contains(&delay)
                );
            }
        }

        let invalid = RetryWorkerPolicy {
            max_retry_delay_ms: 999,
            ..policy
        };
        assert!(invalid.validate().is_err());
    }

    #[tokio::test]
    async fn dispatch_rejects_oversized_snapshot_payload() {
        let backend = MemoryBackend::new(1).unwrap();
        let metrics = DbProxyMetrics::default();
        let result = dispatch_body(
            Some(wire::request_envelope::Body::SaveSnapshot(
                wire::SaveSnapshotRequest {
                    request_id: "request-1".to_string(),
                    record: None,
                    schema: "player".to_string(),
                    schema_version: 1,
                    payload: vec![0; 4],
                    expected_revision: None,
                    updated_at_unix_ms: 1,
                    lease_fences: Vec::new(),
                },
            )),
            &backend,
            "default",
            &metrics,
            3,
            DbProxyServiceMode::Full,
        )
        .await;
        let error = result.unwrap_err();
        assert_eq!(error.code, wire::ErrorCode::InvalidRequest);
        assert!(error.public_message.contains("maxPayloadBytes"));
    }

    struct ScriptedAcceptListener {
        steps: tokio::sync::Mutex<std::collections::VecDeque<AcceptStep>>,
    }

    enum AcceptStep {
        Error(io::Error),
        Pair((TcpStream, SocketAddr)),
        WaitForever,
    }

    impl RpcAcceptListener for ScriptedAcceptListener {
        async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
            let step = self.steps.lock().await.pop_front();
            match step.unwrap_or(AcceptStep::WaitForever) {
                AcceptStep::Error(error) => Err(error),
                AcceptStep::Pair(pair) => Ok(pair),
                AcceptStep::WaitForever => std::future::pending().await,
            }
        }
    }

    async fn connected_pair() -> (TcpStream, (TcpStream, SocketAddr)) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (client, server) = tokio::join!(TcpStream::connect(addr), listener.accept());
        (client.unwrap(), server.unwrap())
    }

    async fn complete_hello(client: &mut TcpStream, token: &str) {
        let hello = wire::ClientFrame {
            body: Some(wire::client_frame::Body::Hello(wire::ClientHello {
                protocol_version: PROTOCOL_VERSION,
                protocol_fingerprint: tiangz_dbproxy_protocol::PROTOCOL_FINGERPRINT.to_string(),
                auth_token: token.to_string(),
                client_name: "h4-test".to_string(),
                capabilities: Vec::new(),
                required_capabilities: Vec::new(),
            })),
        };
        write_message(client, &hello, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap();
        let reply = read_message::<_, wire::ServerFrame>(client, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            reply.body,
            Some(wire::server_frame::Body::Hello(wire::ServerHello {
                accepted: true,
                ..
            }))
        ));
    }

    #[tokio::test]
    async fn transient_accept_error_backs_off_recovers_and_stays_shutdown_responsive() {
        let token = "0123456789abcdef";
        let config = Arc::new(ServerConfig::new("127.0.0.1:0".parse().unwrap(), token));
        let backend: Arc<dyn DbProxyBackend> = Arc::new(MemoryBackend::new(1).unwrap());
        let (mut client, server_pair) = connected_pair().await;
        #[cfg(windows)]
        let emfile = io::Error::from_raw_os_error(10024);
        #[cfg(not(windows))]
        let emfile = io::Error::from_raw_os_error(24);
        let listener = ScriptedAcceptListener {
            steps: tokio::sync::Mutex::new(std::collections::VecDeque::from([
                AcceptStep::Error(emfile),
                AcceptStep::Pair(server_pair),
                AcceptStep::Error(io::Error::new(io::ErrorKind::OutOfMemory, "transient oom")),
                AcceptStep::WaitForever,
            ])),
        };
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let serve_task = tokio::spawn(serve_with_listener(
            listener,
            Arc::clone(&config),
            backend,
            Arc::new(Vec::new()),
            shutdown_rx,
            Duration::from_millis(20),
        ));

        complete_hello(&mut client, token).await;
        let save = wire::ClientFrame {
            body: Some(wire::client_frame::Body::Request(wire::RequestEnvelope {
                rpc_id: 1,
                body: Some(wire::request_envelope::Body::SaveSnapshot(
                    wire::SaveSnapshotRequest {
                        request_id: "h4-req-1".to_string(),
                        record: Some(wire::RecordKey {
                            namespace: "player".to_string(),
                            key: "1".to_string(),
                        }),
                        schema: "player".to_string(),
                        schema_version: 1,
                        payload: b"ok".to_vec(),
                        expected_revision: None,
                        updated_at_unix_ms: 1,
                        lease_fences: Vec::new(),
                    },
                )),
            })),
        };
        write_message(&mut client, &save, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap();
        let response = read_message::<_, wire::ServerFrame>(&mut client, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            response.body,
            Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                rpc_id: 1,
                error: None,
                ..
            }))
        ));

        shutdown_tx.send(true).unwrap();
        assert!(serve_task.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn peer_reset_and_network_accept_errors_retry_immediately_without_backoff_stall() {
        assert_eq!(
            classify_accept_error(&io::Error::new(io::ErrorKind::ConnectionAborted, "rst")),
            AcceptErrorAction::RetryImmediately
        );
        assert_eq!(
            classify_accept_error(&io::Error::new(
                io::ErrorKind::NetworkUnreachable,
                "net unreach"
            )),
            AcceptErrorAction::RetryImmediately
        );
        assert_eq!(
            classify_accept_error(&io::Error::new(io::ErrorKind::OutOfMemory, "oom")),
            AcceptErrorAction::Backoff
        );
        assert_eq!(
            classify_accept_error(&io::Error::new(io::ErrorKind::InvalidInput, "bad fd")),
            AcceptErrorAction::Permanent
        );

        let token = "0123456789abcdef";
        let config = Arc::new(ServerConfig::new("127.0.0.1:0".parse().unwrap(), token));
        let backend: Arc<dyn DbProxyBackend> = Arc::new(MemoryBackend::new(1).unwrap());
        let (mut client, server_pair) = connected_pair().await;
        let mut steps = std::collections::VecDeque::new();
        for _ in 0..15 {
            steps.push_back(AcceptStep::Error(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "peer rst",
            )));
            steps.push_back(AcceptStep::Error(io::Error::new(
                io::ErrorKind::HostUnreachable,
                "host unreach",
            )));
        }
        steps.push_back(AcceptStep::Pair(server_pair));
        steps.push_back(AcceptStep::WaitForever);
        let listener = ScriptedAcceptListener {
            steps: tokio::sync::Mutex::new(steps),
        };
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        // Set a huge 60s backoff: if per-peer resets slept at all, this test would time out!
        let serve_task = tokio::spawn(serve_with_listener(
            listener,
            Arc::clone(&config),
            backend,
            Arc::new(Vec::new()),
            shutdown_rx,
            Duration::from_secs(60),
        ));
        tokio::time::timeout(Duration::from_secs(2), complete_hello(&mut client, token))
            .await
            .expect("peer RST burst must not trigger accept backoff sleep");
        shutdown_tx.send(true).unwrap();
        assert!(serve_task.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn permanent_accept_error_drains_in_flight_connections_before_returning_error() {
        struct GatedSaveBackend {
            inner: MemoryBackend,
            entered: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
        }

        #[async_trait]
        impl DbProxyBackend for GatedSaveBackend {
            async fn load(
                &self,
                record: &RecordKey,
            ) -> Result<Option<SnapshotEnvelope>, BackendError> {
                self.inner.load(record).await
            }
            async fn save(
                &self,
                request: SnapshotWrite,
            ) -> Result<SnapshotWriteOutcome, BackendError> {
                self.entered.notify_one();
                self.release.notified().await;
                self.inner.save(request).await
            }
            async fn enqueue_snapshot(&self, request: SnapshotWrite) -> Result<(), BackendError> {
                self.inner.enqueue_snapshot(request).await
            }
            async fn apply_transaction(
                &self,
                request: TransactionalWrite,
            ) -> Result<TransactionalWriteOutcome, BackendError> {
                self.inner.apply_transaction(request).await
            }
            async fn load_transaction(
                &self,
                operation_id: &str,
                record: &RecordKey,
            ) -> Result<Option<TransactionReceipt>, BackendError> {
                self.inner.load_transaction(operation_id, record).await
            }
        }

        let token = "0123456789abcdef";
        let mut cfg = ServerConfig::new("127.0.0.1:0".parse().unwrap(), token);
        cfg.shutdown_grace = Duration::from_secs(2);
        let config = Arc::new(cfg);
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let backend: Arc<dyn DbProxyBackend> = Arc::new(GatedSaveBackend {
            inner: MemoryBackend::new(1).unwrap(),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        });

        let (mut client, server_pair) = connected_pair().await;
        let accept_gate = Arc::new(tokio::sync::Notify::new());
        struct DelayedPermanentFailListener {
            first: tokio::sync::Mutex<Option<(TcpStream, SocketAddr)>>,
            fail_signal: Arc<tokio::sync::Notify>,
        }
        impl RpcAcceptListener for DelayedPermanentFailListener {
            async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
                if let Some(pair) = self.first.lock().await.take() {
                    return Ok(pair);
                }
                self.fail_signal.notified().await;
                Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "permanent listener failure",
                ))
            }
        }
        let listener = DelayedPermanentFailListener {
            first: tokio::sync::Mutex::new(Some(server_pair)),
            fail_signal: Arc::clone(&accept_gate),
        };
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let serve_task = tokio::spawn(serve_with_listener(
            listener,
            Arc::clone(&config),
            backend,
            Arc::new(Vec::new()),
            shutdown_rx,
            Duration::from_millis(10),
        ));

        complete_hello(&mut client, token).await;
        let save = wire::ClientFrame {
            body: Some(wire::client_frame::Body::Request(wire::RequestEnvelope {
                rpc_id: 7,
                body: Some(wire::request_envelope::Body::SaveSnapshot(
                    wire::SaveSnapshotRequest {
                        request_id: "h4-drain-1".to_string(),
                        record: Some(wire::RecordKey {
                            namespace: "player".to_string(),
                            key: "7".to_string(),
                        }),
                        schema: "player".to_string(),
                        schema_version: 1,
                        payload: b"in-flight".to_vec(),
                        expected_revision: None,
                        updated_at_unix_ms: 1,
                        lease_fences: Vec::new(),
                    },
                )),
            })),
        };
        write_message(&mut client, &save, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap();
        entered.notified().await;

        // Trigger permanent listener error while RPC 7 is in-flight!
        accept_gate.notify_one();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !serve_task.is_finished(),
            "serve() must drain in-flight RPC before returning permanent listener error"
        );

        // Let RPC 7 complete; client receives its response and connection closes cleanly via conn_shutdown!
        release.notify_one();
        let response = read_message::<_, wire::ServerFrame>(&mut client, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            response.body,
            Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                rpc_id: 7,
                error: None,
                ..
            }))
        ));
        let serve_result = serve_task.await.unwrap();
        assert!(matches!(serve_result, Err(ServerError::Io(_))));
    }

    #[tokio::test]
    async fn oversized_response_returns_error_without_closing_connection() {
        let token = "0123456789abcdef";
        let mut config = ServerConfig::new("127.0.0.1:0".parse().unwrap(), token);
        config.max_frame_bytes = 512;
        config.max_payload_bytes = 512;
        let config = Arc::new(config);
        let backend = Arc::new(MemoryBackend::new(1).unwrap());
        let big_record = RecordKey::new("player", "big").unwrap();
        let small_record = RecordKey::new("player", "small").unwrap();
        backend
            .save(SnapshotWrite {
                request_id: "seed-big".to_string(),
                record: big_record.clone(),
                schema: "player".to_string(),
                schema_version: 1,
                payload: vec![b'x'; 500],
                expected_revision: Some(Revision::ZERO),
                updated_at_unix_ms: 1,
            })
            .await
            .unwrap();
        backend
            .save(SnapshotWrite {
                request_id: "seed-small".to_string(),
                record: small_record.clone(),
                schema: "player".to_string(),
                schema_version: 1,
                payload: b"ok".to_vec(),
                expected_revision: Some(Revision::ZERO),
                updated_at_unix_ms: 1,
            })
            .await
            .unwrap();

        let (mut client, server_pair) = connected_pair().await;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let listener = ScriptedAcceptListener {
            steps: tokio::sync::Mutex::new(std::collections::VecDeque::from([
                AcceptStep::Pair(server_pair),
                AcceptStep::WaitForever,
            ])),
        };
        let serve_task = tokio::spawn(serve_with_listener(
            listener,
            Arc::clone(&config),
            backend,
            Arc::new(Vec::new()),
            shutdown_rx,
            Duration::from_millis(10),
        ));

        complete_hello(&mut client, token).await;
        // RPC 1 asks for the record whose response frame exceeds max_frame_bytes (512).
        write_message(
            &mut client,
            &wire::ClientFrame {
                body: Some(wire::client_frame::Body::Request(wire::RequestEnvelope {
                    rpc_id: 1,
                    body: Some(wire::request_envelope::Body::LoadSnapshot(
                        wire::LoadSnapshotRequest {
                            record: Some(wire::RecordKey {
                                namespace: "player".to_string(),
                                key: "big".to_string(),
                            }),
                            allow_stale: false,
                            min_revision: None,
                        },
                    )),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
        let reply1 = read_message::<_, wire::ServerFrame>(&mut client, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        match reply1.body {
            Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                rpc_id: 1,
                error: Some(err),
                ..
            })) => {
                assert_eq!(err.code, wire::ErrorCode::InvalidRequest as i32);
                assert!(err.message.contains("max_frame_bytes"));
            }
            other => panic!("expected InvalidRequest error for oversized response, got {other:?}"),
        }

        // RPC 2 on the exact same TCP connection must still succeed!
        write_message(
            &mut client,
            &wire::ClientFrame {
                body: Some(wire::client_frame::Body::Request(wire::RequestEnvelope {
                    rpc_id: 2,
                    body: Some(wire::request_envelope::Body::LoadSnapshot(
                        wire::LoadSnapshotRequest {
                            record: Some(wire::RecordKey {
                                namespace: "player".to_string(),
                                key: "small".to_string(),
                            }),
                            allow_stale: false,
                            min_revision: None,
                        },
                    )),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
        let reply2 = read_message::<_, wire::ServerFrame>(&mut client, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            reply2.body,
            Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                rpc_id: 2,
                error: None,
                body: Some(wire::response_envelope::Body::LoadSnapshot(
                    wire::LoadSnapshotResponse { snapshot: Some(_) }
                )),
            }))
        ));
        let _ = shutdown_tx.send(true);
        drop(client);
        serve_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn pre_auth_oversized_client_hello_is_rejected_before_allocating_max_frame() {
        let token = "0123456789abcdef";
        let config = Arc::new(ServerConfig::new("127.0.0.1:0".parse().unwrap(), token));
        let backend = Arc::new(MemoryBackend::new(1).unwrap());
        let (mut client, server_pair) = connected_pair().await;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let listener = ScriptedAcceptListener {
            steps: tokio::sync::Mutex::new(std::collections::VecDeque::from([
                AcceptStep::Pair(server_pair),
                AcceptStep::WaitForever,
            ])),
        };
        let serve_task = tokio::spawn(serve_with_listener(
            listener,
            Arc::clone(&config),
            backend,
            Arc::new(Vec::new()),
            shutdown_rx,
            Duration::from_millis(10),
        ));

        // Send a 5000-byte ClientHello frame (> MAX_HANDSHAKE_FRAME_BYTES = 4096)
        // even though server max_frame_bytes defaults to 16 MiB.
        let oversized_hello = wire::ClientFrame {
            body: Some(wire::client_frame::Body::Hello(wire::ClientHello {
                protocol_version: PROTOCOL_VERSION,
                protocol_fingerprint: tiangz_dbproxy_protocol::PROTOCOL_FINGERPRINT.to_string(),
                auth_token: token.to_string(),
                client_name: "a".repeat(MAX_HANDSHAKE_FRAME_BYTES + 256),
                capabilities: Vec::new(),
                required_capabilities: Vec::new(),
            })),
        };
        write_message(&mut client, &oversized_hello, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap();
        let reply =
            read_message::<_, wire::ServerFrame>(&mut client, DEFAULT_MAX_FRAME_BYTES).await;
        assert!(
            matches!(reply, Ok(None) | Err(_)),
            "pre-auth oversized ClientHello must be rejected by closing connection, got {reply:?}"
        );
        let _ = shutdown_tx.send(true);
        serve_task.await.unwrap().unwrap();
    }

    #[test]
    fn request_exceeds_ordering_limits_catches_oversized_batches_before_admit() {
        let oversized_loads =
            wire::request_envelope::Body::LoadMultiSnapshot(wire::LoadMultiSnapshotRequest {
                records: (0..=MAX_BATCH_LOAD_RECORDS)
                    .map(|i| wire::RecordKey {
                        namespace: "player".to_string(),
                        key: i.to_string(),
                    })
                    .collect(),
                allow_stale: false,
                min_revisions: Vec::new(),
            });
        assert!(request_exceeds_ordering_limits(Some(&oversized_loads)));

        let normal_loads =
            wire::request_envelope::Body::LoadMultiSnapshot(wire::LoadMultiSnapshotRequest {
                records: vec![wire::RecordKey {
                    namespace: "player".to_string(),
                    key: "1".to_string(),
                }],
                allow_stale: false,
                min_revisions: Vec::new(),
            });
        assert!(!request_exceeds_ordering_limits(Some(&normal_loads)));
    }

    #[tokio::test]
    async fn oversized_write_response_closes_connection_instead_of_returning_invalid_request() {
        struct OversizedApplyTxBackend(MemoryBackend);

        #[async_trait::async_trait]
        impl DbProxyBackend for OversizedApplyTxBackend {
            async fn load(
                &self,
                record: &RecordKey,
            ) -> Result<Option<SnapshotEnvelope>, BackendError> {
                self.0.load(record).await
            }
            async fn save(
                &self,
                request: SnapshotWrite,
            ) -> Result<SnapshotWriteOutcome, BackendError> {
                self.0.save(request).await
            }
            async fn enqueue_snapshot(&self, request: SnapshotWrite) -> Result<(), BackendError> {
                self.0.enqueue_snapshot(request).await
            }
            async fn apply_transaction(
                &self,
                mut request: TransactionalWrite,
            ) -> Result<TransactionalWriteOutcome, BackendError> {
                // Commit into MemoryBackend, then return an oversized result exceeding max_frame_bytes (512).
                request.result = vec![b'R'; 600];
                self.0.apply_transaction(request).await
            }
            async fn load_transaction(
                &self,
                operation_id: &str,
                record: &RecordKey,
            ) -> Result<Option<TransactionReceipt>, BackendError> {
                self.0.load_transaction(operation_id, record).await
            }
        }

        let token = "0123456789abcdef";
        let mut config = ServerConfig::new("127.0.0.1:0".parse().unwrap(), token);
        config.max_frame_bytes = 512;
        config.max_payload_bytes = 512;
        let config = Arc::new(config);
        let backend = Arc::new(OversizedApplyTxBackend(MemoryBackend::new(1).unwrap()));
        let (mut client, server_pair) = connected_pair().await;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let listener = ScriptedAcceptListener {
            steps: tokio::sync::Mutex::new(std::collections::VecDeque::from([
                AcceptStep::Pair(server_pair),
                AcceptStep::WaitForever,
            ])),
        };
        let serve_task = tokio::spawn(serve_with_listener(
            listener,
            Arc::clone(&config),
            backend.clone(),
            Arc::new(Vec::new()),
            shutdown_rx,
            Duration::from_millis(10),
        ));

        complete_hello(&mut client, token).await;
        write_message(
            &mut client,
            &wire::ClientFrame {
                body: Some(wire::client_frame::Body::Request(wire::RequestEnvelope {
                    rpc_id: 1,
                    body: Some(wire::request_envelope::Body::ApplyTransaction(
                        wire::ApplyTransactionRequest {
                            operation_id: "op-oversized-resp".to_string(),
                            record: Some(wire::RecordKey {
                                namespace: "player".to_string(),
                                key: "tx-1".to_string(),
                            }),
                            schema: "player".to_string(),
                            schema_version: 1,
                            payload: b"ok".to_vec(),
                            expected_revision: 0,
                            updated_at_unix_ms: 1,
                            result: b"small-req".to_vec(),
                            lease_fences: Vec::new(),
                        },
                    )),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();

        // Connection MUST close (EOF / error) instead of returning ErrorCode::InvalidRequest!
        let reply =
            read_message::<_, wire::ServerFrame>(&mut client, DEFAULT_MAX_FRAME_BYTES).await;
        assert!(
            matches!(reply, Ok(None) | Err(_)),
            "oversized committed write response must close connection instead of returning InvalidRequest, got {reply:?}"
        );
        // Verify the write really committed in the backend.
        let committed = backend
            .load(&RecordKey::new("player", "tx-1").unwrap())
            .await
            .unwrap()
            .expect("transaction must have committed");
        assert_eq!(committed.payload, b"ok");

        let _ = shutdown_tx.send(true);
        drop(client);
        serve_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn abort_on_drop_finish_aborts_task_when_cancelled() {
        struct DropSignal(Option<tokio::sync::oneshot::Sender<()>>);
        impl Drop for DropSignal {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }

        let (aborted_tx, aborted_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let _guard = DropSignal(Some(aborted_tx));
            std::future::pending::<()>().await;
        });
        let guard = AbortOnDrop::new(handle);

        // Cancel `finish().await` via timeout; `Drop` must still abort the inner JoinHandle!
        assert!(
            tokio::time::timeout(Duration::from_millis(20), guard.finish())
                .await
                .is_err()
        );
        tokio::time::timeout(Duration::from_secs(1), aborted_rx)
            .await
            .expect("cancelling AbortOnDrop::finish() must abort the spawned task")
            .unwrap();
    }

    #[test]
    fn backlog_batch_metrics_account_for_claim_time_and_mixed_batch_quarantines() {
        let metrics = DbProxyMetrics::default();

        // Case 1: claim-time corrupt entries quarantined with zero valid leases left to commit.
        record_backlog_batch_metrics(&metrics, 0, 2, false, Duration::from_millis(5));
        let rendered = metrics.prometheus("postgres_redis");
        assert!(rendered.contains("dbproxy_backlog_quarantined_items_total 2"));
        assert!(rendered.contains("dbproxy_backlog_polls_total{result=\"quarantined\"} 1"));

        // Case 2: mixed batch with both quarantined items AND a transient failure.
        record_backlog_batch_metrics(&metrics, 1, 3, true, Duration::from_millis(8));
        let rendered = metrics.prometheus("postgres_redis");
        assert!(
            rendered.contains("dbproxy_backlog_quarantined_items_total 5"),
            "quarantined items in a mixed failing batch must still be counted: {rendered}"
        );
        assert!(rendered.contains("dbproxy_backlog_polls_total{result=\"failure\"} 1"));
    }

    #[test]
    fn classify_accept_error_covers_os_and_kind_branches() {
        #[cfg(unix)]
        {
            for code in [libc::ENOMEM, libc::ENFILE, libc::EMFILE, libc::ENOBUFS] {
                assert!(matches!(
                    classify_accept_error(&io::Error::from_raw_os_error(code)),
                    AcceptErrorAction::Backoff
                ));
            }
            for code in [
                libc::ECONNABORTED,
                libc::ECONNRESET,
                libc::ECONNREFUSED,
                libc::EINTR,
                libc::ETIMEDOUT,
                libc::EPROTO,
                libc::ENOPROTOOPT,
                libc::EHOSTDOWN,
                libc::EHOSTUNREACH,
                libc::EOPNOTSUPP,
                libc::ENETDOWN,
                libc::ENETUNREACH,
            ] {
                assert!(matches!(
                    classify_accept_error(&io::Error::from_raw_os_error(code)),
                    AcceptErrorAction::RetryImmediately
                ));
            }
            #[cfg(target_os = "linux")]
            assert!(matches!(
                classify_accept_error(&io::Error::from_raw_os_error(libc::ENONET)),
                AcceptErrorAction::RetryImmediately
            ));
            assert!(matches!(
                classify_accept_error(&io::Error::from_raw_os_error(libc::EBADF)),
                AcceptErrorAction::Permanent
            ));
        }

        #[cfg(windows)]
        {
            for code in [10024, 10055] {
                assert!(matches!(
                    classify_accept_error(&io::Error::from_raw_os_error(code)),
                    AcceptErrorAction::Backoff
                ));
            }
            for code in [
                10004, 10035, 10050, 10051, 10052, 10053, 10054, 10060, 10061, 10064, 10065, 11002,
            ] {
                assert!(matches!(
                    classify_accept_error(&io::Error::from_raw_os_error(code)),
                    AcceptErrorAction::RetryImmediately
                ));
            }
        }
    }

    #[test]
    fn is_read_only_response_body_and_ordering_limits_cover_all_variants() {
        let record = wire::RecordKey {
            namespace: "player".to_string(),
            key: "1".to_string(),
        };
        let write = wire::SaveSnapshotRequest {
            request_id: "r".to_string(),
            record: Some(record.clone()),
            schema: "s".to_string(),
            schema_version: 1,
            payload: Vec::new(),
            expected_revision: None,
            updated_at_unix_ms: 1,
            lease_fences: Vec::new(),
        };
        let tx_write = wire::TransactionalRecordWrite {
            record: Some(record.clone()),
            schema: "s".to_string(),
            schema_version: 1,
            expected_revision: 0,
            payload: Vec::new(),
            updated_at_unix_ms: 1,
        };

        let read_responses = [
            wire::response_envelope::Body::LoadSnapshot(wire::LoadSnapshotResponse {
                snapshot: None,
            }),
            wire::response_envelope::Body::LoadMultiSnapshot(wire::LoadMultiSnapshotResponse {
                entries: Vec::new(),
            }),
            wire::response_envelope::Body::LoadTransaction(wire::LoadTransactionResponse {
                receipt: None,
            }),
            wire::response_envelope::Body::LoadMultiTransaction(
                wire::LoadMultiTransactionResponse { receipt: None },
            ),
            wire::response_envelope::Body::LoadTrade(wire::LoadTradeResponse { trade: None }),
            wire::response_envelope::Body::LoadTradeTransaction(
                wire::LoadTradeTransactionResponse { receipt: None },
            ),
        ];
        for body in &read_responses {
            assert!(is_read_only_response_body(body));
        }
        let write_responses = [
            wire::response_envelope::Body::SaveSnapshot(wire::SaveSnapshotResponse {
                disposition: 1,
                revision: 1,
            }),
            wire::response_envelope::Body::SaveMultiSnapshot(wire::SaveMultiSnapshotResponse {
                entries: Vec::new(),
            }),
            wire::response_envelope::Body::EnqueueSnapshot(wire::EnqueueSnapshotResponse {
                accepted: true,
            }),
            wire::response_envelope::Body::EnqueueMultiSnapshot(
                wire::EnqueueMultiSnapshotResponse {
                    entries: Vec::new(),
                },
            ),
            wire::response_envelope::Body::ApplyTransaction(wire::ApplyTransactionResponse {
                disposition: 1,
                new_revision: 1,
                result: Vec::new(),
            }),
            wire::response_envelope::Body::ApplyMultiTransaction(
                wire::ApplyMultiTransactionResponse {
                    disposition: 1,
                    records: Vec::new(),
                    result: Vec::new(),
                },
            ),
            wire::response_envelope::Body::CommitRecords(wire::ApplyMultiTransactionResponse {
                disposition: 1,
                records: Vec::new(),
                result: Vec::new(),
            }),
            wire::response_envelope::Body::ApplyTradeTransaction(
                wire::ApplyTradeTransactionResponse {
                    disposition: 1,
                    receipt: None,
                },
            ),
        ];
        for body in &write_responses {
            assert!(!is_read_only_response_body(body));
        }

        assert!(request_exceeds_ordering_limits(None));
        assert!(request_exceeds_ordering_limits(Some(
            &wire::request_envelope::Body::SaveMultiSnapshot(wire::SaveMultiSnapshotRequest {
                writes: vec![write.clone(); MAX_BATCH_SNAPSHOT_WRITES + 1],
                lease_fences: Vec::new(),
            })
        )));
        assert!(request_exceeds_ordering_limits(Some(
            &wire::request_envelope::Body::EnqueueMultiSnapshot(
                wire::EnqueueMultiSnapshotRequest {
                    writes: vec![write; MAX_BATCH_SNAPSHOT_WRITES + 1],
                }
            )
        )));
        assert!(request_exceeds_ordering_limits(Some(
            &wire::request_envelope::Body::ApplyMultiTransaction(
                wire::ApplyMultiTransactionRequest {
                    operation_id: "op".to_string(),
                    writes: vec![tx_write.clone(); MAX_TRANSACTION_RECORDS + 1],
                    result: Vec::new(),
                    lease_fences: Vec::new(),
                }
            )
        )));
        assert!(request_exceeds_ordering_limits(Some(
            &wire::request_envelope::Body::CommitRecords(wire::CommitRecordsRequest {
                operation_id: "op".to_string(),
                writes: vec![tx_write],
                result: Vec::new(),
                appends: Vec::new(),
                outbox_events: vec![wire::OutboxEvent::default(); MAX_OUTBOX_EVENTS + 1],
                lease_fences: Vec::new(),
            })
        )));
        assert!(!request_exceeds_ordering_limits(Some(
            &wire::request_envelope::Body::LoadSnapshot(wire::LoadSnapshotRequest {
                record: Some(record),
                allow_stale: false,
                min_revision: None,
            })
        )));
    }

    #[test]
    fn backend_error_permanent_classification_covers_core_and_storage_variants() {
        let rec = RecordKey::new("player", "1").unwrap();
        for permanent in [
            BackendError::Core(StoreError::InvalidKey("bad")),
            BackendError::Core(StoreError::InvalidField("bad")),
            BackendError::Core(StoreError::EmptyRequestId),
            BackendError::Core(StoreError::QueuedSnapshotRequiresUnconditionalWrite {
                record: rec.clone(),
            }),
            BackendError::Core(StoreError::IdempotencyConflict {
                request_id: "r".into(),
            }),
            BackendError::Core(StoreError::RevisionExhausted {
                record: rec.clone(),
            }),
            BackendError::Storage(StorageError::TimestampTooLarge {
                record: rec.clone(),
            }),
            BackendError::Storage(StorageError::RevisionTooLarge {
                record: rec.clone(),
            }),
            BackendError::Storage(StorageError::SchemaVersionTooLarge { record: rec }),
        ] {
            assert!(
                permanent.is_permanent_backlog_item_error(),
                "expected permanent: {permanent:?}"
            );
        }
        assert!(
            !BackendError::Core(StoreError::FlushQueueFull { capacity: 1 })
                .is_permanent_backlog_item_error()
        );
        assert!(
            !BackendError::Storage(StorageError::InvalidBacklogLease)
                .is_permanent_backlog_item_error()
        );
        assert!(!BackendError::Worker("boom".into()).is_permanent_backlog_item_error());
    }

    #[cfg(not(feature = "acceptance-trace"))]
    #[tokio::test]
    async fn write_responses_returns_timeout_when_peer_stalls_socket() {
        let (_client_keep_unread, (server_stream, _addr)) = connected_pair().await;
        let (_read_half, write_half) = server_stream.into_split();
        let (tx, rx) = mpsc::channel(64);
        let (closed_tx, closed_rx) = watch::channel(false);
        let huge = wire::ServerFrame {
            body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                rpc_id: 1,
                error: None,
                body: Some(wire::response_envelope::Body::LoadSnapshot(
                    wire::LoadSnapshotResponse {
                        snapshot: Some(wire::SnapshotEnvelope {
                            record: Some(wire::RecordKey {
                                namespace: "player".into(),
                                key: "stall".into(),
                            }),
                            schema: "s".into(),
                            schema_version: 1,
                            revision: 1,
                            payload: vec![b'z'; 1_000_000],
                            updated_at_unix_ms: 1,
                        }),
                    },
                )),
            })),
        };
        for _ in 0..64 {
            tx.send(huge.clone()).await.unwrap();
        }
        drop(tx);
        let err = write_responses(
            write_half,
            rx,
            2_000_000,
            Duration::from_millis(50),
            closed_tx,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err,
            ProtocolError::Io(ref io_err) if io_err.kind() == io::ErrorKind::TimedOut
        ));
        assert!(*closed_rx.borrow());
    }

    #[test]
    fn request_ordering_serializes_era_rotation_around_lease_resources_without_serializing_distinct_resources()
     {
        let mut ordering = RequestOrdering::default();

        // Two distinct lease resources run concurrently with zero mutual predecessors.
        let (preds_a, done_a) = ordering.admit(HashSet::from([OrderKey::LeaseResource(
            "map_instance".into(),
            "r-1".into(),
        )]));
        assert!(preds_a.is_empty());
        let (preds_b, done_b) = ordering.admit(HashSet::from([OrderKey::LeaseResource(
            "map_instance".into(),
            "r-2".into(),
        )]));
        assert!(preds_b.is_empty());

        // Pipelined RotateLeaseAuthorityEra must wait on BOTH in-flight lease resources.
        let (preds_rot, done_rot) = ordering.admit(HashSet::from([OrderKey::LeaseAuthority]));
        assert_eq!(preds_rot.len(), 2);

        // Subsequent distinct lease resources wait on RotateLeaseAuthorityEra, not on each other.
        let (preds_c, done_c) = ordering.admit(HashSet::from([OrderKey::LeaseResource(
            "map_instance".into(),
            "r-3".into(),
        )]));
        assert_eq!(preds_c.len(), 1);
        let (preds_d, done_d) = ordering.admit(HashSet::from([OrderKey::LeaseResource(
            "map_instance".into(),
            "r-4".into(),
        )]));
        assert_eq!(preds_d.len(), 1);
        assert!(preds_c[0].same_channel(&preds_d[0]));

        drop((done_a, done_b, done_rot, done_c, done_d));
    }
}
