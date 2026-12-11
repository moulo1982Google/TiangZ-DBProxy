use std::{
    env,
    error::Error,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tiangz_dbproxy_server::{
    DbProxyBackend, DbProxyMetrics, DbProxyServer, MAINTENANCE_POSTGRES_CONNECTIONS, MemoryBackend,
    ObservabilityServer, RetryWorkerPolicy, ServerConfig, StorageBackend, StorageBackendConfig,
    config::{ResolvedDbProxyConfig, ResolvedStorage, config_path_from_args, load_config},
    crash_diagnostics, run_backlog_worker_observed, run_cache_repair_worker_observed,
    run_outbox_worker_observed, run_storage_metrics_poller, tenant_span,
};
use tokio::{sync::watch, task::JoinSet};
use tracing::Instrument;
use tracing_subscriber::EnvFilter;

// Shared by production (always true) and the opt-in acceptance example.
// This is not a production command-line or configuration switch.
pub fn main(receipt_cleanup: bool) -> Result<(), Box<dyn Error>> {
    main_with_acceptance_worker(receipt_cleanup, None)
}

pub type AcceptanceWorker = fn(
    Arc<StorageBackend>,
    Arc<DbProxyMetrics>,
    watch::Receiver<bool>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

pub fn main_with_acceptance_worker(
    receipt_cleanup: bool,
    acceptance_worker: Option<AcceptanceWorker>,
) -> Result<(), Box<dyn Error>> {
    let args = env::args().collect::<Vec<_>>();
    if args.get(1).is_some_and(|a| a == "--check-config") {
        if args.len() != 3 {
            return Err("usage: --check-config PATH".into());
        }
        tiangz_dbproxy_server::config::check_config(&args[2])?;
        println!(
            "Configuration structure and capabilities verified; no environment secrets read, no connections opened. Secret availability is checked at startup."
        );
        return Ok(());
    }
    if args
        .get(1)
        .is_some_and(|a| a == "--check-tenants" || a == "--tenants")
    {
        if args.len() != 3 {
            return Err("usage: --tenants PATH or --check-tenants PATH".into());
        }
        let path = std::path::Path::new(&args[2]);
        if args[1] == "--check-tenants" {
            tiangz_dbproxy_server::tenant_config::check_deployment(path)?;
            println!(
                "Tenant structure checked offline; credential and storage isolation checks run at startup."
            );
            return Ok(());
        }
        let (deployment, configs) = tiangz_dbproxy_server::tenant_config::load_deployment(path)?;
        // 崩溃诊断是进程级设置，`load_deployment` 已校验各租户一致。
        // Crash diagnostics are process-wide; `load_deployment` already checked that tenants agree.
        init_logging_and_crash_diagnostics(&configs)?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(configs[0].runtime_worker_threads)
            .enable_all()
            .build()?;
        return runtime.block_on(async move {
            let mut tenants = Vec::new();
            for (declaration, config) in deployment.tenants.into_iter().zip(configs) {
                // Tasks the backend spawns while connecting keep this tenant's log span.
                let (backend, durable) = prepare_backend(&config)
                    .instrument(tenant_span(Some(&declaration.id)))
                    .await?;
                tenants.push((Some(declaration.id), config, backend, durable));
            }
            run_servers(
                tenants,
                Some((deployment.listen_addr, deployment.max_connections)),
                receipt_cleanup,
                acceptance_worker,
            )
            .await
        });
    }
    let config_path = config_path_from_args(env::args())?;
    let config = load_config(config_path)?;
    init_logging_and_crash_diagnostics(std::slice::from_ref(&config))?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.runtime_worker_threads)
        .enable_all()
        .build()?;
    runtime.block_on(run(config, receipt_cleanup, acceptance_worker))
}

/// 关闭崩溃诊断时日志初始化与以前完全相同；启用时标准输出同时写入最近日志缓冲。
/// With crash diagnostics off, logging is set up exactly as before; when on, stdout output is also kept in the
/// recent-log buffer.
fn init_logging_and_crash_diagnostics(
    configs: &[ResolvedDbProxyConfig],
) -> Result<(), Box<dyn Error>> {
    let config = &configs[0];
    // 自测只允许在全部是内存后端的进程里运行。 / Self-tests only run when every tenant uses the memory backend.
    let memory_backend_only = configs
        .iter()
        .all(|config| matches!(config.storage, ResolvedStorage::Memory { .. }));
    let filter = EnvFilter::try_new(&config.log_filter)?;
    let recent = crash_diagnostics::recent_log_buffer(&config.crash_diagnostics);
    match recent.clone() {
        Some(recent) => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .with_writer(crash_diagnostics::TeeMakeWriter::stdout(recent))
            .init(),
        None => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .init(),
    }
    crash_diagnostics::install(&config.crash_diagnostics, recent, memory_backend_only)?;
    Ok(())
}

type BackendPair = (Arc<dyn DbProxyBackend>, Option<Arc<StorageBackend>>);
type TenantRuntime = (
    Option<String>,
    ResolvedDbProxyConfig,
    Arc<dyn DbProxyBackend>,
    Option<Arc<StorageBackend>>,
);

async fn run(
    config: ResolvedDbProxyConfig,
    receipt_cleanup: bool,
    acceptance_worker: Option<AcceptanceWorker>,
) -> Result<(), Box<dyn Error>> {
    let (backend, durable) = prepare_backend(&config).await?;
    run_servers(
        vec![(None, config, backend, durable)],
        None,
        receipt_cleanup,
        acceptance_worker,
    )
    .await
}

async fn prepare_backend(config: &ResolvedDbProxyConfig) -> Result<BackendPair, Box<dyn Error>> {
    match config.storage.clone() {
        ResolvedStorage::PostgresRedis {
            postgres_url,
            redis_url,
            cache_redis_url,
            authoritative_read_namespaces,
            shards,
            postgres_read_connections,
            receipt_retention_hours: _,
            operation_receipt_retention_days: _,
            retired_operation_retention_days: _,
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
            producer_watermark_purge_enabled: _,
            producer_sealed_epoch_retention_secs: _,
            producer_watermark_enabled,
            lease_fencing_enabled,
            lease_request_purge_enabled: _,
            lease_request_retention_secs: _,
            lease_request_purge_batch_size: _,
            lease_request_purge_interval_secs: _,
        } => {
            let storage_config = StorageBackendConfig {
                shard_count: shards,
                read_connection_count: usize::from(postgres_read_connections),
                tiered: tiangz_dbproxy_storage::TieredSnapshotStoreConfig {
                    postgres: tiangz_dbproxy_storage::PostgresRequestConfig {
                        connection_wait_timeout: Duration::from_millis(
                            postgres_connection_wait_timeout_ms,
                        ),
                        reconnect_cooldown: Duration::from_millis(postgres_reconnect_cooldown_ms),
                    },
                    cache_operation_timeout: Duration::from_millis(cache_operation_timeout_ms),
                    fallback: tiangz_dbproxy_storage::CacheFallbackConfig {
                        max_concurrent: cache_fallback_concurrency,
                        timeout: Duration::from_millis(cache_fallback_timeout_ms),
                    },
                    circuit: tiangz_dbproxy_storage::CacheFallbackCircuitConfig {
                        failure_threshold: cache_fallback_circuit_failure_threshold,
                        cooldown: Duration::from_millis(cache_fallback_circuit_cooldown_ms),
                    },
                    lock: tiangz_dbproxy_storage::CacheFallbackLockConfig {
                        lease: Duration::from_millis(cache_fallback_lock_lease_ms),
                        wait: Duration::from_millis(cache_fallback_lock_wait_ms),
                        poll_interval: Duration::from_millis(cache_fallback_lock_poll_ms),
                    },
                    cache: tiangz_dbproxy_storage::SnapshotCacheConfig {
                        ttl: Duration::from_millis(cache_ttl_ms),
                        ttl_jitter: Duration::from_millis(cache_ttl_jitter_ms),
                        negative_ttl: Duration::from_millis(cache_negative_ttl_ms),
                        stale_while_revalidate: Duration::from_millis(
                            cache_stale_while_revalidate_ms,
                        ),
                        cache_embedded_revision,
                    },
                },
                enqueue: config.backlog_enqueue_config,
            };
            let backend = Arc::new(
                StorageBackend::connect_with_outbox(
                    &postgres_url,
                    &redis_url,
                    &cache_redis_url,
                    storage_config,
                    &config.outbox_relay,
                )
                .await?
                .with_authoritative_read_namespaces(authoritative_read_namespaces.into_vec())?
                .with_producer_watermark_enabled(producer_watermark_enabled)
                .with_lease_fencing_enabled(lease_fencing_enabled),
            );
            tracing::info!(
                write_connections = storage_config.shard_count,
                read_connections = storage_config.read_connection_count,
                maintenance_connections = MAINTENANCE_POSTGRES_CONNECTIONS,
                total_postgres_connections = storage_config.postgres_connection_budget(),
                producer_watermark_enabled,
                lease_fencing_enabled,
                "PostgreSQL connection budget for this tenant"
            );
            let server_backend: Arc<dyn DbProxyBackend> = backend.clone();
            Ok((server_backend, Some(backend)))
        }
        ResolvedStorage::Memory {
            shards,
            producer_watermark_enabled,
            lease_fencing_enabled,
        } => {
            let backend: Arc<dyn DbProxyBackend> = Arc::new(
                MemoryBackend::with_producer_watermark_enabled(shards, producer_watermark_enabled)?
                    .with_lease_fencing_enabled(lease_fencing_enabled),
            );
            Ok((backend, None))
        }
    }
}

async fn run_servers(
    tenants: Vec<TenantRuntime>,
    shared: Option<(std::net::SocketAddr, usize)>,
    receipt_cleanup: bool,
    acceptance_worker: Option<AcceptanceWorker>,
) -> Result<(), Box<dyn Error>> {
    let config = &tenants[0].1;
    let grace = config.shutdown_grace;
    let mut server_config = ServerConfig::new(config.listen_addr, config.auth_token.clone());
    server_config.max_frame_bytes = config.max_frame_bytes;
    server_config.max_payload_bytes = config.max_payload_bytes;
    server_config.max_connections = shared.map_or(config.max_connections, |value| value.1);
    server_config.listen_addr = shared.map_or(config.listen_addr, |value| value.0);
    server_config.max_in_flight_per_connection = config.max_in_flight_per_connection;
    server_config.handshake_timeout = config.handshake_timeout;
    server_config.shutdown_grace = grace;
    let admission_metrics = Arc::new(DbProxyMetrics::default());
    server_config.metrics = Arc::clone(&admission_metrics);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    // `workers` holds ONLY permanent background daemons (receipt cleanup, operation retirement,
    // storage metrics poller, backlog, cache repair, outbox) that loop until `shutdown_rx` becomes
    // true. Any early exit before shutdown is treated as fatal. Test/probe tasks (`acceptance_worker`)
    // may exit early on their own stop signal and live in `acceptance_workers` instead.
    let mut workers = JoinSet::new();
    let mut acceptance_workers = JoinSet::new();
    let mut monitors = Vec::new();
    let mut routes = Vec::new();
    let mut tenant_metrics = Vec::new();
    for (id, config, backend, durable_backend) in &tenants {
        let metrics = if shared.is_some() {
            Arc::new(DbProxyMetrics::default())
        } else {
            Arc::clone(&admission_metrics)
        };
        if durable_backend.is_some() {
            metrics.require_healthy_dependencies();
        }
        if let Some(durable) = durable_backend {
            *metrics
                .outbox_relay
                .lock()
                .unwrap_or_else(|error| error.into_inner()) =
                Some(Arc::clone(&durable.outbox_relay_metrics));
        }
        if let Some(id) = id {
            routes.push(tiangz_dbproxy_server::TenantBackend::new(
                id,
                &config.auth_token,
                Arc::clone(backend),
                config.max_connections,
                Arc::clone(&metrics),
            )?);
        }
        tenant_metrics.push(metrics);
    }
    let signal_listener = shutdown_listener(
        shutdown_tx.clone(),
        std::iter::once(Arc::clone(&admission_metrics))
            .chain(tenant_metrics.iter().cloned())
            .collect(),
    )?;
    // 先绑定并校验所有监听端口；失败时尚未启动后台任务。
    // Bind every listener before spawning background work.
    let server = if shared.is_some() {
        DbProxyServer::bind_tenants(server_config, routes).await?
    } else {
        DbProxyServer::bind(server_config, Arc::clone(&tenants[0].2)).await?
    };
    for ((_, config, _, _), metrics) in tenants.iter().zip(&tenant_metrics) {
        if let Some(address) = config.observability_listen_addr {
            match ObservabilityServer::start_with_binding_policy(
                address,
                config.observability_allow_non_loopback,
                Arc::clone(metrics),
                config.storage.name(),
                shutdown_rx.clone(),
            )
            .await
            {
                Ok(monitor) => monitors.push(monitor),
                Err(error) => {
                    let _ = shutdown_tx.send(true);
                    for monitor in monitors {
                        monitor.stop().await;
                    }
                    return Err(error.into());
                }
            }
        }
    }
    for ((id, config, _, durable_backend), metrics) in tenants.iter().zip(&tenant_metrics) {
        let durable_backend = durable_backend.clone();
        // Every worker of this tenant logs inside its span (none for a single-tenant process).
        let span = tenant_span(id.as_deref());
        if let Some(backend) = durable_backend {
            if let Some(worker) = acceptance_worker {
                acceptance_workers.spawn(worker(
                    Arc::clone(&backend),
                    Arc::clone(metrics),
                    shutdown_rx.clone(),
                ));
            }
            if receipt_cleanup {
                workers.spawn(
                    tiangz_dbproxy_server::run_receipt_cleanup_worker(
                        Arc::clone(&backend),
                        id.clone().unwrap_or_else(|| "legacy".to_string()),
                        config
                            .storage
                            .receipt_retention()
                            .expect("a durable backend always comes from postgresRedis storage"),
                        Arc::clone(metrics),
                        shutdown_rx.clone(),
                    )
                    .instrument(span.clone()),
                );
                workers.spawn(
                    tiangz_dbproxy_server::run_operation_retirement_worker(
                        Arc::clone(&backend),
                        id.clone().unwrap_or_else(|| "legacy".to_string()),
                        config
                            .storage
                            .operation_receipt_retention()
                            .expect("a durable backend always comes from postgresRedis storage"),
                        config
                            .storage
                            .retired_operation_retention()
                            .expect("a durable backend always comes from postgresRedis storage"),
                        Arc::clone(metrics),
                        shutdown_rx.clone(),
                    )
                    .instrument(span.clone()),
                );
                if config.storage.producer_watermark_purge_enabled() {
                    workers.spawn(
                        tiangz_dbproxy_server::run_producer_result_purge_worker(
                            Arc::clone(&backend),
                            id.clone().unwrap_or_else(|| "legacy".to_string()),
                            tiangz_dbproxy_server::DEFAULT_PRODUCER_PURGE_BATCH_SIZE,
                            config.storage.producer_sealed_epoch_retention().expect(
                                "a durable backend always comes from postgresRedis storage",
                            ),
                            Arc::clone(metrics),
                            shutdown_rx.clone(),
                        )
                        .instrument(span.clone()),
                    );
                } else {
                    tracing::info!(
                        tenant = id.as_deref().unwrap_or("legacy"),
                        "producer watermark physical purge disabled; watermark enforcement remains active"
                    );
                }
                if config.storage.lease_request_purge_enabled() {
                    workers.spawn(
                        tiangz_dbproxy_server::run_lease_request_purge_worker(
                            Arc::clone(&backend),
                            id.clone().unwrap_or_else(|| "legacy".to_string()),
                            config.storage.lease_request_purge_policy().expect(
                                "a durable backend always comes from postgresRedis storage",
                            ),
                            Arc::clone(metrics),
                            shutdown_rx.clone(),
                        )
                        .instrument(span.clone()),
                    );
                } else {
                    tracing::info!(
                        tenant = id.as_deref().unwrap_or("legacy"),
                        "lease request receipt physical purge disabled"
                    );
                }
            } else {
                tracing::info!(
                    tenant = id.as_deref().unwrap_or("legacy"),
                    "acceptance host: receipt cleanup disabled"
                );
            }
            workers.spawn(
                run_storage_metrics_poller(
                    Arc::clone(&backend),
                    Arc::clone(metrics),
                    Duration::from_secs(5),
                    shutdown_rx.clone(),
                )
                .instrument(span.clone()),
            );
            for _ in 0..config.backlog_workers {
                workers.spawn(
                    run_backlog_worker_observed(
                        Arc::clone(&backend),
                        config.backlog_lease_ms,
                        config.backlog_idle_delay,
                        config.backlog_failure_delay,
                        shutdown_rx.clone(),
                        Some(Arc::clone(metrics)),
                    )
                    .instrument(span.clone()),
                );
            }
            let instance = worker_instance_id();
            let cache_repair_policy = RetryWorkerPolicy {
                lease_ms: config.cache_repair.lease_ms,
                base_retry_delay_ms: config.cache_repair.base_retry_delay_ms,
                max_retry_delay_ms: config.cache_repair.max_retry_delay_ms,
                max_attempts: config.cache_repair.max_attempts,
            };
            for index in 0..config.cache_repair.workers {
                workers.spawn(
                    run_cache_repair_worker_observed(
                        Arc::clone(&backend),
                        format!("cache-repair-{instance}-{index}"),
                        cache_repair_policy,
                        config.cache_repair.idle_delay,
                        shutdown_rx.clone(),
                        Some(Arc::clone(metrics)),
                    )
                    .instrument(span.clone()),
                );
            }
            let outbox_policy = RetryWorkerPolicy {
                lease_ms: config.outbox.lease_ms,
                base_retry_delay_ms: config.outbox.base_retry_delay_ms,
                max_retry_delay_ms: config.outbox.max_retry_delay_ms,
                max_attempts: config.outbox.max_attempts,
            };
            for index in 0..config.outbox.workers {
                workers.spawn(
                    run_outbox_worker_observed(
                        Arc::clone(&backend),
                        format!("outbox-{instance}-{index}"),
                        outbox_policy,
                        config.outbox.idle_delay,
                        shutdown_rx.clone(),
                        Some(Arc::clone(metrics)),
                    )
                    .instrument(span.clone()),
                );
            }
        }

        metrics.mark_ready();
        tracing::info!(
            tenant = id.as_deref().unwrap_or("legacy"),
            storage_backend = config.storage.name(),
            "tenant backend ready"
        );
    }
    admission_metrics.mark_ready();
    let signal_task = tokio::spawn(signal_listener);
    tracing::info!(actual_addr = %server.local_addr()?, tenant_count = tenants.len(), "TiangZ DBProxy started");
    // 只有启用崩溃诊断且设置了自测环境变量时才会触发，用于验证报告与转储。
    // Fires only with crash diagnostics on and the self-test variable set; used to verify reports and dumps.
    crash_diagnostics::run_self_test_if_requested();
    let mut worker_exit_error: Option<std::io::Error> = None;
    let serve_result = {
        let mut serve_future = std::pin::pin!(server.serve(shutdown_rx.clone()));
        loop {
            tokio::select! {
                result = &mut serve_future => break result,
                Some(joined) = workers.join_next(), if !workers.is_empty() => {
                    if !*shutdown_rx.borrow() {
                        match joined {
                            Ok(()) => tracing::error!("DBProxy background worker exited unexpectedly; initiating graceful shutdown"),
                            Err(error) => tracing::error!(%error, "DBProxy background worker panicked; initiating graceful shutdown"),
                        }
                        if worker_exit_error.is_none() {
                            worker_exit_error = Some(std::io::Error::other(
                                "DBProxy background worker stopped unexpectedly",
                            ));
                        }
                        admission_metrics.mark_stopping();
                        for metrics in &tenant_metrics {
                            metrics.mark_stopping();
                        }
                        let _ = shutdown_tx.send(true);
                    } else if let Err(error) = joined {
                        tracing::error!(%error, "DBProxy worker stopped unexpectedly during shutdown");
                    }
                }
            }
        }
    };
    signal_task.abort();
    admission_metrics.mark_stopping();
    for metrics in &tenant_metrics {
        metrics.mark_stopping();
    }
    let _ = shutdown_tx.send(true);
    if tokio::time::timeout(grace, async {
        while let Some(joined) = workers.join_next().await {
            if let Err(error) = joined {
                tracing::error!(%error, "DBProxy worker stopped unexpectedly");
            }
        }
        while let Some(joined) = acceptance_workers.join_next().await {
            if let Err(error) = joined {
                tracing::error!(%error, "DBProxy acceptance worker stopped unexpectedly");
            }
        }
    })
    .await
    .is_err()
    {
        workers.abort_all();
        acceptance_workers.abort_all();
        while workers.join_next().await.is_some() {}
        while acceptance_workers.join_next().await.is_some() {}
        tracing::warn!("DBProxy worker shutdown grace expired; durable leases remain recoverable");
    }
    for monitor in monitors {
        monitor.stop().await;
    }
    serve_result?;
    if let Some(error) = worker_exit_error {
        for metrics in &tenant_metrics {
            metrics.mark_stopped();
        }
        admission_metrics.mark_stopped();
        return Err(error.into());
    }
    for metrics in &tenant_metrics {
        metrics.mark_stopped();
    }
    admission_metrics.mark_stopped();
    // 运维据此确认进程已完成收尾；停机信号用例也断言这一行。
    // Operators rely on this line to confirm a clean stop; the shutdown-signal tests assert it too.
    tracing::info!("TiangZ DBProxy stopped");
    Ok(())
}

/// 两种 Unix 停止信号共用关闭通道；Windows 保留 Ctrl+C 行为。
/// Route both Unix stop signals through the same shutdown channel; retain Ctrl+C on Windows.
fn shutdown_listener(
    shutdown_tx: watch::Sender<bool>,
    metrics: Vec<Arc<DbProxyMetrics>>,
) -> std::io::Result<impl std::future::Future<Output = ()> + Send> {
    #[cfg(unix)]
    let (mut interrupt, mut terminate) = (
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?,
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?,
    );
    Ok(async move {
        #[cfg(unix)]
        let signal = tokio::select! {
            _ = interrupt.recv() => "SIGINT",
            _ = terminate.recv() => "SIGTERM",
        };
        #[cfg(not(unix))]
        let signal = {
            if let Err(error) = tokio::signal::ctrl_c().await {
                tracing::error!(%error, "failed to install Ctrl+C handler; stopping server");
            }
            "Ctrl+C"
        };
        for tenant in metrics {
            tenant.mark_stopping();
        }
        tracing::info!(signal, "DBProxy shutdown requested");
        let _ = shutdown_tx.send(true);
    })
}

fn worker_instance_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    format!("{}-{nanos}", std::process::id())
}
