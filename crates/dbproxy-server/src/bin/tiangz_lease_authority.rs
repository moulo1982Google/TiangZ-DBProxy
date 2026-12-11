//! 独立跨机器租约控制面服务入口（`tiangz-lease-authority`）。
//! Standalone cross-machine LeaseAuthority control-plane service entrypoint (`tiangz-lease-authority`).
//!
//! 仅暴露租约控制面 RPC（`AcquireLease` / `ActivateLease` / `RenewLease` / `ReleaseLease` / `GetLease` / `RotateLeaseAuthorityEra`），
//! 与 DBProxy 数据面分离部署；所有认证令牌与数据库连接串仅通过环境变量读取，不接受明文命令行参数。
//! Serves lease control-plane RPCs only (decoupled from DBProxy data plane). Credentials and DSNs are read solely from environment variables.

use std::{env, error::Error, net::SocketAddr, sync::Arc, time::Duration};

use tiangz_dbproxy_server::{
    DbProxyBackend, DbProxyMetrics, LeaseAuthorityService, LeaseRequestPurgePolicy,
    MemoryLeaseAuthorityBackend, MemoryLeaseStore, ObservabilityServer,
    PostgresLeaseAuthorityBackend, ServerConfig, run_lease_request_purge_worker,
};
use tiangz_dbproxy_storage::{
    DEFAULT_LEASE_REQUEST_PURGE_BATCH_SIZE, DEFAULT_LEASE_REQUEST_PURGE_INTERVAL_SECS,
    DEFAULT_LEASE_REQUEST_RETENTION_SECS, MAX_LEASE_REQUEST_PURGE_BATCH_SIZE,
    MAX_LEASE_REQUEST_PURGE_INTERVAL_SECS, MAX_LEASE_REQUEST_RETENTION_SECS,
};
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

#[derive(Debug)]
struct CliConfig {
    listen_addr: SocketAddr,
    observability_addr: Option<SocketAddr>,
    auth_token_env: String,
    postgres_url_env: Option<String>,
    use_memory: bool,
    shards: usize,
    lease_request_purge_enabled: bool,
    lease_request_retention_secs: u64,
    lease_request_purge_batch_size: u64,
    lease_request_purge_interval_secs: u64,
    check_only: bool,
}

fn usage() -> &'static str {
    "Usage: tiangz-lease-authority [OPTIONS]\n\
     Options:\n\
       --listen <ADDR>                       TCP listen address (default: 127.0.0.1:41051)\n\
       --observability <ADDR>                Optional HTTP /live /ready /metrics listen address\n\
       --auth-token-env <VAR>                Environment variable holding auth token (default: TIANGZ_LEASE_AUTHORITY_AUTH_TOKEN)\n\
       --postgres-url-env <VAR>              Environment variable holding PostgreSQL URL (mutually exclusive with --memory)\n\
       --memory                              Use volatile in-memory lease store (local dev/tests only)\n\
       --shards <N>                          PostgreSQL connection shard count (default: 2)\n\
       --lease-request-retention-secs <N>    Lease request receipt retention in seconds (default: 86400)\n\
       --lease-request-purge-batch-size <N>  Bounded lease request purge batch size (default: 500)\n\
       --lease-request-purge-interval-secs <N> Lease request purge worker interval in seconds (default: 30)\n\
       --disable-lease-request-purge         Disable background lease request receipt purge worker\n\
       --check-config                        Validate CLI arguments without reading secrets or opening connections\n\
       --help                                Show this help message"
}

fn parse_args(args: &[String]) -> Result<Option<CliConfig>, String> {
    let mut listen_addr: SocketAddr = "127.0.0.1:41051"
        .parse()
        .expect("default listen address is valid");
    let mut observability_addr: Option<SocketAddr> = None;
    let mut auth_token_env = "TIANGZ_LEASE_AUTHORITY_AUTH_TOKEN".to_string();
    let mut postgres_url_env: Option<String> = None;
    let mut use_memory = false;
    let mut shards: usize = 2;
    let mut lease_request_purge_enabled = true;
    let mut lease_request_retention_secs = DEFAULT_LEASE_REQUEST_RETENTION_SECS;
    let mut lease_request_purge_batch_size = DEFAULT_LEASE_REQUEST_PURGE_BATCH_SIZE;
    let mut lease_request_purge_interval_secs = DEFAULT_LEASE_REQUEST_PURGE_INTERVAL_SECS;
    let mut check_only = false;

    let mut index = 1;
    while index < args.len() {
        match args[index].as_str() {
            "--help" | "-h" => return Ok(None),
            "--check-config" => {
                check_only = true;
                index += 1;
            }
            "--memory" => {
                use_memory = true;
                index += 1;
            }
            "--listen" => {
                let raw = args
                    .get(index + 1)
                    .ok_or_else(|| "--listen requires an address".to_string())?;
                listen_addr = raw
                    .parse()
                    .map_err(|err| format!("invalid --listen address {raw:?}: {err}"))?;
                index += 2;
            }
            "--observability" => {
                let raw = args
                    .get(index + 1)
                    .ok_or_else(|| "--observability requires an address".to_string())?;
                observability_addr =
                    Some(raw.parse().map_err(|err| {
                        format!("invalid --observability address {raw:?}: {err}")
                    })?);
                index += 2;
            }
            "--auth-token-env" => {
                let raw = args
                    .get(index + 1)
                    .ok_or_else(|| "--auth-token-env requires a variable name".to_string())?;
                if raw.trim().is_empty() {
                    return Err("--auth-token-env cannot be empty".to_string());
                }
                auth_token_env = raw.clone();
                index += 2;
            }
            "--postgres-url-env" => {
                let raw = args
                    .get(index + 1)
                    .ok_or_else(|| "--postgres-url-env requires a variable name".to_string())?;
                if raw.trim().is_empty() {
                    return Err("--postgres-url-env cannot be empty".to_string());
                }
                postgres_url_env = Some(raw.clone());
                index += 2;
            }
            "--shards" => {
                let raw = args
                    .get(index + 1)
                    .ok_or_else(|| "--shards requires a positive integer".to_string())?;
                shards = raw
                    .parse()
                    .map_err(|err| format!("invalid --shards {raw:?}: {err}"))?;
                if shards == 0 || shards > 64 {
                    return Err("--shards must be between 1 and 64".to_string());
                }
                index += 2;
            }
            "--lease-request-retention-secs" => {
                let raw = args.get(index + 1).ok_or_else(|| {
                    "--lease-request-retention-secs requires a positive integer".to_string()
                })?;
                lease_request_retention_secs = raw.parse().map_err(|err| {
                    format!("invalid --lease-request-retention-secs {raw:?}: {err}")
                })?;
                if !(1..=MAX_LEASE_REQUEST_RETENTION_SECS).contains(&lease_request_retention_secs) {
                    return Err(format!(
                        "--lease-request-retention-secs must be between 1 and {MAX_LEASE_REQUEST_RETENTION_SECS}"
                    ));
                }
                index += 2;
            }
            "--lease-request-purge-batch-size" => {
                let raw = args.get(index + 1).ok_or_else(|| {
                    "--lease-request-purge-batch-size requires a positive integer".to_string()
                })?;
                lease_request_purge_batch_size = raw.parse().map_err(|err| {
                    format!("invalid --lease-request-purge-batch-size {raw:?}: {err}")
                })?;
                if !(1..=MAX_LEASE_REQUEST_PURGE_BATCH_SIZE)
                    .contains(&lease_request_purge_batch_size)
                {
                    return Err(format!(
                        "--lease-request-purge-batch-size must be between 1 and {MAX_LEASE_REQUEST_PURGE_BATCH_SIZE}"
                    ));
                }
                index += 2;
            }
            "--lease-request-purge-interval-secs" => {
                let raw = args.get(index + 1).ok_or_else(|| {
                    "--lease-request-purge-interval-secs requires a positive integer".to_string()
                })?;
                lease_request_purge_interval_secs = raw.parse().map_err(|err| {
                    format!("invalid --lease-request-purge-interval-secs {raw:?}: {err}")
                })?;
                if !(1..=MAX_LEASE_REQUEST_PURGE_INTERVAL_SECS)
                    .contains(&lease_request_purge_interval_secs)
                {
                    return Err(format!(
                        "--lease-request-purge-interval-secs must be between 1 and {MAX_LEASE_REQUEST_PURGE_INTERVAL_SECS}"
                    ));
                }
                index += 2;
            }
            "--disable-lease-request-purge" => {
                lease_request_purge_enabled = false;
                index += 1;
            }
            other => {
                return Err(format!("unknown argument: {other}\n{}", usage()));
            }
        }
    }

    if use_memory && postgres_url_env.is_some() {
        return Err("--memory and --postgres-url-env are mutually exclusive".to_string());
    }
    if !use_memory && postgres_url_env.is_none() {
        postgres_url_env = Some("TIANGZ_LEASE_AUTHORITY_POSTGRES_URL".to_string());
    }

    Ok(Some(CliConfig {
        listen_addr,
        observability_addr,
        auth_token_env,
        postgres_url_env,
        use_memory,
        shards,
        lease_request_purge_enabled,
        lease_request_retention_secs,
        lease_request_purge_batch_size,
        lease_request_purge_interval_secs,
        check_only,
    }))
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = env::args().collect();
    let Some(cli) = parse_args(&args)? else {
        println!("{}", usage());
        return Ok(());
    };
    if cli.check_only {
        println!(
            "LeaseAuthority CLI configuration verified (listen={}, storage={}, auth_token_env={}); no secrets read, no connections opened.",
            cli.listen_addr,
            if cli.use_memory {
                "memory".to_string()
            } else {
                format!(
                    "postgresql(env={}, shards={})",
                    cli.postgres_url_env.as_deref().unwrap_or(""),
                    cli.shards
                )
            },
            cli.auth_token_env
        );
        return Ok(());
    }

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(false)
        .init();

    let auth_token = env::var(&cli.auth_token_env).map_err(|_| {
        format!(
            "required auth token environment variable {} is not set",
            cli.auth_token_env
        )
    })?;
    let postgres_url = match &cli.postgres_url_env {
        Some(var_name) => Some(env::var(var_name).map_err(|_| {
            format!("required PostgreSQL URL environment variable {var_name} is not set")
        })?),
        None => None,
    };

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let metrics = Arc::new(DbProxyMetrics::default());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let purge_policy = LeaseRequestPurgePolicy {
            retention: Duration::from_secs(cli.lease_request_retention_secs),
            batch_size: cli.lease_request_purge_batch_size,
            interval: Duration::from_secs(cli.lease_request_purge_interval_secs),
        };
        let (backend, backend_kind, purge_worker): (
            Arc<dyn DbProxyBackend>,
            &'static str,
            Option<tokio::task::JoinHandle<()>>,
        ) = if let Some(url) = postgres_url {
            let pg_backend =
                Arc::new(PostgresLeaseAuthorityBackend::connect(&url, cli.shards).await?);
            let worker = cli.lease_request_purge_enabled.then(|| {
                let purger = Arc::clone(&pg_backend);
                let worker_metrics = Arc::clone(&metrics);
                let worker_shutdown = shutdown_rx.clone();
                tokio::spawn(run_lease_request_purge_worker(
                    purger,
                    "lease-authority".to_string(),
                    purge_policy,
                    worker_metrics,
                    worker_shutdown,
                ))
            });
            (pg_backend, "postgres-lease-authority", worker)
        } else {
            let mem_backend = Arc::new(MemoryLeaseAuthorityBackend::new(Arc::new(
                MemoryLeaseStore::new(),
            )));
            let worker = cli.lease_request_purge_enabled.then(|| {
                let purger = Arc::clone(&mem_backend);
                let worker_metrics = Arc::clone(&metrics);
                let worker_shutdown = shutdown_rx.clone();
                tokio::spawn(run_lease_request_purge_worker(
                    purger,
                    "lease-authority".to_string(),
                    purge_policy,
                    worker_metrics,
                    worker_shutdown,
                ))
            });
            (mem_backend, "memory-lease-authority", worker)
        };

        let mut server_config = ServerConfig::new(cli.listen_addr, auth_token);
        server_config.metrics = Arc::clone(&metrics);
        let service = LeaseAuthorityService::bind(server_config, backend).await?;
        let local_addr = service.local_addr()?;

        let observability = match cli.observability_addr {
            Some(addr) => Some(
                ObservabilityServer::start(
                    addr,
                    Arc::clone(&metrics),
                    backend_kind,
                    shutdown_rx.clone(),
                )
                .await?,
            ),
            None => None,
        };
        metrics.mark_ready();
        tracing::info!(
            listen_addr = %local_addr,
            storage = backend_kind,
            "tiangz-lease-authority listening"
        );

        let shutdown_signal = async {
            #[cfg(unix)]
            let signal = {
                match (
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()),
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()),
                ) {
                    (Ok(mut interrupt), Ok(mut terminate)) => tokio::select! {
                        _ = interrupt.recv() => "SIGINT",
                        _ = terminate.recv() => "SIGTERM",
                    },
                    _ => {
                        let _ = tokio::signal::ctrl_c().await;
                        "Ctrl+C"
                    }
                }
            };
            #[cfg(not(unix))]
            let signal = {
                let _ = tokio::signal::ctrl_c().await;
                "Ctrl+C"
            };
            tracing::info!(
                signal,
                "shutdown signal received; draining LeaseAuthority connections"
            );
            metrics.mark_stopping();
            let _ = shutdown_tx.send(true);
        };

        let (serve_result, _) = tokio::join!(service.serve(shutdown_rx), shutdown_signal);
        metrics.mark_stopped();
        if let Some(worker) = purge_worker
            && let Err(error) = worker.await
        {
            tracing::error!(%error, "lease request purge worker stopped unexpectedly");
        }
        if let Some(obs) = observability {
            obs.stop().await;
        }
        serve_result?;
        tracing::info!("tiangz-lease-authority stopped");
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(raw: &[&str]) -> Vec<String> {
        raw.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn parse_args_validates_modes_defaults_and_bounds() {
        let default_cfg = parse_args(&args(&["tiangz-lease-authority"]))
            .unwrap()
            .unwrap();
        assert!(!default_cfg.use_memory);
        assert_eq!(
            default_cfg.postgres_url_env.as_deref(),
            Some("TIANGZ_LEASE_AUTHORITY_POSTGRES_URL")
        );
        assert_eq!(default_cfg.shards, 2);

        let mem_cfg = parse_args(&args(&[
            "tiangz-lease-authority",
            "--memory",
            "--listen",
            "127.0.0.1:41099",
            "--check-config",
        ]))
        .unwrap()
        .unwrap();
        assert!(mem_cfg.use_memory);
        assert!(mem_cfg.postgres_url_env.is_none());
        assert!(mem_cfg.check_only);

        assert!(
            parse_args(&args(&[
                "tiangz-lease-authority",
                "--memory",
                "--postgres-url-env",
                "PG_URL",
            ]))
            .is_err()
        );
        assert!(parse_args(&args(&["tiangz-lease-authority", "--shards", "0"])).is_err());
        assert!(parse_args(&args(&["tiangz-lease-authority", "--shards", "65"])).is_err());
        assert!(
            parse_args(&args(&["tiangz-lease-authority", "--help"]))
                .unwrap()
                .is_none()
        );
        assert!(default_cfg.lease_request_purge_enabled);
        assert_eq!(
            default_cfg.lease_request_retention_secs,
            DEFAULT_LEASE_REQUEST_RETENTION_SECS
        );
        assert_eq!(
            default_cfg.lease_request_purge_batch_size,
            DEFAULT_LEASE_REQUEST_PURGE_BATCH_SIZE
        );
        assert_eq!(
            default_cfg.lease_request_purge_interval_secs,
            DEFAULT_LEASE_REQUEST_PURGE_INTERVAL_SECS
        );

        let custom_purge = parse_args(&args(&[
            "tiangz-lease-authority",
            "--lease-request-retention-secs",
            "3600",
            "--lease-request-purge-batch-size",
            "100",
            "--lease-request-purge-interval-secs",
            "15",
            "--disable-lease-request-purge",
        ]))
        .unwrap()
        .unwrap();
        assert!(!custom_purge.lease_request_purge_enabled);
        assert_eq!(custom_purge.lease_request_retention_secs, 3600);
        assert_eq!(custom_purge.lease_request_purge_batch_size, 100);
        assert_eq!(custom_purge.lease_request_purge_interval_secs, 15);

        assert!(
            parse_args(&args(&[
                "tiangz-lease-authority",
                "--lease-request-retention-secs",
                "0"
            ]))
            .is_err()
        );
        assert!(
            parse_args(&args(&[
                "tiangz-lease-authority",
                "--lease-request-purge-batch-size",
                "0"
            ]))
            .is_err()
        );
        assert!(
            parse_args(&args(&[
                "tiangz-lease-authority",
                "--lease-request-purge-interval-secs",
                "0"
            ]))
            .is_err()
        );
    }
}
