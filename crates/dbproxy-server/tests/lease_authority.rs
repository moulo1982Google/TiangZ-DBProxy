//! Wave 5A-1 跨机器租约控制面（LeaseAuthority）与 DBProxy 同事务写入凭证校验端到端验收测试。
//! Covers design §5.1: dual-owner races, STW pause fencing across all 6 write paths, pending retry/expiry,
//! multi-resource reverse-order concurrency, authority read-only/unavailability fail-closed, backup-restore
//! era rotation, standalone LeaseAuthorityService isolation, low-cardinality metrics, and backward compatibility.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use tiangz_dbproxy_client::{ClientConfig, ClientError, DbProxyClient, DbProxyClientPool};
use tiangz_dbproxy_core::{
    AcquireLeaseRequest, ActivateLeaseRequest, AppendRecord, CommitEffects, GetLeaseRequest,
    LEASE_FENCING_CAPABILITY, LeaseFenceToken, LeaseState, MultiRecordTransactionalWrite,
    MultiRecordTransactionalWriteOutcome, OpenProducerStreamRequest, OutboxEvent,
    PRODUCER_WATERMARK_CAPABILITY, ProducerMultiTransactionOutcome,
    ProducerMultiTransactionalWrite, RecordKey, ReleaseLeaseRequest, RenewLeaseRequest, Revision,
    RotateLeaseAuthorityEraRequest, SnapshotWrite, SnapshotWriteOutcome, TransactionalRecordWrite,
    TransactionalWrite, TransactionalWriteOutcome,
};
use tiangz_dbproxy_protocol::{
    DEFAULT_MAX_FRAME_BYTES, PRE_LEASE_FENCING_PROTOCOL_FINGERPRINT_V2,
    PRE_PRODUCER_WATERMARK_PROTOCOL_FINGERPRINT_V2, PROTOCOL_VERSION, read_message,
    to_wire_lease_fences, wire, write_message,
};
use tiangz_dbproxy_server::{
    DbProxyMetrics, DbProxyServer, LeaseAuthorityService, LeaseRequestPurgePolicy, MemoryBackend,
    MemoryLeaseAuthorityBackend, MemoryLeaseStore, ServerConfig, run_lease_request_purge_worker,
};
use tokio::{net::TcpStream, sync::watch, task::JoinHandle};

const TOKEN: &str = "lease-authority-acceptance-token-0123456789";

struct TestServer {
    endpoint: String,
    backend: Arc<MemoryBackend>,
    metrics: Arc<DbProxyMetrics>,
    shutdown: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl TestServer {
    async fn start_with_backend(backend: Arc<MemoryBackend>) -> Self {
        let metrics = Arc::new(DbProxyMetrics::default());
        let mut config = ServerConfig::new(SocketAddr::from(([127, 0, 0, 1], 0)), TOKEN);
        config.metrics = Arc::clone(&metrics);
        let server = DbProxyServer::bind(config, backend.clone()).await.unwrap();
        let endpoint = server.local_addr().unwrap().to_string();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            server.serve(shutdown_rx).await.unwrap();
        });
        Self {
            endpoint,
            backend,
            metrics,
            shutdown,
            task,
        }
    }

    async fn start() -> Self {
        Self::start_with_backend(Arc::new(
            MemoryBackend::with_producer_watermark_enabled(4, true)
                .unwrap()
                .with_lease_fencing_enabled(true),
        ))
        .await
    }

    async fn stop(self) {
        let _ = self.shutdown.send(true);
        self.task.await.unwrap();
    }
}

async fn connect_lease_client(endpoint: &str, name: &str) -> DbProxyClient {
    DbProxyClient::connect(
        ClientConfig::new(endpoint, TOKEN, name).with_required_capability(LEASE_FENCING_CAPABILITY),
    )
    .await
    .unwrap()
}

fn assert_remote_code<T>(result: Result<T, ClientError>, expected: wire::ErrorCode) {
    match result {
        Err(ClientError::Remote(error)) => assert_eq!(
            error.code, expected,
            "expected {:?}, got {:?}: {}",
            expected, error.code, error.message
        ),
        Ok(_) => panic!("expected remote error {:?}, got Ok(_)", expected),
        Err(other) => panic!("expected remote error {:?}, got Err({:?})", expected, other),
    }
}

fn snapshot_write(
    request_id: &str,
    ns: &str,
    key: &str,
    expected_revision: Option<u64>,
    payload: &[u8],
) -> SnapshotWrite {
    SnapshotWrite {
        request_id: request_id.to_string(),
        record: RecordKey::new(ns, key).unwrap(),
        schema: "map_state.v1".to_string(),
        schema_version: 1,
        payload: payload.to_vec(),
        expected_revision: expected_revision.map(Revision),
        updated_at_unix_ms: 1_700_000_000_000,
    }
}

fn tx_record_write(
    ns: &str,
    key: &str,
    expected_revision: u64,
    payload: &[u8],
) -> TransactionalRecordWrite {
    TransactionalRecordWrite {
        record: RecordKey::new(ns, key).unwrap(),
        schema: "map_state.v1".to_string(),
        schema_version: 1,
        expected_revision: Revision(expected_revision),
        payload: payload.to_vec(),
        updated_at_unix_ms: 1_700_000_000_000,
    }
}

#[tokio::test]
async fn dual_owner_map_instance_race_stw_pause_takeover_and_zero_old_epoch_writes() {
    let server = TestServer::start().await;
    let owner_a = connect_lease_client(&server.endpoint, "game-a").await;
    let owner_b = connect_lease_client(&server.endpoint, "game-b").await;
    assert!(owner_a.supports_lease_fencing());
    assert!(owner_b.supports_lease_fencing());

    // 1. Owner A acquires dynamic MapInstance resource -> pending (epoch 1)
    let acq_a = owner_a
        .acquire_lease(AcquireLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "dungeon-42".into(),
            owner_instance: "game-a#boot-1".into(),
            ttl_ms: 10_000,
            pending_ttl_ms: 3_000,
            request_id: "acq-a-1".into(),
        })
        .await
        .unwrap();
    assert!(!acq_a.idempotent_replay);
    assert_eq!(acq_a.lease.authority_era, 1);
    assert_eq!(acq_a.lease.epoch, 1);
    assert_eq!(acq_a.lease.state, LeaseState::Pending);
    let token_a = acq_a.lease.fence_token();

    // Protected write while still pending MUST be rejected with LEASE_FENCED
    assert_remote_code(
        owner_a
            .save_with_lease_fences(
                snapshot_write("snap-pending-1", "map", "dungeon-42", Some(0), b"pending"),
                std::slice::from_ref(&token_a),
            )
            .await,
        wire::ErrorCode::LeaseFenced,
    );

    // Concurrent acquire by Owner B while A is pending & unexpired MUST fail with LEASE_CONFLICT
    assert_remote_code(
        owner_b
            .acquire_lease(AcquireLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: "dungeon-42".into(),
                owner_instance: "game-b#boot-2".into(),
                ttl_ms: 10_000,
                pending_ttl_ms: 3_000,
                request_id: "acq-b-race".into(),
            })
            .await,
        wire::ErrorCode::LeaseConflict,
    );

    // 2. Owner A activates -> active (epoch 1) and renews
    let act_a = owner_a
        .activate_lease(ActivateLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "dungeon-42".into(),
            authority_era: 1,
            epoch: 1,
            owner_instance: "game-a#boot-1".into(),
            request_id: "act-a-1".into(),
        })
        .await
        .unwrap();
    assert_eq!(act_a.lease.state, LeaseState::Active);
    assert_eq!(act_a.lease.epoch, 1);

    let ren_a = owner_a
        .renew_lease(RenewLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "dungeon-42".into(),
            authority_era: 1,
            epoch: 1,
            owner_instance: "game-a#boot-1".into(),
            ttl_ms: 12_000,
            request_id: "ren-a-1".into(),
        })
        .await
        .unwrap();
    assert_eq!(ren_a.lease.state, LeaseState::Active);
    assert!(ren_a.lease.revision > act_a.lease.revision);

    // 3. Owner A performs valid fenced writes across all 6 protected write paths
    let save_res = owner_a
        .save_with_lease_fences(
            snapshot_write("a-snap-1", "map", "s1", Some(0), b"epoch1-snap"),
            std::slice::from_ref(&token_a),
        )
        .await
        .unwrap();
    assert_eq!(
        save_res,
        SnapshotWriteOutcome::Applied {
            revision: Revision(1)
        }
    );

    let save_multi_res = owner_a
        .save_multi_with_lease_fences(
            &[
                snapshot_write("a-msnap-1", "map", "m1", Some(0), b"epoch1-m1"),
                snapshot_write("a-msnap-2", "map", "m2", Some(0), b"epoch1-m2"),
            ],
            std::slice::from_ref(&token_a),
        )
        .await
        .unwrap();
    assert!(save_multi_res.iter().all(|item| item.is_ok()));

    let tx_req_a = TransactionalWrite {
        operation_id: "a-tx-1".into(),
        record: RecordKey::new("map", "t1").unwrap(),
        schema: "map_state.v1".into(),
        schema_version: 1,
        expected_revision: Revision(0),
        payload: b"epoch1-tx".to_vec(),
        result: b"ok-a-tx".to_vec(),
        updated_at_unix_ms: 1_700_000_000_000,
    };
    let tx_applied = owner_a
        .apply_transaction_with_lease_fences(tx_req_a.clone(), std::slice::from_ref(&token_a))
        .await
        .unwrap();
    assert!(matches!(
        tx_applied,
        TransactionalWriteOutcome::Applied {
            new_revision: Revision(1),
            ..
        }
    ));
    // Active idempotent retry still returns Duplicate (at-most-once)
    let tx_dup = owner_a
        .apply_transaction_with_lease_fences(tx_req_a.clone(), std::slice::from_ref(&token_a))
        .await
        .unwrap();
    assert!(matches!(
        tx_dup,
        TransactionalWriteOutcome::Duplicate {
            new_revision: Revision(1),
            ..
        }
    ));

    let multi_tx_res = owner_a
        .apply_multi_transaction_with_lease_fences(
            MultiRecordTransactionalWrite {
                operation_id: "a-mtx-1".into(),
                writes: vec![
                    tx_record_write("map", "mt1", 0, b"epoch1-mt1"),
                    tx_record_write("map", "mt2", 0, b"epoch1-mt2"),
                ],
                result: b"ok-a-mtx".to_vec(),
            },
            std::slice::from_ref(&token_a),
        )
        .await
        .unwrap();
    assert!(matches!(
        multi_tx_res,
        MultiRecordTransactionalWriteOutcome::Applied { .. }
    ));

    let commit_res = owner_a
        .commit_records_with_lease_fences(
            MultiRecordTransactionalWrite {
                operation_id: "a-commit-1".into(),
                writes: vec![tx_record_write("map", "c1", 0, b"epoch1-c1")],
                result: b"ok-a-commit".to_vec(),
            },
            CommitEffects {
                appends: vec![AppendRecord {
                    record: RecordKey::new("audit", "ev-a-1").unwrap(),
                    schema: "audit.v1".into(),
                    schema_version: 1,
                    payload: b"a-ev".to_vec(),
                    occurred_at_unix_ms: 1_700_000_000_000,
                }],
                outbox_events: vec![OutboxEvent {
                    event_id: "outbox-a-1".into(),
                    topic: "map.events".into(),
                    partition_key: "dungeon-42".into(),
                    payload: b"a-outbox".to_vec(),
                    occurred_at_unix_ms: 1_700_000_000_000,
                }],
            },
            std::slice::from_ref(&token_a),
        )
        .await
        .unwrap();
    assert!(matches!(
        commit_res,
        MultiRecordTransactionalWriteOutcome::Applied { .. }
    ));

    owner_a
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "map-prod-42".into(),
            owner_epoch: 1,
            max_unacked_window: Some(32),
            enforcement_mode: None,
            stream_era: None,
        })
        .await
        .unwrap();
    let prod_res = owner_a
        .write_producer_multi_transaction_with_lease_fences(
            ProducerMultiTransactionalWrite::new(
                "map-prod-42",
                1,
                1,
                1,
                vec![tx_record_write("map", "p1", 0, b"epoch1-p1")],
                b"ok-a-prod".to_vec(),
            )
            .unwrap(),
            std::slice::from_ref(&token_a),
        )
        .await
        .unwrap();
    assert!(matches!(
        prod_res,
        ProducerMultiTransactionOutcome::Applied { .. }
    ));

    // 4. Simulate Owner A STW pause: authority clock advances past Owner A's TTL (12s)
    server.backend.advance_lease_clock(Duration::from_secs(15));

    // Owner B takes over -> epoch 2, activates after short install delay
    let acq_b = owner_b
        .acquire_lease(AcquireLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "dungeon-42".into(),
            owner_instance: "game-b#boot-2".into(),
            ttl_ms: 15_000,
            pending_ttl_ms: 5_000,
            request_id: "acq-b-takeover".into(),
        })
        .await
        .unwrap();
    assert_eq!(acq_b.lease.epoch, 2);
    assert_eq!(acq_b.lease.state, LeaseState::Pending);
    server
        .backend
        .advance_lease_clock(Duration::from_millis(120));
    let act_b = owner_b
        .activate_lease(ActivateLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "dungeon-42".into(),
            authority_era: 1,
            epoch: 2,
            owner_instance: "game-b#boot-2".into(),
            request_id: "act-b-takeover".into(),
        })
        .await
        .unwrap();
    assert_eq!(act_b.lease.state, LeaseState::Active);
    assert_eq!(act_b.lease.epoch, 2);
    let token_b = act_b.lease.fence_token();

    // 5. Owner A wakes from STW and blasts stale epoch=1 writes across ALL 6 write paths + renew + release
    // -> STRICTLY 0 old-epoch successes!
    let mut old_epoch_successes = 0usize;
    if owner_a
        .save_with_lease_fences(
            snapshot_write("a-stale-snap", "map", "s1", Some(1), b"STALE-EPOCH1"),
            std::slice::from_ref(&token_a),
        )
        .await
        .is_ok()
    {
        old_epoch_successes += 1;
    }
    assert_remote_code(
        owner_a
            .save_with_lease_fences(
                snapshot_write("a-stale-snap-2", "map", "s1", Some(1), b"STALE-EPOCH1"),
                std::slice::from_ref(&token_a),
            )
            .await,
        wire::ErrorCode::LeaseFenced,
    );
    assert_remote_code(
        owner_a
            .save_multi_with_lease_fences(
                &[snapshot_write(
                    "a-stale-msnap",
                    "map",
                    "m1",
                    Some(1),
                    b"STALE",
                )],
                std::slice::from_ref(&token_a),
            )
            .await,
        wire::ErrorCode::LeaseFenced,
    );
    assert_remote_code(
        owner_a
            .apply_transaction_with_lease_fences(
                TransactionalWrite {
                    operation_id: "a-stale-tx".into(),
                    record: RecordKey::new("map", "t1").unwrap(),
                    schema: "map_state.v1".into(),
                    schema_version: 1,
                    expected_revision: Revision(1),
                    payload: b"STALE".to_vec(),
                    result: b"stale".to_vec(),
                    updated_at_unix_ms: 1_700_000_000_001,
                },
                std::slice::from_ref(&token_a),
            )
            .await,
        wire::ErrorCode::LeaseFenced,
    );
    // Even retrying an already-committed operation_id with an old epoch MUST be fenced
    assert_remote_code(
        owner_a
            .apply_transaction_with_lease_fences(tx_req_a, std::slice::from_ref(&token_a))
            .await,
        wire::ErrorCode::LeaseFenced,
    );
    assert_remote_code(
        owner_a
            .apply_multi_transaction_with_lease_fences(
                MultiRecordTransactionalWrite {
                    operation_id: "a-stale-mtx".into(),
                    writes: vec![tx_record_write("map", "mt1", 1, b"STALE")],
                    result: b"stale".to_vec(),
                },
                std::slice::from_ref(&token_a),
            )
            .await,
        wire::ErrorCode::LeaseFenced,
    );
    assert_remote_code(
        owner_a
            .commit_records_with_lease_fences(
                MultiRecordTransactionalWrite {
                    operation_id: "a-stale-commit".into(),
                    writes: vec![tx_record_write("map", "c1", 1, b"STALE")],
                    result: b"stale".to_vec(),
                },
                CommitEffects::default(),
                std::slice::from_ref(&token_a),
            )
            .await,
        wire::ErrorCode::LeaseFenced,
    );
    assert_remote_code(
        owner_a
            .write_producer_multi_transaction_with_lease_fences(
                ProducerMultiTransactionalWrite::new(
                    "map-prod-42",
                    1,
                    1,
                    2,
                    vec![tx_record_write("map", "p1", 1, b"STALE")],
                    b"stale".to_vec(),
                )
                .unwrap(),
                std::slice::from_ref(&token_a),
            )
            .await,
        wire::ErrorCode::LeaseFenced,
    );
    assert_remote_code(
        owner_a
            .renew_lease(RenewLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: "dungeon-42".into(),
                authority_era: 1,
                epoch: 1,
                owner_instance: "game-a#boot-1".into(),
                ttl_ms: 10_000,
                request_id: "a-stale-renew".into(),
            })
            .await,
        wire::ErrorCode::LeaseFenced,
    );
    assert_remote_code(
        owner_a
            .release_lease(ReleaseLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: "dungeon-42".into(),
                authority_era: 1,
                epoch: 1,
                owner_instance: "game-a#boot-1".into(),
                request_id: "a-stale-release".into(),
            })
            .await,
        wire::ErrorCode::LeaseFenced,
    );
    assert_eq!(old_epoch_successes, 0);

    // 6. Owner B writes with epoch 2 cleanly and DB contains ONLY epoch-2 state
    let b_write = owner_b
        .save_with_lease_fences(
            snapshot_write("b-snap-2", "map", "s1", Some(1), b"epoch2-authoritative"),
            std::slice::from_ref(&token_b),
        )
        .await
        .unwrap();
    assert_eq!(
        b_write,
        SnapshotWriteOutcome::Applied {
            revision: Revision(2)
        }
    );
    let stored = owner_b
        .load(&RecordKey::new("map", "s1").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.revision, Revision(2));
    assert_eq!(stored.payload, b"epoch2-authoritative");

    server.stop().await;
}

#[tokio::test]
async fn pending_retry_expiry_digest_conflict_and_release_preserves_monotonic_epoch() {
    let server = TestServer::start().await;
    let client = connect_lease_client(&server.endpoint, "lifecycle-client").await;

    let acq_req = AcquireLeaseRequest {
        resource_type: "map_instance".into(),
        resource_id: "arena-7".into(),
        owner_instance: "node-1#1".into(),
        ttl_ms: 10_000,
        pending_ttl_ms: 2_000,
        request_id: "req-acq-1".into(),
    };
    let first = client.acquire_lease(acq_req.clone()).await.unwrap();
    assert!(!first.idempotent_replay);
    assert_eq!(first.lease.epoch, 1);
    assert_eq!(first.lease.state, LeaseState::Pending);

    // Same request_id retry while still pending & unexpired -> idempotent replay, NO second grant
    let replay = client.acquire_lease(acq_req.clone()).await.unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.lease.epoch, 1);
    assert_eq!(replay.lease.state, LeaseState::Pending);

    // Same request_id with altered parameters -> LEASE_CONFLICT
    let conflicting = AcquireLeaseRequest {
        ttl_ms: 20_000,
        ..acq_req.clone()
    };
    assert_remote_code(
        client.acquire_lease(conflicting).await,
        wire::ErrorCode::LeaseConflict,
    );

    // Expire pending lease before activation -> activate fails AND stale acquire retry fails (never grants twice!)
    server.backend.advance_lease_clock(Duration::from_secs(3));
    assert_remote_code(
        client
            .activate_lease(ActivateLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: "arena-7".into(),
                authority_era: 1,
                epoch: 1,
                owner_instance: "node-1#1".into(),
                request_id: "req-act-late".into(),
            })
            .await,
        wire::ErrorCode::LeaseFenced,
    );
    assert_remote_code(
        client.acquire_lease(acq_req).await,
        wire::ErrorCode::LeaseFenced,
    );

    // New owner acquires after pending expiry -> epoch advances to 2
    let acq2 = client
        .acquire_lease(AcquireLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "arena-7".into(),
            owner_instance: "node-2#1".into(),
            ttl_ms: 10_000,
            pending_ttl_ms: 2_000,
            request_id: "req-acq-2".into(),
        })
        .await
        .unwrap();
    assert_eq!(acq2.lease.epoch, 2);
    let act2 = client
        .activate_lease(ActivateLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "arena-7".into(),
            authority_era: 1,
            epoch: 2,
            owner_instance: "node-2#1".into(),
            request_id: "req-act-2".into(),
        })
        .await
        .unwrap();
    assert_eq!(act2.lease.state, LeaseState::Active);

    // Activate replay while active returns idempotent_replay = true
    let act2_replay = client
        .activate_lease(ActivateLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "arena-7".into(),
            authority_era: 1,
            epoch: 2,
            owner_instance: "node-2#1".into(),
            request_id: "req-act-2".into(),
        })
        .await
        .unwrap();
    assert!(act2_replay.idempotent_replay);
    assert_eq!(act2_replay.lease.epoch, 2);

    // Release preserves epoch=2, blocks fenced writes, and allows idempotent release retry
    let rel2_req = ReleaseLeaseRequest {
        resource_type: "map_instance".into(),
        resource_id: "arena-7".into(),
        authority_era: 1,
        epoch: 2,
        owner_instance: "node-2#1".into(),
        request_id: "req-rel-2".into(),
    };
    let rel2 = client.release_lease(rel2_req.clone()).await.unwrap();
    assert!(!rel2.idempotent_replay);
    assert_eq!(rel2.lease.state, LeaseState::Released);
    assert_eq!(rel2.lease.epoch, 2);

    assert_remote_code(
        client
            .save_with_lease_fences(
                snapshot_write("after-rel", "map", "arena-7", Some(0), b"blocked"),
                &[act2.lease.fence_token()],
            )
            .await,
        wire::ErrorCode::LeaseFenced,
    );

    // Next acquire MUST get epoch 3 (never 0 or 1), while retry of rel2 stays idempotent
    let acq3 = client
        .acquire_lease(AcquireLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "arena-7".into(),
            owner_instance: "node-3#1".into(),
            ttl_ms: 10_000,
            pending_ttl_ms: 2_000,
            request_id: "req-acq-3".into(),
        })
        .await
        .unwrap();
    assert_eq!(acq3.lease.epoch, 3);

    let rel2_replay = client.release_lease(rel2_req).await.unwrap();
    assert!(rel2_replay.idempotent_replay);
    assert_eq!(rel2_replay.lease.state, LeaseState::Released);
    assert_eq!(rel2_replay.lease.epoch, 2);

    server.stop().await;
}

#[tokio::test]
async fn multi_resource_reverse_order_concurrent_writes_no_deadlock_and_atomic_fence_rollback() {
    let server = TestServer::start().await;
    let pool = Arc::new(
        DbProxyClientPool::connect(
            ClientConfig::new(&server.endpoint, TOKEN, "multi-res-pool")
                .with_required_capability(LEASE_FENCING_CAPABILITY),
            4,
        )
        .await
        .unwrap(),
    );
    assert!(pool.supports_lease_fencing());

    let l1 = pool
        .acquire_lease(AcquireLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "zone-a".into(),
            owner_instance: "owner-1".into(),
            ttl_ms: 30_000,
            pending_ttl_ms: 5_000,
            request_id: "r1-acq".into(),
        })
        .await
        .unwrap();
    let l1 = pool
        .activate_lease(ActivateLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "zone-a".into(),
            authority_era: l1.lease.authority_era,
            epoch: l1.lease.epoch,
            owner_instance: "owner-1".into(),
            request_id: "r1-act".into(),
        })
        .await
        .unwrap()
        .lease
        .fence_token();

    let l2 = pool
        .acquire_lease(AcquireLeaseRequest {
            resource_type: "guild_world".into(),
            resource_id: "guild-9".into(),
            owner_instance: "owner-2".into(),
            ttl_ms: 30_000,
            pending_ttl_ms: 5_000,
            request_id: "r2-acq".into(),
        })
        .await
        .unwrap();
    let l2 = pool
        .activate_lease(ActivateLeaseRequest {
            resource_type: "guild_world".into(),
            resource_id: "guild-9".into(),
            authority_era: l2.lease.authority_era,
            epoch: l2.lease.epoch,
            owner_instance: "owner-2".into(),
            request_id: "r2-act".into(),
        })
        .await
        .unwrap()
        .lease
        .fence_token();

    // 16 concurrent tasks submitting reversed fence orders [l1, l2] and [l2, l1]
    let mut handles = Vec::new();
    for i in 0..16u64 {
        let pool = Arc::clone(&pool);
        let fences = if i % 2 == 0 {
            vec![l1.clone(), l2.clone()]
        } else {
            vec![l2.clone(), l1.clone()]
        };
        handles.push(tokio::spawn(async move {
            pool.apply_multi_transaction_with_lease_fences(
                MultiRecordTransactionalWrite {
                    operation_id: format!("concurrent-op-{i}"),
                    writes: vec![
                        tx_record_write("multi", &format!("k-a-{i}"), 0, b"ok-a"),
                        tx_record_write("multi", &format!("k-b-{i}"), 0, b"ok-b"),
                    ],
                    result: b"ok".to_vec(),
                },
                &fences,
            )
            .await
            .unwrap();
        }));
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        for handle in handles {
            handle.await.unwrap();
        }
    })
    .await
    .expect("concurrent reversed-order multi-resource writes must never deadlock");

    // Release ONLY l2, keep l1 active -> multi-record write carrying [l1, l2] MUST fail atomically (neither record written!)
    pool.release_lease(ReleaseLeaseRequest {
        resource_type: "guild_world".into(),
        resource_id: "guild-9".into(),
        authority_era: l2.authority_era,
        epoch: l2.epoch,
        owner_instance: l2.owner_instance.clone(),
        request_id: "r2-rel".into(),
    })
    .await
    .unwrap();

    assert_remote_code(
        pool.apply_multi_transaction_with_lease_fences(
            MultiRecordTransactionalWrite {
                operation_id: "atomic-rollback-op".into(),
                writes: vec![
                    tx_record_write("multi", "atomic-1", 0, b"should-not-commit"),
                    tx_record_write("multi", "atomic-2", 0, b"should-not-commit"),
                ],
                result: b"nope".to_vec(),
            },
            &[l1.clone(), l2.clone()],
        )
        .await,
        wire::ErrorCode::LeaseFenced,
    );
    assert!(
        pool.load(&RecordKey::new("multi", "atomic-1").unwrap())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        pool.load(&RecordKey::new("multi", "atomic-2").unwrap())
            .await
            .unwrap()
            .is_none()
    );

    // Conflicting tokens for the same resource are rejected before reaching storage
    let conflicting = LeaseFenceToken {
        epoch: 99,
        ..l1.clone()
    };
    assert!(matches!(
        pool.save_with_lease_fences(
            snapshot_write("conflict-tok", "multi", "c", Some(0), b"x"),
            &[l1, conflicting],
        )
        .await,
        Err(ClientError::Protocol(_))
    ));

    server.stop().await;
}

#[tokio::test]
async fn authority_unavailable_fails_closed_without_local_fallback() {
    let server = TestServer::start().await;
    let client = connect_lease_client(&server.endpoint, "quorum-client").await;

    let acq = client
        .acquire_lease(AcquireLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "world-1".into(),
            owner_instance: "game-1".into(),
            ttl_ms: 10_000,
            pending_ttl_ms: 3_000,
            request_id: "q-acq-1".into(),
        })
        .await
        .unwrap();
    let act = client
        .activate_lease(ActivateLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "world-1".into(),
            authority_era: 1,
            epoch: 1,
            owner_instance: "game-1".into(),
            request_id: "q-act-1".into(),
        })
        .await
        .unwrap();
    let token = act.lease.fence_token();

    // Mark authority read-only / lost quorum
    server.backend.set_lease_authority_writable(false);

    // GetLease still works read-only and explicitly reports authority_writable == false
    let observed = client
        .get_lease(GetLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "world-1".into(),
        })
        .await
        .unwrap();
    assert!(!observed.authority_writable);
    assert_eq!(observed.authority_era, 1);
    assert_eq!(observed.lease.as_ref().unwrap().epoch, acq.lease.epoch);

    // All lease mutations and fenced writes fail closed with LEASE_AUTHORITY_UNAVAILABLE
    assert_remote_code(
        client
            .acquire_lease(AcquireLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: "world-new".into(),
                owner_instance: "game-1".into(),
                ttl_ms: 10_000,
                pending_ttl_ms: 3_000,
                request_id: "q-acq-new".into(),
            })
            .await,
        wire::ErrorCode::LeaseAuthorityUnavailable,
    );
    assert_remote_code(
        client
            .renew_lease(RenewLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: "world-1".into(),
                authority_era: 1,
                epoch: 1,
                owner_instance: "game-1".into(),
                ttl_ms: 10_000,
                request_id: "q-ren-1".into(),
            })
            .await,
        wire::ErrorCode::LeaseAuthorityUnavailable,
    );
    assert_remote_code(
        client
            .save_with_lease_fences(
                snapshot_write("q-fenced", "map", "w1", Some(0), b"blocked"),
                std::slice::from_ref(&token),
            )
            .await,
        wire::ErrorCode::LeaseAuthorityUnavailable,
    );
    assert_remote_code(
        client
            .rotate_lease_authority_era(RotateLeaseAuthorityEraRequest {
                reason: "blocked-during-readonly".into(),
            })
            .await,
        wire::ErrorCode::LeaseAuthorityUnavailable,
    );

    // Un-fenced legacy write remains unaffected
    let legacy = client
        .save(snapshot_write(
            "q-legacy",
            "legacy",
            "k1",
            Some(0),
            b"ok-legacy",
        ))
        .await
        .unwrap();
    assert_eq!(
        legacy,
        SnapshotWriteOutcome::Applied {
            revision: Revision(1)
        }
    );

    // Restore writability -> fenced writes and renews resume
    server.backend.set_lease_authority_writable(true);
    let resumed = client
        .save_with_lease_fences(
            snapshot_write("q-resumed", "map", "w1", Some(0), b"ok-resumed"),
            std::slice::from_ref(&token),
        )
        .await
        .unwrap();
    assert_eq!(
        resumed,
        SnapshotWriteOutcome::Applied {
            revision: Revision(1)
        }
    );

    server.stop().await;
}

#[tokio::test]
async fn backup_restore_rotate_authority_era_invalidates_all_old_credentials() {
    let server = TestServer::start().await;
    let client = connect_lease_client(&server.endpoint, "era-client").await;

    // Acquire and activate two resources at era=1 (one at epoch 1, one at epoch 2 after release)
    let r1 = client
        .acquire_lease(AcquireLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "era-r1".into(),
            owner_instance: "node-a".into(),
            ttl_ms: 20_000,
            pending_ttl_ms: 3_000,
            request_id: "era-r1-acq".into(),
        })
        .await
        .unwrap();
    let r1 = client
        .activate_lease(ActivateLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "era-r1".into(),
            authority_era: 1,
            epoch: r1.lease.epoch,
            owner_instance: "node-a".into(),
            request_id: "era-r1-act".into(),
        })
        .await
        .unwrap()
        .lease
        .fence_token();

    let r2_ep1 = client
        .acquire_lease(AcquireLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "era-r2".into(),
            owner_instance: "node-a".into(),
            ttl_ms: 20_000,
            pending_ttl_ms: 3_000,
            request_id: "era-r2-acq1".into(),
        })
        .await
        .unwrap();
    client
        .release_lease(ReleaseLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "era-r2".into(),
            authority_era: 1,
            epoch: r2_ep1.lease.epoch,
            owner_instance: "node-a".into(),
            request_id: "era-r2-rel1".into(),
        })
        .await
        .unwrap();
    let r2_ep2 = client
        .acquire_lease(AcquireLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "era-r2".into(),
            owner_instance: "node-b".into(),
            ttl_ms: 20_000,
            pending_ttl_ms: 3_000,
            request_id: "era-r2-acq2".into(),
        })
        .await
        .unwrap();
    assert_eq!(r2_ep2.lease.epoch, 2);

    // Rotate authority_era after backup restore -> era becomes 2, invalidating both active & pending leases
    let rotated = client
        .rotate_lease_authority_era(RotateLeaseAuthorityEraRequest {
            reason: "pitr-backup-restore-20261211".into(),
        })
        .await
        .unwrap();
    assert_eq!(rotated.previous_authority_era, 1);
    assert_eq!(rotated.new_authority_era, 2);
    assert_eq!(rotated.invalidated_leases, 2);

    // Old era=1 protected writes, renews, and activations are IMMEDIATELY fenced
    assert_remote_code(
        client
            .save_with_lease_fences(
                snapshot_write("era1-stale-write", "map", "era-r1", Some(0), b"stale-era"),
                std::slice::from_ref(&r1),
            )
            .await,
        wire::ErrorCode::LeaseFenced,
    );
    assert_remote_code(
        client
            .renew_lease(RenewLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: "era-r1".into(),
                authority_era: 1,
                epoch: 1,
                owner_instance: "node-a".into(),
                ttl_ms: 20_000,
                request_id: "era1-stale-renew".into(),
            })
            .await,
        wire::ErrorCode::LeaseFenced,
    );
    assert_remote_code(
        client
            .activate_lease(ActivateLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: "era-r2".into(),
                authority_era: 1,
                epoch: 2,
                owner_instance: "node-b".into(),
                request_id: "era1-stale-act".into(),
            })
            .await,
        wire::ErrorCode::LeaseFenced,
    );

    // Re-acquiring after era rotation allocates (era=2, old_epoch + 1) — epochs STILL never reset!
    let r2_new = client
        .acquire_lease(AcquireLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "era-r2".into(),
            owner_instance: "node-c".into(),
            ttl_ms: 20_000,
            pending_ttl_ms: 3_000,
            request_id: "era2-r2-acq".into(),
        })
        .await
        .unwrap();
    assert_eq!(r2_new.lease.authority_era, 2);
    assert_eq!(r2_new.lease.epoch, 3);
    let r2_active = client
        .activate_lease(ActivateLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "era-r2".into(),
            authority_era: 2,
            epoch: 3,
            owner_instance: "node-c".into(),
            request_id: "era2-r2-act".into(),
        })
        .await
        .unwrap()
        .lease
        .fence_token();

    let saved = client
        .save_with_lease_fences(
            snapshot_write("era2-valid-write", "map", "era-r2", Some(0), b"era2-ok"),
            &[r2_active],
        )
        .await
        .unwrap();
    assert_eq!(
        saved,
        SnapshotWriteOutcome::Applied {
            revision: Revision(1)
        }
    );

    server.stop().await;
}

#[tokio::test]
async fn standalone_lease_authority_service_decoupled_from_data_plane_and_low_cardinality_metrics()
{
    let shared_leases = Arc::new(MemoryLeaseStore::new());

    // Service A: Standalone LeaseAuthorityService (LeaseAuthorityOnly mode)
    let auth_metrics = Arc::new(DbProxyMetrics::default());
    let mut auth_cfg = ServerConfig::new(SocketAddr::from(([127, 0, 0, 1], 0)), TOKEN);
    auth_cfg.metrics = Arc::clone(&auth_metrics);
    let auth_backend = Arc::new(MemoryLeaseAuthorityBackend::new(Arc::clone(&shared_leases)));
    let auth_service = LeaseAuthorityService::bind(auth_cfg, auth_backend)
        .await
        .unwrap();
    let auth_endpoint = auth_service.local_addr().unwrap().to_string();
    let (auth_shutdown, auth_shutdown_rx) = watch::channel(false);
    let auth_task = tokio::spawn(async move {
        auth_service.serve(auth_shutdown_rx).await.unwrap();
    });

    // Service B: Separate DBProxy data plane sharing the same authoritative lease store
    let data_backend = Arc::new(
        MemoryBackend::with_shared_lease_store(4, Arc::clone(&shared_leases))
            .unwrap()
            .with_lease_fencing_enabled(true),
    );
    let data_server = TestServer::start_with_backend(data_backend).await;

    let lease_client = connect_lease_client(&auth_endpoint, "control-plane-client").await;
    let data_client = connect_lease_client(&data_server.endpoint, "data-plane-client").await;

    assert!(lease_client.supports_lease_fencing());
    assert!(!lease_client.supports_producer_watermark());

    // Standalone LeaseAuthorityService MUST reject business data-plane RPCs with UnsupportedCapability
    assert_remote_code(
        lease_client
            .save(snapshot_write(
                "disallowed-data-write",
                "map",
                "k1",
                Some(0),
                b"nope",
            ))
            .await,
        wire::ErrorCode::UnsupportedCapability,
    );

    // Acquire & activate on control plane (port A), write on data plane (port B)
    let unique_resource_id = "secret-high-card-resource-998877";
    let unique_owner_id = "secret-high-card-owner-554433";
    let acq1 = lease_client
        .acquire_lease(AcquireLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: unique_resource_id.into(),
            owner_instance: unique_owner_id.into(),
            ttl_ms: 10_000,
            pending_ttl_ms: 2_000,
            request_id: "sep-acq-1".into(),
        })
        .await
        .unwrap();
    let act1 = lease_client
        .activate_lease(ActivateLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: unique_resource_id.into(),
            authority_era: 1,
            epoch: acq1.lease.epoch,
            owner_instance: unique_owner_id.into(),
            request_id: "sep-act-1".into(),
        })
        .await
        .unwrap();
    let tok1 = act1.lease.fence_token();

    assert!(
        data_client
            .save_with_lease_fences(
                snapshot_write("sep-write-1", "map", "res", Some(0), b"ep1"),
                std::slice::from_ref(&tok1),
            )
            .await
            .is_ok()
    );

    // Trigger conflict + takeover + fenced write + unavailable + era rotation so all metrics fire
    assert_remote_code(
        lease_client
            .acquire_lease(AcquireLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: unique_resource_id.into(),
                owner_instance: "other-owner".into(),
                ttl_ms: 10_000,
                pending_ttl_ms: 2_000,
                request_id: "sep-conflict".into(),
            })
            .await,
        wire::ErrorCode::LeaseConflict,
    );
    shared_leases.advance_clock(Duration::from_secs(12));
    let acq2 = lease_client
        .acquire_lease(AcquireLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: unique_resource_id.into(),
            owner_instance: "other-owner".into(),
            ttl_ms: 10_000,
            pending_ttl_ms: 2_000,
            request_id: "sep-acq-2".into(),
        })
        .await
        .unwrap();
    shared_leases.advance_clock(Duration::from_millis(50));
    lease_client
        .activate_lease(ActivateLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: unique_resource_id.into(),
            authority_era: 1,
            epoch: acq2.lease.epoch,
            owner_instance: "other-owner".into(),
            request_id: "sep-act-2".into(),
        })
        .await
        .unwrap();
    assert_remote_code(
        data_client
            .save_with_lease_fences(
                snapshot_write("sep-stale-1", "map", "res", Some(1), b"stale"),
                std::slice::from_ref(&tok1),
            )
            .await,
        wire::ErrorCode::LeaseFenced,
    );
    shared_leases.set_writable(false);
    assert_remote_code(
        data_client
            .save_with_lease_fences(
                snapshot_write("sep-unavail", "map", "res", Some(1), b"unavail"),
                std::slice::from_ref(&tok1),
            )
            .await,
        wire::ErrorCode::LeaseAuthorityUnavailable,
    );
    shared_leases.set_writable(true);
    lease_client
        .rotate_lease_authority_era(RotateLeaseAuthorityEraRequest {
            reason: "metrics-check".into(),
        })
        .await
        .unwrap();

    // Verify queued snapshot carrying lease_fences over raw wire is rejected with InvalidRequest
    let mut raw = TcpStream::connect(&data_server.endpoint).await.unwrap();
    write_message(
        &mut raw,
        &wire::ClientFrame {
            body: Some(wire::client_frame::Body::Hello(wire::ClientHello {
                protocol_version: PROTOCOL_VERSION,
                protocol_fingerprint: tiangz_dbproxy_protocol::PROTOCOL_FINGERPRINT.to_string(),
                auth_token: TOKEN.to_string(),
                client_name: "raw-enqueue-check".to_string(),
                capabilities: vec![LEASE_FENCING_CAPABILITY.to_string()],
                required_capabilities: vec![LEASE_FENCING_CAPABILITY.to_string()],
            })),
        },
        DEFAULT_MAX_FRAME_BYTES,
    )
    .await
    .unwrap();
    let _ = read_message::<_, wire::ServerFrame>(&mut raw, DEFAULT_MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    let mut fenced_wire_write: wire::SaveSnapshotRequest =
        (&snapshot_write("q-bad-fence", "map", "q1", None, b"q")).into();
    fenced_wire_write.lease_fences = to_wire_lease_fences(std::slice::from_ref(&tok1));
    write_message(
        &mut raw,
        &wire::ClientFrame {
            body: Some(wire::client_frame::Body::Request(wire::RequestEnvelope {
                rpc_id: 99,
                body: Some(wire::request_envelope::Body::EnqueueSnapshot(
                    wire::EnqueueSnapshotRequest {
                        write: Some(fenced_wire_write),
                    },
                )),
            })),
        },
        DEFAULT_MAX_FRAME_BYTES,
    )
    .await
    .unwrap();
    let reply = read_message::<_, wire::ServerFrame>(&mut raw, DEFAULT_MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    let Some(wire::server_frame::Body::Response(resp)) = reply.body else {
        panic!("expected response envelope");
    };
    assert_eq!(
        resp.error.as_ref().unwrap().code,
        wire::ErrorCode::InvalidRequest as i32
    );

    // Verify Prometheus metrics presence & STRICT low-cardinality (zero resource_id / owner_instance leakage!)
    let auth_prom = auth_metrics.prometheus("memory-lease-authority");
    assert!(auth_prom.contains("dbproxy_lease_grants_total{kind=\"initial\"} 1"));
    assert!(auth_prom.contains("dbproxy_lease_grants_total{kind=\"takeover\"} 1"));
    assert!(auth_prom.contains("dbproxy_lease_takeovers_total 1"));
    assert!(auth_prom.contains("dbproxy_lease_activations_total 2"));
    assert!(auth_prom.contains("dbproxy_lease_conflict_total 1"));
    assert!(auth_prom.contains("dbproxy_lease_era_rotations_total 1"));
    assert!(auth_prom.contains("dbproxy_lease_grant_duration_seconds_count 2"));
    assert!(auth_prom.contains("dbproxy_lease_takeover_duration_seconds_count 1"));
    assert!(auth_prom.contains("dbproxy_lease_result_unknown_total 0"));
    assert!(!auth_prom.contains(unique_resource_id));
    assert!(!auth_prom.contains(unique_owner_id));

    let data_prom = data_server.metrics.prometheus("memory");
    assert!(data_prom.contains("dbproxy_lease_fenced_total 1"));
    assert!(data_prom.contains("dbproxy_lease_authority_unavailable_total 1"));
    assert!(data_prom.contains("dbproxy_lease_result_unknown_total 0"));
    assert!(!data_prom.contains(unique_resource_id));
    assert!(!data_prom.contains(unique_owner_id));

    let _ = auth_shutdown.send(true);
    auth_task.await.unwrap();
    data_server.stop().await;
}

#[tokio::test]
async fn legacy_fingerprint_compatibility_and_disabled_capability_fail_closed() {
    // 0. Default MemoryBackend (non-durable) MUST NOT advertise durable capabilities and MUST reject them
    let default_memory_server =
        TestServer::start_with_backend(Arc::new(MemoryBackend::new(2).unwrap())).await;
    let default_pw_err = DbProxyClient::connect(
        ClientConfig::new(&default_memory_server.endpoint, TOKEN, "requires-pw")
            .with_required_capability(PRODUCER_WATERMARK_CAPABILITY),
    )
    .await;
    assert_remote_code(default_pw_err, wire::ErrorCode::UnsupportedCapability);
    let default_lease_err = DbProxyClient::connect(
        ClientConfig::new(&default_memory_server.endpoint, TOKEN, "requires-lease")
            .with_required_capability(LEASE_FENCING_CAPABILITY),
    )
    .await;
    assert_remote_code(default_lease_err, wire::ErrorCode::UnsupportedCapability);
    let default_client = DbProxyClient::connect(ClientConfig::new(
        &default_memory_server.endpoint,
        TOKEN,
        "default-memory",
    ))
    .await
    .unwrap();
    assert!(!default_client.supports_producer_watermark());
    assert!(!default_client.supports_lease_fencing());
    assert_remote_code(
        default_client
            .open_producer_stream(OpenProducerStreamRequest {
                producer_id: "default-mem-blocked".into(),
                owner_epoch: 1,
                max_unacked_window: None,
                enforcement_mode: None,
                stream_era: None,
            })
            .await,
        wire::ErrorCode::UnsupportedCapability,
    );
    assert_remote_code(
        default_client
            .acquire_lease(AcquireLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: "default-mem-r1".into(),
                owner_instance: "node-1".into(),
                ttl_ms: 10_000,
                pending_ttl_ms: 2_000,
                request_id: "default-mem-acq".into(),
            })
            .await,
        wire::ErrorCode::UnsupportedCapability,
    );
    default_memory_server.stop().await;

    // 1. Server with lease_fencing_enabled = false (while producer_watermark_enabled = true) MUST fail closed on lease RPCs
    let disabled_backend = Arc::new(
        MemoryBackend::with_producer_watermark_enabled(2, true)
            .unwrap()
            .with_lease_fencing_enabled(false),
    );
    let disabled_server = TestServer::start_with_backend(disabled_backend).await;

    let handshake_err = DbProxyClient::connect(
        ClientConfig::new(&disabled_server.endpoint, TOKEN, "requires-lease")
            .with_required_capability(LEASE_FENCING_CAPABILITY),
    )
    .await;
    assert_remote_code(handshake_err, wire::ErrorCode::UnsupportedCapability);

    // Client without required capability still connects and serves legacy writes cleanly
    let compat_client = DbProxyClient::connect(ClientConfig::new(
        &disabled_server.endpoint,
        TOKEN,
        "compat",
    ))
    .await
    .unwrap();
    assert!(!compat_client.supports_lease_fencing());
    assert!(compat_client.supports_producer_watermark());
    assert!(
        compat_client
            .save(snapshot_write("compat-1", "legacy", "k1", Some(0), b"ok"))
            .await
            .is_ok()
    );
    let dummy_token = LeaseFenceToken {
        resource_type: "map_instance".into(),
        resource_id: "r1".into(),
        authority_era: 1,
        epoch: 1,
        owner_instance: "node-1".into(),
    };
    assert_remote_code(
        compat_client
            .save_with_lease_fences(
                snapshot_write("compat-fenced", "legacy", "k2", Some(0), b"blocked"),
                std::slice::from_ref(&dummy_token),
            )
            .await,
        wire::ErrorCode::UnsupportedCapability,
    );
    assert_remote_code(
        compat_client
            .acquire_lease(AcquireLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: "r1".into(),
                owner_instance: "node-1".into(),
                ttl_ms: 10_000,
                pending_ttl_ms: 2_000,
                request_id: "blocked-acq".into(),
            })
            .await,
        wire::ErrorCode::UnsupportedCapability,
    );
    disabled_server.stop().await;

    // 2. Full server accepts legacy protocol fingerprints (pre-lease-fencing & pre-producer-watermark)
    let full_server = TestServer::start().await;
    for legacy_fp in [
        PRE_LEASE_FENCING_PROTOCOL_FINGERPRINT_V2,
        PRE_PRODUCER_WATERMARK_PROTOCOL_FINGERPRINT_V2,
    ] {
        let mut stream = TcpStream::connect(&full_server.endpoint).await.unwrap();
        write_message(
            &mut stream,
            &wire::ClientFrame {
                body: Some(wire::client_frame::Body::Hello(wire::ClientHello {
                    protocol_version: PROTOCOL_VERSION,
                    protocol_fingerprint: legacy_fp.to_string(),
                    auth_token: TOKEN.to_string(),
                    client_name: "legacy-client".to_string(),
                    capabilities: vec![PRODUCER_WATERMARK_CAPABILITY.to_string()],
                    required_capabilities: Vec::new(),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
        let hello_reply =
            read_message::<_, wire::ServerFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
        match hello_reply.body {
            Some(wire::server_frame::Body::Hello(hello)) => {
                assert!(hello.accepted);
                assert_eq!(hello.protocol_fingerprint, legacy_fp);
                assert!(
                    hello
                        .capabilities
                        .iter()
                        .any(|c| c == LEASE_FENCING_CAPABILITY)
                );
            }
            other => panic!("unexpected handshake reply: {other:?}"),
        }
    }
    full_server.stop().await;
}

#[tokio::test]
async fn lease_request_retention_purge_deletes_aged_rows_preserves_fresh_and_runs_in_worker() {
    let server = TestServer::start().await;
    let client = connect_lease_client(&server.endpoint, "lease-purge-client").await;

    // 1. Create aged receipts (acquire, activate, renew #1, renew #2)
    let acq = client
        .acquire_lease(AcquireLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "purge-zone".into(),
            owner_instance: "node-a".into(),
            ttl_ms: 60_000,
            pending_ttl_ms: 10_000,
            request_id: "aged-acq-1".into(),
        })
        .await
        .unwrap();
    let act = client
        .activate_lease(ActivateLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "purge-zone".into(),
            authority_era: acq.lease.authority_era,
            epoch: acq.lease.epoch,
            owner_instance: "node-a".into(),
            request_id: "aged-act-1".into(),
        })
        .await
        .unwrap();
    assert_eq!(act.lease.state, LeaseState::Active);
    for idx in 1..=2_u64 {
        client
            .renew_lease(RenewLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: "purge-zone".into(),
                authority_era: acq.lease.authority_era,
                epoch: acq.lease.epoch,
                owner_instance: "node-a".into(),
                ttl_ms: 120_000,
                request_id: format!("aged-ren-{idx}"),
            })
            .await
            .unwrap();
    }
    assert_eq!(server.backend.lease_store().lease_request_count().await, 4);

    // 2. Advance authoritative clock by 100s and record 2 fresh receipts (renew #3, renew #4)
    server.backend.advance_lease_clock(Duration::from_secs(100));
    let cutoff_ms = server.backend.lease_store().now_unix_ms() - 50_000;
    for idx in 3..=4_u64 {
        client
            .renew_lease(RenewLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: "purge-zone".into(),
                authority_era: acq.lease.authority_era,
                epoch: acq.lease.epoch,
                owner_instance: "node-a".into(),
                ttl_ms: 120_000,
                request_id: format!("fresh-ren-{idx}"),
            })
            .await
            .unwrap();
    }
    assert_eq!(server.backend.lease_store().lease_request_count().await, 6);

    // 3. Bounded batch purge: 2 + 2 + 0 = 4 aged rows deleted, 2 fresh rows intact
    assert_eq!(
        server
            .backend
            .purge_expired_lease_requests(cutoff_ms, 2)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        server
            .backend
            .purge_expired_lease_requests(cutoff_ms, 2)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        server
            .backend
            .purge_expired_lease_requests(cutoff_ms, 2)
            .await
            .unwrap(),
        0
    );
    assert_eq!(server.backend.lease_store().lease_request_count().await, 2);

    // Fresh receipt still replays idempotently
    let fresh_replay = client
        .renew_lease(RenewLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "purge-zone".into(),
            authority_era: acq.lease.authority_era,
            epoch: acq.lease.epoch,
            owner_instance: "node-a".into(),
            ttl_ms: 120_000,
            request_id: "fresh-ren-4".into(),
        })
        .await
        .unwrap();
    assert!(fresh_replay.idempotent_replay);

    // 4. Verify background worker runs, purges newly aged receipts, preserves newer ones, and emits metrics
    server.backend.advance_lease_clock(Duration::from_secs(100));
    client
        .renew_lease(RenewLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "purge-zone".into(),
            authority_era: acq.lease.authority_era,
            epoch: acq.lease.epoch,
            owner_instance: "node-a".into(),
            ttl_ms: 120_000,
            request_id: "worker-fresh-ren".into(),
        })
        .await
        .unwrap();
    assert_eq!(server.backend.lease_store().lease_request_count().await, 3);

    let (worker_shutdown_tx, worker_shutdown_rx) = watch::channel(false);
    let worker_metrics = Arc::new(DbProxyMetrics::default());
    let worker_handle = tokio::spawn(run_lease_request_purge_worker(
        Arc::clone(&server.backend),
        "test-tenant".to_string(),
        LeaseRequestPurgePolicy {
            retention: Duration::from_secs(50),
            batch_size: 10,
            interval: Duration::from_millis(20),
        },
        Arc::clone(&worker_metrics),
        worker_shutdown_rx,
    ));

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if server.backend.lease_store().lease_request_count().await == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("lease request purge worker must delete the 2 aged receipts while keeping 1 fresh");

    let _ = worker_shutdown_tx.send(true);
    worker_handle.await.unwrap();

    let prom = worker_metrics.prometheus("memory");
    assert!(prom.contains("dbproxy_lease_request_purge_deleted_total 2\n"));
    assert!(prom.contains("dbproxy_lease_request_purge_failures_total 0\n"));

    let newest_replay = client
        .renew_lease(RenewLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "purge-zone".into(),
            authority_era: acq.lease.authority_era,
            epoch: acq.lease.epoch,
            owner_instance: "node-a".into(),
            ttl_ms: 120_000,
            request_id: "worker-fresh-ren".into(),
        })
        .await
        .unwrap();
    assert!(newest_replay.idempotent_replay);

    server.stop().await;
}
