//! 真实 PostgreSQL 生产者幂等回执水位线集成回归测试（需独立可丢弃测试库，默认 `#[ignore]`）。
//! Isolated PostgreSQL integration regressions for producer watermark streams (ignored by default).

use std::{sync::Arc, time::Duration};

use tiangz_dbproxy_core::{
    AdvanceProducerWatermarkRequest, GetProducerStreamResultRequest, OpenProducerStreamRequest,
    ProducerEnforcementMode, ProducerMultiTransactionOutcome, ProducerMultiTransactionalWrite,
    ProducerStreamResultOutcome, RecordKey, Revision, RotateProducerStreamEraRequest,
    SealProducerEpochRequest, SkipProducerSeqOutcome, SkipProducerStreamSeqRequest, StoreError,
    TransactionalRecordWrite,
};
use tiangz_dbproxy_storage::{
    DEFAULT_OPERATION_RECEIPT_RETENTION, PostgresSnapshotStore, StorageError,
};
use tokio_postgres::{Client, NoTls};

async fn fixture(tenant_id: &str) -> (PostgresSnapshotStore, PostgresSnapshotStore, Client) {
    assert_eq!(
        std::env::var("DBPROXY_TEST_ALLOW_SCHEMA_MIGRATION").as_deref(),
        Ok("1")
    );
    let url = std::env::var("DBPROXY_TEST_POSTGRES_URL").unwrap();
    let store = PostgresSnapshotStore::connect(&url).await.unwrap();
    let maintenance = PostgresSnapshotStore::connect_existing(&url).await.unwrap();
    let (sql, connection) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(async move {
        connection.await.unwrap();
    });
    let existing: i64 = sql
        .query_one(
            "SELECT count(*) FROM dbproxy_producer_streams WHERE tenant_id = $1",
            &[&tenant_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        existing, 0,
        "use a fresh database; tenant {tenant_id} is not empty"
    );
    (store, maintenance, sql)
}

fn tx_write(ns: &str, key: &str, expected_rev: u64, payload: &[u8]) -> TransactionalRecordWrite {
    TransactionalRecordWrite {
        record: RecordKey::new(ns, key).unwrap(),
        schema: "pg.v1".to_string(),
        schema_version: 1,
        expected_revision: Revision(expected_rev),
        payload: payload.to_vec(),
        updated_at_unix_ms: 1_700_000_000_001,
    }
}

#[tokio::test]
#[ignore = "fresh isolated PG; producer watermark locks, gap/skip, TTL exclusion, purge, and seal"]
async fn postgres_producer_watermark_lifecycle_ttl_exclusion_and_bounded_purge() {
    let tenant = "pg-watermark-it";
    let (mut store, maintenance, sql) = fixture(tenant).await;

    let stream = store
        .open_producer_stream(
            tenant,
            OpenProducerStreamRequest {
                producer_id: "pg-prod-1".to_string(),
                owner_epoch: 1,
                max_unacked_window: Some(16),
                enforcement_mode: Some(ProducerEnforcementMode::Enforce),
                stream_era: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(stream.active_epoch, 1);
    assert_eq!(stream.retired_through, 0);

    // 写入 seq 1 和 seq 3，制造 seq 2 缺号。
    let req1 = ProducerMultiTransactionalWrite::new(
        "pg-prod-1",
        1,
        1,
        1,
        vec![tx_write(tenant, "k1", 0, b"v1")],
        b"r1".to_vec(),
    )
    .unwrap();
    let (out1, _) = store
        .write_producer_multi_transaction(tenant, req1.clone())
        .await
        .unwrap();
    assert!(matches!(
        out1,
        ProducerMultiTransactionOutcome::Applied { .. }
    ));

    let req3 = ProducerMultiTransactionalWrite::new(
        "pg-prod-1",
        1,
        1,
        3,
        vec![tx_write(tenant, "k3", 0, b"v3")],
        b"r3".to_vec(),
    )
    .unwrap();
    store
        .write_producer_multi_transaction(tenant, req3)
        .await
        .unwrap();

    // 老化 seq 1 的 claim，验证原有按时间 TTL 退休绝不误删水位线活跃回执。
    let op1 = req1.operation_id().unwrap();
    sql.execute(
        "UPDATE dbproxy_operation_claims SET claimed_at = clock_timestamp() - interval '60 days' WHERE operation_id = $1",
        &[&op1],
    )
    .await
    .unwrap();
    assert_eq!(
        maintenance
            .retire_expired_operations(DEFAULT_OPERATION_RECEIPT_RETENTION)
            .await
            .unwrap(),
        0
    );

    // 缺号阻断推进到 3；Skip(2) 后可推进到 3。
    assert!(matches!(
        store
            .advance_producer_watermark(
                tenant,
                AdvanceProducerWatermarkRequest {
                    producer_id: "pg-prod-1".to_string(),
                    owner_epoch: 1,
                    epoch: 1,
                    expected_w: 0,
                    new_w: 3,
                    stream_era: None,
                },
            )
            .await,
        Err(StorageError::Core(StoreError::ProducerWatermarkGap {
            first_missing_seq: 2,
            ..
        }))
    ));
    assert!(matches!(
        store
            .skip_producer_stream_seq(
                tenant,
                SkipProducerStreamSeqRequest {
                    producer_id: "pg-prod-1".to_string(),
                    owner_epoch: 1,
                    epoch: 1,
                    seq: 2,
                    reason: "pg-skip".to_string(),
                    stream_era: None,
                },
            )
            .await
            .unwrap(),
        SkipProducerSeqOutcome::Skipped { .. }
    ));
    let adv = store
        .advance_producer_watermark(
            tenant,
            AdvanceProducerWatermarkRequest {
                producer_id: "pg-prod-1".to_string(),
                owner_epoch: 1,
                epoch: 1,
                expected_w: 0,
                new_w: 3,
                stream_era: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(adv.retired_through, 3);
    assert!(adv.advanced);

    // 推进后统计到 3 条可清理回执，分批清理 2 + 1 = 3 后归零，且迟到重试依然返回 OPERATION_EXPIRED。
    let stats_before = maintenance.producer_watermark_stats().await.unwrap();
    assert_eq!(stats_before.purgeable_results, 3);
    assert_eq!(
        maintenance.purge_retired_producer_results(2).await.unwrap(),
        2
    );
    assert_eq!(
        maintenance.purge_retired_producer_results(2).await.unwrap(),
        1
    );
    assert_eq!(
        maintenance.purge_retired_producer_results(2).await.unwrap(),
        0
    );
    assert!(matches!(
        store.write_producer_multi_transaction(tenant, req1).await,
        Err(StorageError::Core(StoreError::OperationExpired { .. }))
    ));

    // 封存 epoch=1 后，重开分配 epoch=2；再重放旧 Seal(1, 3) 仍返回 retired_through=3。
    let sealed = store
        .seal_producer_epoch(
            tenant,
            SealProducerEpochRequest {
                producer_id: "pg-prod-1".to_string(),
                owner_epoch: 1,
                epoch: 1,
                last_seq: 3,
                stream_era: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(sealed.sealed_max_epoch, 1);
    assert_eq!(sealed.retired_through, 3);
    let epoch2 = store
        .open_producer_stream(
            tenant,
            OpenProducerStreamRequest {
                producer_id: "pg-prod-1".to_string(),
                owner_epoch: 2,
                max_unacked_window: None,
                enforcement_mode: None,
                stream_era: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(epoch2.active_epoch, 2);
    assert_eq!(epoch2.retired_through, 0);

    let seal_retry = store
        .seal_producer_epoch(
            tenant,
            SealProducerEpochRequest {
                producer_id: "pg-prod-1".to_string(),
                owner_epoch: 2,
                epoch: 1,
                last_seq: 3,
                stream_era: None,
            },
        )
        .await
        .unwrap();
    assert!(seal_retry.already_sealed);
    assert_eq!(seal_retry.retired_through, 3);

    // 验证 epoch=2 写入与读回结果。
    let e2_req = ProducerMultiTransactionalWrite::new(
        "pg-prod-1",
        2,
        2,
        1,
        vec![tx_write(tenant, "e2-k1", 0, b"e2")],
        b"e2-res".to_vec(),
    )
    .unwrap();
    store
        .write_producer_multi_transaction(tenant, e2_req)
        .await
        .unwrap();
    let (fetched, _) = store
        .get_producer_stream_result(
            tenant,
            GetProducerStreamResultRequest {
                producer_id: "pg-prod-1".to_string(),
                epoch: 2,
                seq: 1,
                owner_epoch: Some(2),
                stream_era: None,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        fetched.unwrap().outcome,
        ProducerStreamResultOutcome::Applied { ref result, .. } if result == b"e2-res"
    ));

    // 同一 PG 库双租户同时持有同名 (producer_id, epoch, seq) 不撞唯一键，且先清理一侧时不误删另一侧的 claim。
    let tenant_b = "pg-watermark-it-b";
    for active_tenant in [tenant, tenant_b] {
        store
            .open_producer_stream(
                active_tenant,
                OpenProducerStreamRequest {
                    producer_id: "shared-pg".to_string(),
                    owner_epoch: 1,
                    max_unacked_window: Some(8),
                    enforcement_mode: Some(ProducerEnforcementMode::Enforce),
                    stream_era: None,
                },
            )
            .await
            .unwrap();
    }
    let shared_req_a = ProducerMultiTransactionalWrite::new(
        "shared-pg",
        1,
        1,
        1,
        vec![tx_write(tenant, "shared-a", 0, b"a1")],
        b"a1-res".to_vec(),
    )
    .unwrap();
    let shared_req_b = ProducerMultiTransactionalWrite::new(
        "shared-pg",
        1,
        1,
        1,
        vec![tx_write(tenant_b, "shared-b", 0, b"b1")],
        b"b1-res".to_vec(),
    )
    .unwrap();
    let shared_op = shared_req_a.operation_id().unwrap();
    assert_eq!(shared_op, shared_req_b.operation_id().unwrap());
    store
        .write_producer_multi_transaction(tenant, shared_req_a)
        .await
        .unwrap();
    store
        .write_producer_multi_transaction(tenant_b, shared_req_b)
        .await
        .unwrap();
    store
        .advance_producer_watermark(
            tenant,
            AdvanceProducerWatermarkRequest {
                producer_id: "shared-pg".to_string(),
                owner_epoch: 1,
                epoch: 1,
                expected_w: 0,
                new_w: 1,
                stream_era: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        maintenance
            .purge_retired_producer_results(10)
            .await
            .unwrap(),
        1
    );
    let claim_count_mid: i64 = sql
        .query_one(
            "SELECT count(*) FROM dbproxy_operation_claims WHERE operation_id = $1",
            &[&shared_op],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(claim_count_mid, 1);
    store
        .advance_producer_watermark(
            tenant_b,
            AdvanceProducerWatermarkRequest {
                producer_id: "shared-pg".to_string(),
                owner_epoch: 1,
                epoch: 1,
                expected_w: 0,
                new_w: 1,
                stream_era: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        maintenance
            .purge_retired_producer_results(10)
            .await
            .unwrap(),
        1
    );
    let claim_count_end: i64 = sql
        .query_one(
            "SELECT count(*) FROM dbproxy_operation_claims WHERE operation_id = $1",
            &[&shared_op],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(claim_count_end, 0);

    // ObserveOnly 小窗突破单窗宽度并升级 Enforce 自动提升水位线。
    let canary_tenant = "pg-watermark-canary";
    store
        .open_producer_stream(
            canary_tenant,
            OpenProducerStreamRequest {
                producer_id: "canary-pg".to_string(),
                owner_epoch: 1,
                max_unacked_window: Some(2),
                enforcement_mode: Some(ProducerEnforcementMode::ObserveOnly),
                stream_era: None,
            },
        )
        .await
        .unwrap();
    for seq in 1..=2_u64 {
        store
            .write_producer_multi_transaction(
                canary_tenant,
                ProducerMultiTransactionalWrite::new(
                    "canary-pg",
                    1,
                    1,
                    seq,
                    vec![tx_write(canary_tenant, &format!("c{seq}"), 0, b"c")],
                    b"c".to_vec(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }
    store
        .advance_producer_watermark(
            canary_tenant,
            AdvanceProducerWatermarkRequest {
                producer_id: "canary-pg".to_string(),
                owner_epoch: 1,
                epoch: 1,
                expected_w: 0,
                new_w: 2,
                stream_era: None,
            },
        )
        .await
        .unwrap();
    store
        .write_producer_multi_transaction(
            canary_tenant,
            ProducerMultiTransactionalWrite::new(
                "canary-pg",
                1,
                1,
                3,
                vec![tx_write(canary_tenant, "c3", 0, b"c")],
                b"c".to_vec(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    store
        .advance_producer_watermark(
            canary_tenant,
            AdvanceProducerWatermarkRequest {
                producer_id: "canary-pg".to_string(),
                owner_epoch: 1,
                epoch: 1,
                expected_w: 2,
                new_w: 3,
                stream_era: None,
            },
        )
        .await
        .unwrap();
    let promoted = store
        .open_producer_stream(
            canary_tenant,
            OpenProducerStreamRequest {
                producer_id: "canary-pg".to_string(),
                owner_epoch: 1,
                max_unacked_window: None,
                enforcement_mode: Some(ProducerEnforcementMode::Enforce),
                stream_era: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(promoted.enforcement_mode, ProducerEnforcementMode::Enforce);
    assert_eq!(promoted.retired_through, 3);
}

#[tokio::test]
#[ignore = "fresh isolated PG; per-epoch sealed_last_seq retention (P2-B4) and stream_era rollback isolation (P2-B5)"]
async fn postgres_multi_epoch_sealed_last_seq_and_stream_era_rollback_isolation() {
    let tenant = "pg-watermark-b4-b5";
    let (mut store, maintenance, _sql) = fixture(tenant).await;
    store.validate_schema_indexes().await.unwrap();

    // P2-B4: 连续封存 3 代，保持 owner_epoch=1 不变，核验 dbproxy_producer_sealed_epochs 按代持久保存。
    for (epoch, last_seq) in [(1_u64, 3_u64), (2_u64, 5_u64), (3_u64, 2_u64)] {
        let state = store
            .open_producer_stream(
                tenant,
                OpenProducerStreamRequest {
                    producer_id: "pg-seal-hist".to_string(),
                    owner_epoch: 1,
                    max_unacked_window: Some(16),
                    enforcement_mode: Some(ProducerEnforcementMode::Enforce),
                    stream_era: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(state.active_epoch, epoch);
        assert_eq!(state.stream_era, 1);
        for seq in 1..=last_seq {
            store
                .write_producer_multi_transaction(
                    tenant,
                    ProducerMultiTransactionalWrite::new(
                        "pg-seal-hist",
                        1,
                        epoch,
                        seq,
                        vec![tx_write(tenant, &format!("sh-e{epoch}-s{seq}"), 0, b"v")],
                        b"r".to_vec(),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
        }
        let sealed = store
            .seal_producer_epoch(
                tenant,
                SealProducerEpochRequest {
                    producer_id: "pg-seal-hist".to_string(),
                    owner_epoch: 1,
                    epoch,
                    last_seq,
                    stream_era: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(sealed.sealed_max_epoch, epoch);
        assert_eq!(sealed.retired_through, last_seq);
        assert!(!sealed.already_sealed);
    }

    let records = store
        .list_producer_sealed_epochs(tenant, "pg-seal-hist")
        .await
        .unwrap();
    assert_eq!(
        records
            .iter()
            .map(|r| (r.epoch, r.last_seq))
            .collect::<Vec<_>>(),
        vec![(1, 3), (2, 5), (3, 2)]
    );
    let e2 = store
        .get_producer_sealed_epoch(tenant, "pg-seal-hist", 2)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(e2.last_seq, 5);
    assert_eq!(e2.owner_epoch, 1);

    // 重复封存早期已封代次：同 last_seq 幂等成功，不同 last_seq 返回 ProducerSealedEpochConflict。
    for (epoch, last_seq) in [(1_u64, 3_u64), (2_u64, 5_u64)] {
        let replay = store
            .seal_producer_epoch(
                tenant,
                SealProducerEpochRequest {
                    producer_id: "pg-seal-hist".to_string(),
                    owner_epoch: 1,
                    epoch,
                    last_seq,
                    stream_era: None,
                },
            )
            .await
            .unwrap();
        assert!(replay.already_sealed);
        assert_eq!(replay.sealed_max_epoch, 3);
        assert_eq!(replay.retired_through, last_seq);

        let conflict = store
            .seal_producer_epoch(
                tenant,
                SealProducerEpochRequest {
                    producer_id: "pg-seal-hist".to_string(),
                    owner_epoch: 1,
                    epoch,
                    last_seq: last_seq + 1,
                    stream_era: None,
                },
            )
            .await;
        assert!(matches!(
            conflict,
            Err(StorageError::Core(
                StoreError::ProducerSealedEpochConflict {
                    epoch: err_epoch,
                    sealed_last_seq,
                    ..
                }
            )) if err_epoch == epoch && sealed_last_seq == last_seq
        ));
    }

    // P2-B5: 旋转 stream_era 隔离旧写入方，直至恢复方重新打开并携带新 stream_era。
    let opened = store
        .open_producer_stream(
            tenant,
            OpenProducerStreamRequest {
                producer_id: "pg-era-prod".to_string(),
                owner_epoch: 1,
                max_unacked_window: Some(16),
                enforcement_mode: Some(ProducerEnforcementMode::Enforce),
                stream_era: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(opened.stream_era, 1);
    store
        .write_producer_multi_transaction(
            tenant,
            ProducerMultiTransactionalWrite::new(
                "pg-era-prod",
                1,
                1,
                1,
                vec![tx_write(tenant, "era-k1", 0, b"v1")],
                b"r1".to_vec(),
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let rotated = store
        .rotate_producer_stream_era(
            tenant,
            RotateProducerStreamEraRequest {
                reason: "pg-rollback-recovery-test".to_string(),
            },
        )
        .await
        .unwrap();
    assert_eq!(rotated.previous_stream_era, 1);
    assert_eq!(rotated.new_stream_era, 2);
    assert_eq!(rotated.isolated_streams, 2);

    // 未重开前，旧写入方被确定隔离。
    let blocked_write = store
        .write_producer_multi_transaction(
            tenant,
            ProducerMultiTransactionalWrite::new(
                "pg-era-prod",
                1,
                1,
                2,
                vec![tx_write(tenant, "era-k2", 0, b"blocked")],
                b"blocked".to_vec(),
            )
            .unwrap(),
        )
        .await;
    assert!(matches!(
        blocked_write,
        Err(StorageError::Core(StoreError::ProducerStreamEraStale {
            actual: 2,
            ..
        }))
    ));
    let blocked_reopen = store
        .open_producer_stream(
            tenant,
            OpenProducerStreamRequest {
                producer_id: "pg-era-prod".to_string(),
                owner_epoch: 1,
                max_unacked_window: None,
                enforcement_mode: None,
                stream_era: None,
            },
        )
        .await;
    assert!(matches!(
        blocked_reopen,
        Err(StorageError::Core(StoreError::ProducerStreamEraStale {
            actual: 2,
            ..
        }))
    ));

    // 恢复方携带新 stream_era=2 重开后恢复写入，旧 era=1 / 省略 era 的写入仍被拒绝。
    let reopened = store
        .open_producer_stream(
            tenant,
            OpenProducerStreamRequest {
                producer_id: "pg-era-prod".to_string(),
                owner_epoch: 2,
                max_unacked_window: None,
                enforcement_mode: None,
                stream_era: Some(2),
            },
        )
        .await
        .unwrap();
    assert_eq!(reopened.stream_era, 2);
    assert_eq!(reopened.highest_recorded_seq, 1);

    let stale_after_reopen = store
        .write_producer_multi_transaction(
            tenant,
            ProducerMultiTransactionalWrite::new(
                "pg-era-prod",
                2,
                1,
                2,
                vec![tx_write(tenant, "era-k2", 0, b"stale")],
                b"stale".to_vec(),
            )
            .unwrap()
            .with_stream_era(1),
        )
        .await;
    assert!(matches!(
        stale_after_reopen,
        Err(StorageError::Core(StoreError::ProducerStreamEraStale {
            expected: 1,
            actual: 2,
            ..
        }))
    ));

    let recovered = store
        .write_producer_multi_transaction(
            tenant,
            ProducerMultiTransactionalWrite::new(
                "pg-era-prod",
                2,
                1,
                2,
                vec![tx_write(tenant, "era-k2", 0, b"ok")],
                b"r2".to_vec(),
            )
            .unwrap()
            .with_stream_era(2),
        )
        .await
        .unwrap();
    assert!(matches!(
        recovered.0,
        ProducerMultiTransactionOutcome::Applied { .. }
    ));

    // 排空本测试封存产生的已退休回执，避免在同库串行执行时干扰全局可清理计数断言。
    let mut drained = 0_u64;
    loop {
        let n = maintenance
            .purge_retired_producer_results(100)
            .await
            .unwrap();
        drained += n;
        if n == 0 {
            break;
        }
    }
    assert_eq!(drained, 10);
}

#[tokio::test]
#[ignore = "fresh isolated PG; P2-B8(d) concurrent purge_retired_producer_results and seal_producer_epoch deadlock-free check"]
async fn postgres_concurrent_purge_retired_producer_results_and_seal_producer_epoch() {
    let tenant = "pg-watermark-b8d";
    let url = std::env::var("DBPROXY_TEST_POSTGRES_URL").unwrap();
    let (mut store, maintenance, sql) = fixture(tenant).await;
    let url_arc = Arc::new(url);

    for epoch in 1..=3_u64 {
        let state = store
            .open_producer_stream(
                tenant,
                OpenProducerStreamRequest {
                    producer_id: "pg-conc-purge-seal".to_string(),
                    owner_epoch: 1,
                    max_unacked_window: Some(64),
                    enforcement_mode: Some(ProducerEnforcementMode::Enforce),
                    stream_era: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(state.active_epoch, epoch);

        for seq in 1..=20_u64 {
            store
                .write_producer_multi_transaction(
                    tenant,
                    ProducerMultiTransactionalWrite::new(
                        "pg-conc-purge-seal",
                        1,
                        epoch,
                        seq,
                        vec![tx_write(tenant, &format!("ps-e{epoch}-s{seq}"), 0, b"v")],
                        b"r".to_vec(),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
        }
        // 先推进到 10，制造一批立即可清理的回执，同时保留 11..=20 给并发 seal 核对。
        store
            .advance_producer_watermark(
                tenant,
                AdvanceProducerWatermarkRequest {
                    producer_id: "pg-conc-purge-seal".to_string(),
                    owner_epoch: 1,
                    epoch,
                    expected_w: 0,
                    new_w: 10,
                    stream_era: None,
                },
            )
            .await
            .unwrap();

        let barrier = Arc::new(tokio::sync::Barrier::new(3));
        let mut purgers = Vec::new();
        for _ in 0..2 {
            let pg_url = Arc::clone(&url_arc);
            let b = Arc::clone(&barrier);
            purgers.push(tokio::spawn(async move {
                let maint = PostgresSnapshotStore::connect_existing(&pg_url)
                    .await
                    .unwrap();
                b.wait().await;
                let mut total = 0_u64;
                for _ in 0..15 {
                    total += maint.purge_retired_producer_results(2).await.unwrap();
                }
                total
            }));
        }

        let b_seal = Arc::clone(&barrier);
        let seal_fut = async {
            b_seal.wait().await;
            store
                .seal_producer_epoch(
                    tenant,
                    SealProducerEpochRequest {
                        producer_id: "pg-conc-purge-seal".to_string(),
                        owner_epoch: 1,
                        epoch,
                        last_seq: 20,
                        stream_era: None,
                    },
                )
                .await
                .unwrap()
        };

        let sealed = tokio::time::timeout(Duration::from_secs(15), seal_fut)
            .await
            .expect("concurrent seal_producer_epoch must not deadlock with purge");
        assert_eq!(sealed.sealed_max_epoch, epoch);
        assert_eq!(sealed.retired_through, 20);
        assert!(!sealed.already_sealed);

        tokio::time::timeout(Duration::from_secs(15), async {
            for handle in purgers {
                let _ = handle.await.unwrap();
            }
        })
        .await
        .expect("concurrent purge_retired_producer_results must not deadlock with seal");
    }

    // 排空所有剩余已封代次结果，核验表内剩余 0 行、3 条封口记录完整，且迟到重试全部 OPERATION_EXPIRED。
    loop {
        if maintenance
            .purge_retired_producer_results(100)
            .await
            .unwrap()
            == 0
        {
            break;
        }
    }
    let remaining: i64 = sql
        .query_one(
            "SELECT count(*) FROM dbproxy_producer_results WHERE tenant_id = $1 AND producer_id = 'pg-conc-purge-seal'",
            &[&tenant],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(remaining, 0);

    let sealed_epochs = store
        .list_producer_sealed_epochs(tenant, "pg-conc-purge-seal")
        .await
        .unwrap();
    assert_eq!(
        sealed_epochs
            .iter()
            .map(|r| (r.epoch, r.last_seq))
            .collect::<Vec<_>>(),
        vec![(1, 20), (2, 20), (3, 20)]
    );
    for epoch in 1..=3_u64 {
        let late = store
            .write_producer_multi_transaction(
                tenant,
                ProducerMultiTransactionalWrite::new(
                    "pg-conc-purge-seal",
                    1,
                    epoch,
                    1,
                    vec![tx_write(tenant, "late", 0, b"x")],
                    b"x".to_vec(),
                )
                .unwrap(),
            )
            .await;
        assert!(matches!(
            late,
            Err(StorageError::Core(StoreError::OperationExpired { .. }))
        ));
    }
}

#[tokio::test]
#[ignore = "fresh isolated PG; P1-1 open_producer_stream rollback-isolation bypass regressions (higher owner_epoch + new-stream INSERT)"]
async fn postgres_open_producer_stream_rejects_omitted_stream_era_after_rotation_bypasses() {
    let tenant = "pg-watermark-era-bypass";
    let (mut store, maintenance, sql) = fixture(tenant).await;

    // 准备两条恢复自旧备份点（stream_era=1, owner_epoch=1）的流：一条活跃流、一条已封存待翻代流。
    let active = store
        .open_producer_stream(
            tenant,
            OpenProducerStreamRequest {
                producer_id: "pg-backup-active".to_string(),
                owner_epoch: 1,
                max_unacked_window: Some(16),
                enforcement_mode: Some(ProducerEnforcementMode::Enforce),
                stream_era: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(active.stream_era, 1);
    store
        .write_producer_multi_transaction(
            tenant,
            ProducerMultiTransactionalWrite::new(
                "pg-backup-active",
                1,
                1,
                1,
                vec![tx_write(tenant, "bkp-a1", 0, b"v1")],
                b"r1".to_vec(),
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let sealed_stream = store
        .open_producer_stream(
            tenant,
            OpenProducerStreamRequest {
                producer_id: "pg-backup-sealed".to_string(),
                owner_epoch: 1,
                max_unacked_window: Some(16),
                enforcement_mode: Some(ProducerEnforcementMode::Enforce),
                stream_era: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(sealed_stream.stream_era, 1);
    store
        .write_producer_multi_transaction(
            tenant,
            ProducerMultiTransactionalWrite::new(
                "pg-backup-sealed",
                1,
                1,
                1,
                vec![tx_write(tenant, "bkp-s1", 0, b"sv1")],
                b"sr1".to_vec(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    store
        .seal_producer_epoch(
            tenant,
            SealProducerEpochRequest {
                producer_id: "pg-backup-sealed".to_string(),
                owner_epoch: 1,
                epoch: 1,
                last_seq: 1,
                stream_era: None,
            },
        )
        .await
        .unwrap();

    // 旋转权威 stream_era：1 -> 2。
    let rotated = store
        .rotate_producer_stream_era(
            tenant,
            RotateProducerStreamEraRequest {
                reason: "pg-p1-1-bypass-regression".to_string(),
            },
        )
        .await
        .unwrap();
    assert_eq!(rotated.previous_stream_era, 1);
    assert_eq!(rotated.new_stream_era, 2);
    assert_eq!(rotated.isolated_streams, 2);

    // 场景 (a)：旧写入方携带更高 owner_epoch=2 但省略 stream_era=None，必须返回 ProducerStreamEraStale 且数据库行原封不动。
    let bypass_a_active = store
        .open_producer_stream(
            tenant,
            OpenProducerStreamRequest {
                producer_id: "pg-backup-active".to_string(),
                owner_epoch: 2,
                max_unacked_window: None,
                enforcement_mode: None,
                stream_era: None,
            },
        )
        .await;
    assert!(matches!(
        bypass_a_active,
        Err(StorageError::Core(StoreError::ProducerStreamEraStale {
            expected: 1,
            actual: 2,
            ..
        }))
    ));
    let active_row = sql
        .query_one(
            "SELECT stream_era, owner_epoch, active_epoch, retired_through FROM dbproxy_producer_streams WHERE tenant_id = $1 AND producer_id = 'pg-backup-active'",
            &[&tenant],
        )
        .await
        .unwrap();
    assert_eq!(active_row.get::<_, i64>(0), 1);
    assert_eq!(active_row.get::<_, i64>(1), 1);
    assert_eq!(active_row.get::<_, i64>(2), 1);
    assert_eq!(active_row.get::<_, i64>(3), 0);

    let bypass_a_sealed = store
        .open_producer_stream(
            tenant,
            OpenProducerStreamRequest {
                producer_id: "pg-backup-sealed".to_string(),
                owner_epoch: 2,
                max_unacked_window: None,
                enforcement_mode: None,
                stream_era: None,
            },
        )
        .await;
    assert!(matches!(
        bypass_a_sealed,
        Err(StorageError::Core(StoreError::ProducerStreamEraStale {
            expected: 1,
            actual: 2,
            ..
        }))
    ));
    let sealed_row = sql
        .query_one(
            "SELECT stream_era, owner_epoch, active_epoch, retired_through FROM dbproxy_producer_streams WHERE tenant_id = $1 AND producer_id = 'pg-backup-sealed'",
            &[&tenant],
        )
        .await
        .unwrap();
    assert_eq!(sealed_row.get::<_, i64>(0), 1);
    assert_eq!(sealed_row.get::<_, i64>(1), 1);
    assert_eq!(sealed_row.get::<_, i64>(2), 1);
    assert_eq!(sealed_row.get::<_, i64>(3), 1);

    // 显式携带 stream_era=Some(2) 后正常解锁。
    let unlocked_active = store
        .open_producer_stream(
            tenant,
            OpenProducerStreamRequest {
                producer_id: "pg-backup-active".to_string(),
                owner_epoch: 2,
                max_unacked_window: None,
                enforcement_mode: None,
                stream_era: Some(2),
            },
        )
        .await
        .unwrap();
    assert_eq!(unlocked_active.stream_era, 2);
    assert_eq!(unlocked_active.owner_epoch, 2);

    let unlocked_sealed = store
        .open_producer_stream(
            tenant,
            OpenProducerStreamRequest {
                producer_id: "pg-backup-sealed".to_string(),
                owner_epoch: 2,
                max_unacked_window: None,
                enforcement_mode: None,
                stream_era: Some(2),
            },
        )
        .await
        .unwrap();
    assert_eq!(unlocked_sealed.stream_era, 2);
    assert_eq!(unlocked_sealed.owner_epoch, 2);
    assert_eq!(unlocked_sealed.active_epoch, 2);
    assert_eq!(unlocked_sealed.retired_through, 0);

    // 场景 (b)：备份中不存在的全新流在旋转后省略 stream_era=None（或携带旧 stream_era=Some(1)），必须拒绝且不得插入数据库行。
    for stale_era in [None, Some(1)] {
        let bypass_b = store
            .open_producer_stream(
                tenant,
                OpenProducerStreamRequest {
                    producer_id: "new-post-backup".to_string(),
                    owner_epoch: 1,
                    max_unacked_window: Some(16),
                    enforcement_mode: Some(ProducerEnforcementMode::Enforce),
                    stream_era: stale_era,
                },
            )
            .await;
        assert!(matches!(
            bypass_b,
            Err(StorageError::Core(StoreError::ProducerStreamEraStale {
                expected: 1,
                actual: 2,
                ..
            }))
        ));
    }
    let inserted_count: i64 = sql
        .query_one(
            "SELECT count(*) FROM dbproxy_producer_streams WHERE tenant_id = $1 AND producer_id = 'new-post-backup'",
            &[&tenant],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        inserted_count, 0,
        "rejected OpenProducerStream must not insert a new row into dbproxy_producer_streams"
    );

    // 显式携带 stream_era=Some(2) 后全新流创建并写入成功。
    let created_new = store
        .open_producer_stream(
            tenant,
            OpenProducerStreamRequest {
                producer_id: "new-post-backup".to_string(),
                owner_epoch: 1,
                max_unacked_window: Some(16),
                enforcement_mode: Some(ProducerEnforcementMode::Enforce),
                stream_era: Some(2),
            },
        )
        .await
        .unwrap();
    assert_eq!(created_new.stream_era, 2);
    assert_eq!(created_new.owner_epoch, 1);
    assert_eq!(created_new.active_epoch, 1);
    let inserted_after: i64 = sql
        .query_one(
            "SELECT count(*) FROM dbproxy_producer_streams WHERE tenant_id = $1 AND producer_id = 'new-post-backup' AND stream_era = 2",
            &[&tenant],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(inserted_after, 1);
    let write_new = store
        .write_producer_multi_transaction(
            tenant,
            ProducerMultiTransactionalWrite::new(
                "new-post-backup",
                1,
                1,
                1,
                vec![tx_write(tenant, "bkp-new1", 0, b"ok")],
                b"ok".to_vec(),
            )
            .unwrap()
            .with_stream_era(2),
        )
        .await
        .unwrap();
    assert!(matches!(
        write_new.0,
        ProducerMultiTransactionOutcome::Applied { .. }
    ));

    // 排空 pg-backup-sealed 产生的 1 条已封存可清理回执，避免同库串行测试干扰全局 purgeable_results 计数。
    assert_eq!(
        maintenance
            .purge_retired_producer_results(100)
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
#[ignore = "fresh isolated PG; P1-N1 bounded dbproxy_producer_sealed_epochs purge, NOT EXISTS guard, SKIP LOCKED, fast path, and OperationExpired"]
async fn postgres_producer_sealed_epoch_retention_purge_and_ancient_seal_expiry() {
    let tenant = "pg-watermark-sealed-purge";
    let (mut store, maintenance, mut sql) = fixture(tenant).await;
    store.validate_schema_indexes().await.unwrap();

    // 1. 写入并封存 epochs 1, 2, 3（保留各自的结果行在 dbproxy_producer_results 中）。
    for (epoch, last_seq) in [(1_u64, 2_u64), (2_u64, 3_u64), (3_u64, 1_u64)] {
        let state = store
            .open_producer_stream(
                tenant,
                OpenProducerStreamRequest {
                    producer_id: "pg-sealed-purge".to_string(),
                    owner_epoch: 1,
                    max_unacked_window: Some(16),
                    enforcement_mode: Some(ProducerEnforcementMode::Enforce),
                    stream_era: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(state.active_epoch, epoch);
        for seq in 1..=last_seq {
            store
                .write_producer_multi_transaction(
                    tenant,
                    ProducerMultiTransactionalWrite::new(
                        "pg-sealed-purge",
                        1,
                        epoch,
                        seq,
                        vec![tx_write(tenant, &format!("sp-e{epoch}-s{seq}"), 0, b"v")],
                        b"r".to_vec(),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
        }
        let sealed = store
            .seal_producer_epoch(
                tenant,
                SealProducerEpochRequest {
                    producer_id: "pg-sealed-purge".to_string(),
                    owner_epoch: 1,
                    epoch,
                    last_seq,
                    stream_era: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(sealed.sealed_max_epoch, epoch);
        assert_eq!(sealed.retired_through, last_seq);
    }

    // 2. 将 epochs 1..=3 老化至 10 天前（早于 7 天保留期），再写入并封存新鲜的 epoch 4。
    let aged_rows = sql
        .execute(
            "UPDATE dbproxy_producer_sealed_epochs SET sealed_at = clock_timestamp() - interval '10 days' WHERE tenant_id = $1 AND producer_id = 'pg-sealed-purge' AND epoch IN (1, 2, 3)",
            &[&tenant],
        )
        .await
        .unwrap();
    assert_eq!(aged_rows, 3);

    let opened4 = store
        .open_producer_stream(
            tenant,
            OpenProducerStreamRequest {
                producer_id: "pg-sealed-purge".to_string(),
                owner_epoch: 1,
                max_unacked_window: None,
                enforcement_mode: None,
                stream_era: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(opened4.active_epoch, 4);
    store
        .write_producer_multi_transaction(
            tenant,
            ProducerMultiTransactionalWrite::new(
                "pg-sealed-purge",
                1,
                4,
                1,
                vec![tx_write(tenant, "sp-e4-s1", 0, b"fresh")],
                b"r4".to_vec(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    store
        .seal_producer_epoch(
            tenant,
            SealProducerEpochRequest {
                producer_id: "pg-sealed-purge".to_string(),
                owner_epoch: 1,
                epoch: 4,
                last_seq: 1,
                stream_era: None,
            },
        )
        .await
        .unwrap();

    // 采样 PG 服务器当前时钟并计算 7 天保留截止点。
    let pg_now_ms: i64 = sql
        .query_one(
            "SELECT GREATEST(FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT, 0)",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let cutoff_ms = (pg_now_ms as u64).saturating_sub(7 * 86_400 * 1_000);

    // 3. 在 dbproxy_producer_results 仍存在时，超期的 epochs 1..=3 绝不得被提前清理。
    assert_eq!(
        maintenance
            .purge_expired_producer_sealed_epochs(cutoff_ms, 2)
            .await
            .unwrap(),
        0,
        "aged sealed epochs must not be purged while dbproxy_producer_results rows still exist"
    );
    assert_eq!(
        store
            .list_producer_sealed_epochs(tenant, "pg-sealed-purge")
            .await
            .unwrap()
            .len(),
        4
    );

    // 4. 排空所有已退休生产者结果行，核验本流在 dbproxy_producer_results 中剩余 0 行。
    loop {
        if maintenance
            .purge_retired_producer_results(100)
            .await
            .unwrap()
            == 0
        {
            break;
        }
    }
    let remaining_results: i64 = sql
        .query_one(
            "SELECT count(*) FROM dbproxy_producer_results WHERE tenant_id = $1 AND producer_id = 'pg-sealed-purge'",
            &[&tenant],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(remaining_results, 0);

    // 5. 并发锁行验证 FOR UPDATE SKIP LOCKED：锁住 epoch 1 时，LIMIT 1 跳过 epoch 1 删除另一条超期行。
    {
        let locker = sql.transaction().await.unwrap();
        let locked_epoch: i64 = locker
            .query_one(
                "SELECT epoch FROM dbproxy_producer_sealed_epochs WHERE tenant_id = $1 AND producer_id = 'pg-sealed-purge' AND epoch = 1 FOR UPDATE",
                &[&tenant],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(locked_epoch, 1);

        let skipped_batch = maintenance
            .purge_expired_producer_sealed_epochs(cutoff_ms, 1)
            .await
            .unwrap();
        assert_eq!(
            skipped_batch, 1,
            "SKIP LOCKED must skip locked epoch 1 and delete 1 unlocked aged row"
        );
        locker.rollback().await.unwrap();
    }

    // 释放锁后继续以有界批次清理余下 2 条超期行（batch_size=2 -> 2, 0），新鲜 epoch 4 保持完好。
    assert_eq!(
        maintenance
            .purge_expired_producer_sealed_epochs(cutoff_ms, 2)
            .await
            .unwrap(),
        2,
        "bounded purge batch must delete remaining 2 aged sealed epochs"
    );
    assert_eq!(
        maintenance
            .purge_expired_producer_sealed_epochs(cutoff_ms, 2)
            .await
            .unwrap(),
        0,
        "fresh epoch 4 within retention must not be purged"
    );

    let remaining_epochs = store
        .list_producer_sealed_epochs(tenant, "pg-sealed-purge")
        .await
        .unwrap();
    assert_eq!(
        remaining_epochs
            .iter()
            .map(|r| (r.epoch, r.last_seq))
            .collect::<Vec<_>>(),
        vec![(4, 1)]
    );

    // 6. 重封已被清理的远古代次（epoch < sealed_max_epoch）返回 OperationExpired。
    for (epoch, last_seq) in [(1_u64, 2_u64), (2_u64, 3_u64), (3_u64, 1_u64)] {
        let expired = store
            .seal_producer_epoch(
                tenant,
                SealProducerEpochRequest {
                    producer_id: "pg-sealed-purge".to_string(),
                    owner_epoch: 1,
                    epoch,
                    last_seq,
                    stream_era: None,
                },
            )
            .await;
        assert!(
            matches!(
                expired,
                Err(StorageError::Core(StoreError::OperationExpired { .. }))
            ),
            "expected OperationExpired for purged ancient epoch {epoch}, got {expired:?}"
        );
    }

    // 7. 老化并清理最新已封代次 epoch 4（== sealed_max_epoch）的表行后，快路径仍保证幂等成功与冲突拒绝。
    let aged_latest = sql
        .execute(
            "UPDATE dbproxy_producer_sealed_epochs SET sealed_at = clock_timestamp() - interval '10 days' WHERE tenant_id = $1 AND producer_id = 'pg-sealed-purge' AND epoch = 4",
            &[&tenant],
        )
        .await
        .unwrap();
    assert_eq!(aged_latest, 1);
    assert_eq!(
        maintenance
            .purge_expired_producer_sealed_epochs(cutoff_ms, 2)
            .await
            .unwrap(),
        1
    );
    assert!(
        store
            .list_producer_sealed_epochs(tenant, "pg-sealed-purge")
            .await
            .unwrap()
            .is_empty()
    );

    let fast_path = store
        .seal_producer_epoch(
            tenant,
            SealProducerEpochRequest {
                producer_id: "pg-sealed-purge".to_string(),
                owner_epoch: 1,
                epoch: 4,
                last_seq: 1,
                stream_era: None,
            },
        )
        .await
        .unwrap();
    assert!(fast_path.already_sealed);
    assert_eq!(fast_path.sealed_max_epoch, 4);
    assert_eq!(fast_path.retired_through, 1);

    let fast_path_conflict = store
        .seal_producer_epoch(
            tenant,
            SealProducerEpochRequest {
                producer_id: "pg-sealed-purge".to_string(),
                owner_epoch: 1,
                epoch: 4,
                last_seq: 9,
                stream_era: None,
            },
        )
        .await;
    assert!(matches!(
        fast_path_conflict,
        Err(StorageError::Core(
            StoreError::ProducerSealedEpochConflict {
                epoch: 4,
                requested_last_seq: 9,
                sealed_last_seq: 1,
                ..
            }
        ))
    ));
}
