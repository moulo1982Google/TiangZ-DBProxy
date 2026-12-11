//! 真实 PostgreSQL 生产者幂等回执水位线集成回归测试（需独立可丢弃测试库，默认 `#[ignore]`）。
//! Isolated PostgreSQL integration regressions for producer watermark streams (ignored by default).

use tiangz_dbproxy_core::{
    AdvanceProducerWatermarkRequest, GetProducerStreamResultRequest, OpenProducerStreamRequest,
    ProducerEnforcementMode, ProducerMultiTransactionOutcome, ProducerMultiTransactionalWrite,
    ProducerStreamResultOutcome, RecordKey, Revision, SealProducerEpochRequest,
    SkipProducerSeqOutcome, SkipProducerStreamSeqRequest, StoreError, TransactionalRecordWrite,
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
            },
        )
        .await
        .unwrap();
    assert_eq!(promoted.enforcement_mode, ProducerEnforcementMode::Enforce);
    assert_eq!(promoted.retired_through, 3);
}
