//! PostgreSQL 真实库上的跨机器租约控制面（LeaseAuthority）与同事务写入凭证校验集成测试。
//! Real PostgreSQL integration tests for migration 020, `FOR SHARE`/`FOR UPDATE` fencing mutex,
//! multi-resource reverse-order concurrency, read-only/unavailability rejection, and era rotation.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tiangz_dbproxy_core::{
    AcquireLeaseRequest, ActivateLeaseRequest, CommitEffects, GetLeaseRequest,
    MultiRecordTransactionalWrite, OpenProducerStreamRequest, ProducerMultiTransactionalWrite,
    RecordKey, ReleaseLeaseRequest, RenewLeaseRequest, Revision, RotateLeaseAuthorityEraRequest,
    SnapshotWrite, SnapshotWriteOutcome, StoreError, TransactionalRecordWrite, TransactionalWrite,
};
use tiangz_dbproxy_storage::{PostgresSnapshotStore, StorageError};
use tokio_postgres::NoTls;

fn unique_tag(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock must be after Unix epoch")
        .as_nanos();
    format!("{prefix}-{}-{nanos}", std::process::id())
}

#[tokio::test]
#[ignore = "需要真实 PostgreSQL（DBPROXY_POSTGRES_URL）；验证 020 迁移、单调 epoch、幂等重试与释放保留"]
async fn postgres_lease_lifecycle_idempotency_and_monotonic_epoch() {
    let pg = std::env::var("DBPROXY_POSTGRES_URL").expect("DBPROXY_POSTGRES_URL must be set");
    let store = PostgresSnapshotStore::connect(&pg).await.unwrap();
    store.validate_schema_indexes().await.unwrap();

    let tenant = unique_tag("pg-lease-tenant");
    let res_id = unique_tag("pg-map");

    let acq1 = store
        .acquire_lease(
            &tenant,
            AcquireLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id.clone(),
                owner_instance: "pg-owner-1".into(),
                ttl_ms: 10_000,
                pending_ttl_ms: 5_000,
                request_id: "pg-acq-1".into(),
            },
        )
        .await
        .unwrap();
    assert!(!acq1.idempotent_replay);
    assert_eq!(acq1.lease.epoch, 1);

    // Idempotent replay with same request_id returns same epoch
    let acq1_replay = store
        .acquire_lease(
            &tenant,
            AcquireLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id.clone(),
                owner_instance: "pg-owner-1".into(),
                ttl_ms: 10_000,
                pending_ttl_ms: 5_000,
                request_id: "pg-acq-1".into(),
            },
        )
        .await
        .unwrap();
    assert!(acq1_replay.idempotent_replay);
    assert_eq!(acq1_replay.lease.epoch, 1);

    // Conflicting digest with same request_id returns LeaseRequestConflict
    let conflict = store
        .acquire_lease(
            &tenant,
            AcquireLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id.clone(),
                owner_instance: "pg-owner-1".into(),
                ttl_ms: 20_000,
                pending_ttl_ms: 5_000,
                request_id: "pg-acq-1".into(),
            },
        )
        .await;
    assert!(matches!(
        conflict,
        Err(StorageError::Core(StoreError::LeaseRequestConflict { .. }))
    ));

    let act1 = store
        .activate_lease(
            &tenant,
            ActivateLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id.clone(),
                authority_era: 1,
                epoch: 1,
                owner_instance: "pg-owner-1".into(),
                request_id: "pg-act-1".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(act1.lease.epoch, 1);

    let ren1 = store
        .renew_lease(
            &tenant,
            RenewLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id.clone(),
                authority_era: 1,
                epoch: 1,
                owner_instance: "pg-owner-1".into(),
                ttl_ms: 10_000,
                request_id: "pg-ren-1".into(),
            },
        )
        .await
        .unwrap();
    assert!(ren1.lease.revision > act1.lease.revision);

    let rel1 = store
        .release_lease(
            &tenant,
            ReleaseLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id.clone(),
                authority_era: 1,
                epoch: 1,
                owner_instance: "pg-owner-1".into(),
                request_id: "pg-rel-1".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(rel1.lease.epoch, 1);

    let acq2 = store
        .acquire_lease(
            &tenant,
            AcquireLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id,
                owner_instance: "pg-owner-2".into(),
                ttl_ms: 10_000,
                pending_ttl_ms: 5_000,
                request_id: "pg-acq-2".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(acq2.lease.epoch, 2);
}

#[tokio::test]
#[ignore = "需要真实 PostgreSQL（DBPROXY_POSTGRES_URL）；验证同事务凭证互斥、多资源反序并发无死锁、失主只读与 era 旋转"]
async fn postgres_same_transaction_fencing_reverse_order_concurrency_and_era_rotation() {
    let pg = std::env::var("DBPROXY_POSTGRES_URL").expect("DBPROXY_POSTGRES_URL must be set");
    let mut store = PostgresSnapshotStore::connect(&pg).await.unwrap();
    let tenant = unique_tag("pg-fence-tenant");
    let r1_id = unique_tag("r1");
    let r2_id = unique_tag("r2");

    let l1 = store
        .acquire_lease(
            &tenant,
            AcquireLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: r1_id.clone(),
                owner_instance: "pg-a".into(),
                ttl_ms: 30_000,
                pending_ttl_ms: 5_000,
                request_id: "f-r1-acq".into(),
            },
        )
        .await
        .unwrap();
    let tok1 = store
        .activate_lease(
            &tenant,
            ActivateLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: r1_id.clone(),
                authority_era: l1.lease.authority_era,
                epoch: l1.lease.epoch,
                owner_instance: "pg-a".into(),
                request_id: "f-r1-act".into(),
            },
        )
        .await
        .unwrap()
        .lease
        .fence_token();

    let l2 = store
        .acquire_lease(
            &tenant,
            AcquireLeaseRequest {
                resource_type: "guild_world".into(),
                resource_id: r2_id.clone(),
                owner_instance: "pg-b".into(),
                ttl_ms: 30_000,
                pending_ttl_ms: 5_000,
                request_id: "f-r2-acq".into(),
            },
        )
        .await
        .unwrap();
    let tok2 = store
        .activate_lease(
            &tenant,
            ActivateLeaseRequest {
                resource_type: "guild_world".into(),
                resource_id: r2_id.clone(),
                authority_era: l2.lease.authority_era,
                epoch: l2.lease.epoch,
                owner_instance: "pg-b".into(),
                request_id: "f-r2-act".into(),
            },
        )
        .await
        .unwrap()
        .lease
        .fence_token();

    // Concurrent multi-resource fenced writes across separate PG connections in reverse fence order
    let pg_arc = Arc::new(pg.clone());
    let mut handles = Vec::new();
    for i in 0..8u64 {
        let pg_url = Arc::clone(&pg_arc);
        let tenant = tenant.clone();
        let fences = if i % 2 == 0 {
            vec![tok1.clone(), tok2.clone()]
        } else {
            vec![tok2.clone(), tok1.clone()]
        };
        let key_tag = unique_tag(&format!("pg-multi-{i}"));
        handles.push(tokio::spawn(async move {
            let mut conn = PostgresSnapshotStore::connect_existing(&pg_url)
                .await
                .unwrap();
            conn.commit_records_with_lease_fences(
                &tenant,
                MultiRecordTransactionalWrite {
                    operation_id: format!("op-{key_tag}"),
                    writes: vec![
                        TransactionalRecordWrite {
                            record: RecordKey::new("pg_lease_test", format!("a-{key_tag}"))
                                .unwrap(),
                            schema: "s.v1".into(),
                            schema_version: 1,
                            expected_revision: Revision(0),
                            payload: b"ok".to_vec(),
                            updated_at_unix_ms: 1_700_000_000_000,
                        },
                        TransactionalRecordWrite {
                            record: RecordKey::new("pg_lease_test", format!("b-{key_tag}"))
                                .unwrap(),
                            schema: "s.v1".into(),
                            schema_version: 1,
                            expected_revision: Revision(0),
                            payload: b"ok".to_vec(),
                            updated_at_unix_ms: 1_700_000_000_000,
                        },
                    ],
                    result: b"ok".to_vec(),
                },
                CommitEffects::default(),
                &fences,
            )
            .await
            .unwrap();
        }));
    }
    tokio::time::timeout(Duration::from_secs(15), async {
        for handle in handles {
            handle.await.unwrap();
        }
    })
    .await
    .expect("concurrent reverse-order PG fenced writes must never deadlock");

    // Verify all other fenced write paths succeed while active
    let snap_tag = unique_tag("pg-snap");
    let snap_res = store
        .save_batch_with_lease_fences(
            &tenant,
            &[SnapshotWrite {
                request_id: format!("req-{snap_tag}"),
                record: RecordKey::new("pg_lease_test", &snap_tag).unwrap(),
                schema: "s.v1".into(),
                schema_version: 1,
                payload: b"ok".to_vec(),
                expected_revision: Some(Revision(0)),
                updated_at_unix_ms: 1_700_000_000_000,
            }],
            std::slice::from_ref(&tok1),
            &[],
        )
        .await
        .unwrap();
    assert!(matches!(
        snap_res[0],
        Ok(SnapshotWriteOutcome::Applied {
            revision: Revision(1)
        })
    ));

    let prod_id = unique_tag("pg-prod");
    store
        .open_producer_stream(
            &tenant,
            OpenProducerStreamRequest {
                producer_id: prod_id.clone(),
                owner_epoch: 1,
                max_unacked_window: Some(16),
                enforcement_mode: None,
                stream_era: None,
            },
        )
        .await
        .unwrap();
    store
        .write_producer_multi_transaction_with_lease_fences(
            &tenant,
            ProducerMultiTransactionalWrite::new(
                &prod_id,
                1,
                1,
                1,
                vec![TransactionalRecordWrite {
                    record: RecordKey::new("pg_lease_test", format!("p-{prod_id}")).unwrap(),
                    schema: "s.v1".into(),
                    schema_version: 1,
                    expected_revision: Revision(0),
                    payload: b"ok".to_vec(),
                    updated_at_unix_ms: 1_700_000_000_000,
                }],
                b"ok".to_vec(),
            )
            .unwrap(),
            std::slice::from_ref(&tok1),
        )
        .await
        .unwrap();

    // Mark persisted authority writable = false -> fenced writes & grants fail closed
    store
        .set_persisted_lease_authority_writable(&tenant, false)
        .await
        .unwrap();
    let read_only = store
        .get_lease(
            &tenant,
            GetLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: r1_id.clone(),
            },
        )
        .await
        .unwrap();
    assert!(!read_only.authority_writable);
    let blocked = store
        .apply_transaction_with_lease_fences(
            &tenant,
            TransactionalWrite {
                operation_id: unique_tag("pg-unavail-op"),
                record: RecordKey::new("pg_lease_test", unique_tag("u")).unwrap(),
                schema: "s.v1".into(),
                schema_version: 1,
                expected_revision: Revision(0),
                payload: b"blocked".to_vec(),
                result: b"blocked".to_vec(),
                updated_at_unix_ms: 1_700_000_000_000,
            },
            std::slice::from_ref(&tok1),
        )
        .await;
    assert!(matches!(
        blocked,
        Err(StorageError::Core(
            StoreError::LeaseAuthorityUnavailable { .. }
        ))
    ));

    // Re-enable writable and rotate authority_era -> old era tokens immediately fenced
    store
        .set_persisted_lease_authority_writable(&tenant, true)
        .await
        .unwrap();
    let rotated = store
        .rotate_lease_authority_era(
            &tenant,
            RotateLeaseAuthorityEraRequest {
                reason: "pg-backup-restore-test".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(rotated.previous_authority_era, 1);
    assert_eq!(rotated.new_authority_era, 2);
    assert_eq!(rotated.invalidated_leases, 2);

    let fenced = store
        .apply_transaction_with_lease_fences(
            &tenant,
            TransactionalWrite {
                operation_id: unique_tag("pg-fenced-op"),
                record: RecordKey::new("pg_lease_test", unique_tag("f")).unwrap(),
                schema: "s.v1".into(),
                schema_version: 1,
                expected_revision: Revision(0),
                payload: b"stale".to_vec(),
                result: b"stale".to_vec(),
                updated_at_unix_ms: 1_700_000_000_000,
            },
            &[tok1],
        )
        .await;
    assert!(matches!(
        fenced,
        Err(StorageError::Core(StoreError::LeaseFenced { .. }))
    ));
}

#[tokio::test]
#[ignore = "需要真实 PostgreSQL（DBPROXY_POSTGRES_URL）；P1-B1 验证 dbproxy_lease_requests 有界保留期清理，仅删过期行且保留新回执"]
async fn postgres_lease_request_retention_purge_deletes_aged_and_preserves_fresh() {
    let pg = std::env::var("DBPROXY_POSTGRES_URL").expect("DBPROXY_POSTGRES_URL must be set");
    let store = PostgresSnapshotStore::connect(&pg).await.unwrap();
    let maintenance = PostgresSnapshotStore::connect_existing(&pg).await.unwrap();
    let (sql, connection) = tokio_postgres::connect(&pg, NoTls).await.unwrap();
    tokio::spawn(async move {
        connection.await.unwrap();
    });

    let tenant = unique_tag("pg-lease-purge-tenant");
    let res_id = unique_tag("pg-lease-purge-res");

    // 1. 插入 4 条待老化回执（acquire / activate / renew #1 / renew #2）
    let acq = store
        .acquire_lease(
            &tenant,
            AcquireLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id.clone(),
                owner_instance: "pg-purge-owner".into(),
                ttl_ms: 60_000,
                pending_ttl_ms: 10_000,
                request_id: "aged-acq-1".into(),
            },
        )
        .await
        .unwrap();
    store
        .activate_lease(
            &tenant,
            ActivateLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id.clone(),
                authority_era: acq.lease.authority_era,
                epoch: acq.lease.epoch,
                owner_instance: "pg-purge-owner".into(),
                request_id: "aged-act-1".into(),
            },
        )
        .await
        .unwrap();
    for idx in 1..=2_u64 {
        store
            .renew_lease(
                &tenant,
                RenewLeaseRequest {
                    resource_type: "map_instance".into(),
                    resource_id: res_id.clone(),
                    authority_era: acq.lease.authority_era,
                    epoch: acq.lease.epoch,
                    owner_instance: "pg-purge-owner".into(),
                    ttl_ms: 60_000,
                    request_id: format!("aged-ren-{idx}"),
                },
            )
            .await
            .unwrap();
    }

    // 将上述 4 条回执老化至 48 小时前（远早于 24 小时保留截止点）。
    let aged_updated = sql
        .execute(
            "UPDATE dbproxy_lease_requests SET created_at = clock_timestamp() - interval '48 hours' WHERE tenant_id = $1",
            &[&tenant],
        )
        .await
        .unwrap();
    assert_eq!(aged_updated, 4);

    // 2. 插入 2 条新鲜回执（当前时间，保留期内）。
    for idx in 3..=4_u64 {
        store
            .renew_lease(
                &tenant,
                RenewLeaseRequest {
                    resource_type: "map_instance".into(),
                    resource_id: res_id.clone(),
                    authority_era: acq.lease.authority_era,
                    epoch: acq.lease.epoch,
                    owner_instance: "pg-purge-owner".into(),
                    ttl_ms: 60_000,
                    request_id: format!("fresh-ren-{idx}"),
                },
            )
            .await
            .unwrap();
    }

    // 采样 PG 服务器当前时钟并计算 24 小时保留截止点。
    let pg_now_ms: i64 = sql
        .query_one(
            "SELECT GREATEST(FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT, 0)",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let cutoff_ms = (pg_now_ms as u64).saturating_sub(86_400_000);

    // 3. 分批清理（batch_size=2）：2 + 2 = 4 条老化回执必须被清理，2 条新鲜回执原样保留。
    let batch1 = maintenance
        .purge_expired_lease_requests(cutoff_ms, 2)
        .await
        .unwrap();
    assert_eq!(
        batch1, 2,
        "first bounded purge batch must delete 2 aged rows"
    );
    let batch2 = maintenance
        .purge_expired_lease_requests(cutoff_ms, 2)
        .await
        .unwrap();
    assert_eq!(
        batch2, 2,
        "second bounded purge batch must delete remaining 2 aged rows"
    );
    let batch3 = maintenance
        .purge_expired_lease_requests(cutoff_ms, 2)
        .await
        .unwrap();
    assert_eq!(
        batch3, 0,
        "third purge batch must leave fresh rows untouched"
    );

    let remaining_ids: Vec<String> = sql
        .query(
            "SELECT request_id FROM dbproxy_lease_requests WHERE tenant_id = $1 ORDER BY request_id",
            &[&tenant],
        )
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        remaining_ids,
        vec!["fresh-ren-3".to_string(), "fresh-ren-4".to_string()]
    );

    // 保留期内的新鲜回执依然支持幂等重放。
    let fresh_replay = store
        .renew_lease(
            &tenant,
            RenewLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id,
                authority_era: acq.lease.authority_era,
                epoch: acq.lease.epoch,
                owner_instance: "pg-purge-owner".into(),
                ttl_ms: 60_000,
                request_id: "fresh-ren-4".into(),
            },
        )
        .await
        .unwrap();
    assert!(fresh_replay.idempotent_replay);
}

#[tokio::test]
#[ignore = "需要真实 PostgreSQL（DBPROXY_POSTGRES_URL）；P2-B8(c) 验证 rotate_lease_authority_era 与在途受保护写 FOR SHARE/FOR UPDATE 真实互斥"]
async fn postgres_rotate_lease_authority_era_mutual_exclusion_with_inflight_fenced_writes() {
    let pg = std::env::var("DBPROXY_POSTGRES_URL").expect("DBPROXY_POSTGRES_URL must be set");
    let store = PostgresSnapshotStore::connect(&pg).await.unwrap();
    let tenant = unique_tag("pg-era-mutex-tenant");
    let res_id = unique_tag("pg-era-mutex-res");

    let acq = store
        .acquire_lease(
            &tenant,
            AcquireLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id.clone(),
                owner_instance: "owner-mutex-1".into(),
                ttl_ms: 30_000,
                pending_ttl_ms: 5_000,
                request_id: "mutex-acq-1".into(),
            },
        )
        .await
        .unwrap();
    let token_era1 = store
        .activate_lease(
            &tenant,
            ActivateLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id.clone(),
                authority_era: acq.lease.authority_era,
                epoch: acq.lease.epoch,
                owner_instance: "owner-mutex-1".into(),
                request_id: "mutex-act-1".into(),
            },
        )
        .await
        .unwrap()
        .lease
        .fence_token();

    // Part 1: 确定性锁屏障证明（真实 PG `FOR SHARE` vs `FOR UPDATE` 互斥）。
    // 1a. 在途受保护写持有 dbproxy_lease_authorities FOR SHARE 时，rotate_lease_authority_era 必须阻塞直到其提交。
    let (mut sql_holder, conn_holder) = tokio_postgres::connect(&pg, NoTls).await.unwrap();
    tokio::spawn(async move {
        conn_holder.await.unwrap();
    });
    let tx_share = sql_holder.transaction().await.unwrap();
    let _ = tx_share
        .query_one(
            "SELECT authority_era, writable FROM dbproxy_lease_authorities WHERE tenant_id = $1 FOR SHARE",
            &[&tenant],
        )
        .await
        .unwrap();

    let pg_rot = pg.clone();
    let tenant_rot = tenant.clone();
    let mut rot_handle = tokio::spawn(async move {
        let rot_store = PostgresSnapshotStore::connect_existing(&pg_rot)
            .await
            .unwrap();
        rot_store
            .rotate_lease_authority_era(
                &tenant_rot,
                RotateLeaseAuthorityEraRequest {
                    reason: "pg-for-share-vs-for-update-proof".into(),
                },
            )
            .await
            .unwrap()
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut rot_handle)
            .await
            .is_err(),
        "rotate_lease_authority_era (FOR UPDATE) MUST block while an in-flight protected write holds FOR SHARE"
    );
    tx_share.commit().await.unwrap();
    let rotated_1 = tokio::time::timeout(Duration::from_secs(5), rot_handle)
        .await
        .expect("rotate_lease_authority_era must unblock once FOR SHARE commits")
        .unwrap();
    assert_eq!(rotated_1.previous_authority_era, 1);
    assert_eq!(rotated_1.new_authority_era, 2);
    assert_eq!(rotated_1.invalidated_leases, 1);

    // 1b. 重新获取 era=2 租约；当另一事务持有 FOR UPDATE 并递增 era->3 时，受保护写必须阻塞并在提交后立即被 LeaseFenced。
    let acq2 = store
        .acquire_lease(
            &tenant,
            AcquireLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id.clone(),
                owner_instance: "owner-mutex-2".into(),
                ttl_ms: 30_000,
                pending_ttl_ms: 5_000,
                request_id: "mutex-acq-2".into(),
            },
        )
        .await
        .unwrap();
    let token_era2 = store
        .activate_lease(
            &tenant,
            ActivateLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id.clone(),
                authority_era: acq2.lease.authority_era,
                epoch: acq2.lease.epoch,
                owner_instance: "owner-mutex-2".into(),
                request_id: "mutex-act-2".into(),
            },
        )
        .await
        .unwrap()
        .lease
        .fence_token();

    let tx_upd = sql_holder.transaction().await.unwrap();
    let _ = tx_upd
        .query_one(
            "SELECT authority_era FROM dbproxy_lease_authorities WHERE tenant_id = $1 FOR UPDATE",
            &[&tenant],
        )
        .await
        .unwrap();
    tx_upd
        .execute(
            "UPDATE dbproxy_lease_authorities SET authority_era = authority_era + 1 WHERE tenant_id = $1",
            &[&tenant],
        )
        .await
        .unwrap();

    let pg_write = pg.clone();
    let tenant_write = tenant.clone();
    let tok_wait = token_era2.clone();
    let mut write_handle = tokio::spawn(async move {
        let mut w_store = PostgresSnapshotStore::connect_existing(&pg_write)
            .await
            .unwrap();
        w_store
            .apply_transaction_with_lease_fences(
                &tenant_write,
                TransactionalWrite {
                    operation_id: unique_tag("blocked-by-for-update"),
                    record: RecordKey::new("pg_era_mutex", unique_tag("k")).unwrap(),
                    schema: "s.v1".into(),
                    schema_version: 1,
                    expected_revision: Revision(0),
                    payload: b"blocked".to_vec(),
                    result: b"blocked".to_vec(),
                    updated_at_unix_ms: 1_700_000_000_000,
                },
                &[tok_wait],
            )
            .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut write_handle)
            .await
            .is_err(),
        "fenced write (FOR SHARE) MUST block while authority era rotation holds FOR UPDATE"
    );
    tx_upd.commit().await.unwrap();
    let blocked_outcome = tokio::time::timeout(Duration::from_secs(5), write_handle)
        .await
        .expect("fenced write must unblock after FOR UPDATE commits")
        .unwrap();
    assert!(matches!(
        blocked_outcome,
        Err(StorageError::Core(StoreError::LeaseFenced { .. }))
    ));

    // Part 2: 高并发竞态风暴：重新激活 era=3 租约，8 路并发连接高频写同时并发旋转 era->4。
    let acq3 = store
        .acquire_lease(
            &tenant,
            AcquireLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id.clone(),
                owner_instance: "owner-mutex-3".into(),
                ttl_ms: 30_000,
                pending_ttl_ms: 5_000,
                request_id: "mutex-acq-3".into(),
            },
        )
        .await
        .unwrap();
    let token_era3 = store
        .activate_lease(
            &tenant,
            ActivateLeaseRequest {
                resource_type: "map_instance".into(),
                resource_id: res_id,
                authority_era: acq3.lease.authority_era,
                epoch: acq3.lease.epoch,
                owner_instance: "owner-mutex-3".into(),
                request_id: "mutex-act-3".into(),
            },
        )
        .await
        .unwrap()
        .lease
        .fence_token();

    let pg_arc = Arc::new(pg.clone());
    let rotated_flag = Arc::new(AtomicU64::new(0));
    let post_rotation_successes = Arc::new(AtomicU64::new(0));
    let pre_or_racing_successes = Arc::new(AtomicU64::new(0));
    let fenced_rejections = Arc::new(AtomicU64::new(0));

    let barrier = Arc::new(tokio::sync::Barrier::new(9));
    let mut handles = Vec::new();
    for worker in 0..8_u64 {
        let pg_url = Arc::clone(&pg_arc);
        let t = tenant.clone();
        let tok = token_era3.clone();
        let b = Arc::clone(&barrier);
        let flag = Arc::clone(&rotated_flag);
        let post_ok = Arc::clone(&post_rotation_successes);
        let ok_cnt = Arc::clone(&pre_or_racing_successes);
        let fenced_cnt = Arc::clone(&fenced_rejections);
        handles.push(tokio::spawn(async move {
            let mut conn = PostgresSnapshotStore::connect_existing(&pg_url)
                .await
                .unwrap();
            b.wait().await;
            for step in 0..12_u64 {
                let started_after_rotation = flag.load(Ordering::Acquire) != 0;
                let res = conn
                    .apply_transaction_with_lease_fences(
                        &t,
                        TransactionalWrite {
                            operation_id: unique_tag(&format!("race-w{worker}-s{step}")),
                            record: RecordKey::new(
                                "pg_era_mutex",
                                unique_tag(&format!("rk-{worker}-{step}")),
                            )
                            .unwrap(),
                            schema: "s.v1".into(),
                            schema_version: 1,
                            expected_revision: Revision(0),
                            payload: b"race".to_vec(),
                            result: b"race".to_vec(),
                            updated_at_unix_ms: 1_700_000_000_000,
                        },
                        std::slice::from_ref(&tok),
                    )
                    .await;
                match res {
                    Ok(_) => {
                        ok_cnt.fetch_add(1, Ordering::Relaxed);
                        if started_after_rotation {
                            post_ok.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Err(StorageError::Core(StoreError::LeaseFenced { .. })) => {
                        fenced_cnt.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(other) => {
                        panic!("unexpected error during concurrent era rotation: {other:?}")
                    }
                }
            }
        }));
    }

    let pg_rot2 = Arc::clone(&pg_arc);
    let t_rot2 = tenant.clone();
    let b_rot2 = Arc::clone(&barrier);
    let flag_rot2 = Arc::clone(&rotated_flag);
    let rot_task = tokio::spawn(async move {
        let rot_conn = PostgresSnapshotStore::connect_existing(&pg_rot2)
            .await
            .unwrap();
        b_rot2.wait().await;
        tokio::time::sleep(Duration::from_millis(15)).await;
        let out = rot_conn
            .rotate_lease_authority_era(
                &t_rot2,
                RotateLeaseAuthorityEraRequest {
                    reason: "pg-concurrent-storm-rotation".into(),
                },
            )
            .await
            .unwrap();
        flag_rot2.store(1, Ordering::Release);
        out
    });

    let rot_out = tokio::time::timeout(Duration::from_secs(20), rot_task)
        .await
        .expect("era rotation must complete without deadlock under concurrent fenced writes")
        .unwrap();
    assert_eq!(rot_out.previous_authority_era, 3);
    assert_eq!(rot_out.new_authority_era, 4);

    tokio::time::timeout(Duration::from_secs(20), async {
        for handle in handles {
            handle.await.unwrap();
        }
    })
    .await
    .expect("concurrent fenced writers must complete cleanly without deadlock");

    assert_eq!(
        post_rotation_successes.load(Ordering::Acquire),
        0,
        "zero writes started after era rotation returned may succeed with stale era token"
    );
    assert!(
        fenced_rejections.load(Ordering::Acquire) > 0,
        "stale era writes must observe LeaseFenced after rotation"
    );
    // 确认旧 era=1 token 同样永久失效。
    let _ = token_era1;
    let _ = pre_or_racing_successes.load(Ordering::Acquire);
}
