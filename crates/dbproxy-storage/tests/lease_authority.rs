//! PostgreSQL 真实库上的跨机器租约控制面（LeaseAuthority）与同事务写入凭证校验集成测试。
//! Real PostgreSQL integration tests for migration 020, `FOR SHARE`/`FOR UPDATE` fencing mutex,
//! multi-resource reverse-order concurrency, read-only/unavailability rejection, and era rotation.

use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tiangz_dbproxy_core::{
    AcquireLeaseRequest, ActivateLeaseRequest, CommitEffects, GetLeaseRequest,
    MultiRecordTransactionalWrite, OpenProducerStreamRequest, ProducerMultiTransactionalWrite,
    RecordKey, ReleaseLeaseRequest, RenewLeaseRequest, Revision, RotateLeaseAuthorityEraRequest,
    SnapshotWrite, SnapshotWriteOutcome, StoreError, TransactionalRecordWrite, TransactionalWrite,
};
use tiangz_dbproxy_storage::{PostgresSnapshotStore, StorageError};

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
