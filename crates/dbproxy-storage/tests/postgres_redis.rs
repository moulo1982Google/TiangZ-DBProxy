use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[path = "support/postgres_request.rs"]
mod postgres_request;

use tiangz_dbproxy_core::{
    AsyncMultiRecordTransactionStore, AsyncSnapshotStore, AsyncTradeStore, AsyncTransactionalStore,
    LedgerPosting, MultiRecordTransactionalWrite, MultiRecordTransactionalWriteOutcome,
    OutboxEvent, RecordKey, Revision, SnapshotEnvelope, SnapshotWrite, SnapshotWriteOutcome,
    StoreError, TradeState, TradeTransaction, TradeTransactionOutcome, TradeTransition,
    TransactionalRecordWrite, TransactionalWrite, TransactionalWriteOutcome,
};
use tiangz_dbproxy_storage::{
    CacheFallbackConfig, CacheFallbackLockConfig, DEFAULT_OUTBOX_STREAM_PREFIX, EnqueueAck,
    EnqueueBatchConfig, PostgresSnapshotStore, RedisOutboxPublisher, RedisSnapshotBacklog,
    RedisSnapshotCache, SNAPSHOT_PARTITION_COUNT, SnapshotBacklogAck, SnapshotCacheConfig,
    StorageError, StorageMetrics, TieredSnapshotStore, TieredSnapshotStoreConfig,
};

fn test_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock must be after Unix epoch")
        .as_nanos();
    format!("{}-{}", std::process::id(), nanos)
}

/// 写缓存暂停但旧缓存仍可读：成功ACK后从独立读取连接不得返回旧版本。
/// A successful durable write must not expose the previous cached revision to a subsequent reader.
#[tokio::test]
#[ignore = "需要独立PG/Redis且无业务worker；暂停Redis写入，串行执行；权威读取回归"]
async fn acknowledged_write_timeout_must_not_expose_old_cache() {
    let pg = std::env::var("DBPROXY_POSTGRES_URL").unwrap();
    let redis_url = std::env::var("DBPROXY_CACHE_REDIS_URL")
        .or_else(|_| std::env::var("DBPROXY_REDIS_URL"))
        .unwrap();
    let config = || TieredSnapshotStoreConfig {
        cache_operation_timeout: Duration::from_millis(40),
        ..Default::default()
    };
    let mut writer = TieredSnapshotStore::connect_with_config(
        &pg,
        &redis_url,
        config(),
        Arc::new(StorageMetrics::default()),
    )
    .await
    .unwrap();
    let reader = TieredSnapshotStore::connect_with_config(
        &pg,
        &redis_url,
        config(),
        Arc::new(StorageMetrics::default()),
    )
    .await
    .unwrap();
    let record = RecordKey::new("ack-old-cache-regression", test_suffix()).unwrap();
    writer
        .save(SnapshotWrite {
            request_id: format!("seed:{}", record.key),
            record: record.clone(),
            schema: "regression".into(),
            schema_version: 1,
            payload: vec![1],
            expected_revision: Some(Revision::ZERO),
            updated_at_unix_ms: 1,
        })
        .await
        .unwrap();
    let before = reader.load(&record).await.unwrap().unwrap();
    let mut admin = redis::Client::open(redis_url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let _: () = redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(10000)
        .arg("WRITE")
        .query_async(&mut admin)
        .await
        .unwrap();
    // 在恢复依赖前捕获所有Result；外层超时和Redis自动恢复限制异常退出的影响。
    let observed = tokio::time::timeout(Duration::from_secs(2), async {
        let ack = writer
            .apply(TransactionalWrite {
                operation_id: format!("commit:{}", record.key),
                record: record.clone(),
                schema: "regression".into(),
                schema_version: 1,
                payload: vec![2],
                expected_revision: before.revision,
                result: vec![2],
                updated_at_unix_ms: 2,
            })
            .await?;
        let snapshot = reader.load(&record).await?;
        Ok::<_, StorageError>((ack, snapshot))
    })
    .await;
    let unpause: redis::RedisResult<()> = redis::cmd("CLIENT")
        .arg("UNPAUSE")
        .query_async(&mut admin)
        .await;
    unpause.unwrap();
    let (ack, snapshot) = observed
        .expect("bounded regression timed out")
        .expect("regression request failed");
    let revision = match ack {
        TransactionalWriteOutcome::Applied { new_revision, .. }
        | TransactionalWriteOutcome::Duplicate { new_revision, .. } => new_revision,
    };
    let snapshot = snapshot.expect("acknowledged record missing");
    assert_eq!(
        snapshot.revision, revision,
        "successful ACK followed by stale cache read"
    );
    assert_eq!(snapshot.payload, vec![2]);
}

#[tokio::test]
#[ignore = "需要独立 PostgreSQL/Redis；会暂停缓存写入，必须串行运行"]
async fn cache_write_timeout_preserves_committed_batch_and_durable_repair() {
    let pg_url = std::env::var("DBPROXY_POSTGRES_URL").unwrap();
    let redis_url = std::env::var("DBPROXY_CACHE_REDIS_URL")
        .or_else(|_| std::env::var("DBPROXY_REDIS_URL"))
        .unwrap();
    let metrics = Arc::new(StorageMetrics::default());
    let mut store = TieredSnapshotStore::connect_with_config(
        &pg_url,
        &redis_url,
        TieredSnapshotStoreConfig {
            cache_operation_timeout: Duration::from_millis(40),
            ..Default::default()
        },
        metrics.clone(),
    )
    .await
    .unwrap();
    let postgres = PostgresSnapshotStore::connect(&pg_url).await.unwrap();
    let cache = RedisSnapshotCache::connect(&redis_url).await.unwrap();
    let (sql, driver) = tokio_postgres::connect(&pg_url, tokio_postgres::NoTls)
        .await
        .unwrap();
    let driver = tokio::spawn(async move {
        let _ = driver.await;
    });
    let mut admin = redis::Client::open(redis_url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let namespace = format!("cache-budget-{}", test_suffix());
    let requests: Vec<_> = (0..2)
        .map(|i| SnapshotWrite {
            request_id: format!("{namespace}-{i}"),
            record: RecordKey::new(&namespace, i.to_string()).unwrap(),
            schema: "budget.v1".into(),
            schema_version: 1,
            payload: vec![i as u8],
            expected_revision: Some(Revision::ZERO),
            updated_at_unix_ms: 1,
        })
        .collect();
    let _: () = redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(10_000)
        .arg("WRITE")
        .query_async(&mut admin)
        .await
        .unwrap();
    let saved =
        tokio::time::timeout(Duration::from_secs(1), store.save_batch(requests.clone())).await;
    // 先恢复 Redis 再断言；即便旧实现耗尽外层预算，也不遗留人为暂停。
    // Unpause before assertions, including when the old implementation hits the test deadline.
    let unpause: redis::RedisResult<()> = redis::cmd("CLIENT")
        .arg("UNPAUSE")
        .query_async(&mut admin)
        .await;
    unpause.unwrap();
    let saved = saved
        .expect("cache must not consume the 2-second PG fallback budget")
        .unwrap();
    assert!(saved.iter().all(|r| matches!(
        r,
        Ok(SnapshotWriteOutcome::Applied {
            revision: Revision(1)
        })
    )));
    assert_eq!(metrics.snapshot().cache_write_errors, 1);
    let pending: i64 = sql
        .query_one(
            "SELECT count(*) FROM dbproxy_cache_repairs WHERE namespace=$1 AND target_revision=1",
            &[&namespace],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(pending, 2, "timeout must not ACK durable repair rows");
    for request in &requests {
        let durable = postgres.load(&request.record).await.unwrap().unwrap();
        assert_eq!(durable.revision, Revision(1));
        assert_eq!(durable.payload, request.payload);
        let repaired = store.repair_cache(&request.record).await.unwrap().unwrap();
        assert!(
            store
                .cache_repair_queue()
                .acknowledge_cached(&request.record, repaired)
                .await
                .unwrap()
        );
        assert_eq!(
            cache.get(&request.record).await.unwrap().unwrap().payload,
            request.payload
        );
    }
    let duplicate = store.save_batch(requests).await.unwrap();
    assert!(duplicate.iter().all(|r| matches!(
        r,
        Ok(SnapshotWriteOutcome::Duplicate {
            revision: Revision(1)
        })
    )));
    driver.abort();
}

#[tokio::test]
#[ignore = "需要独立 PostgreSQL；使用 --ignored 显式运行"]
async fn generic_commit_preserves_atomic_effects_and_immutable_facts() {
    use tiangz_dbproxy_core::{AppendRecord, CommitEffects};
    let url = std::env::var("DBPROXY_POSTGRES_URL").unwrap();
    let mut store = PostgresSnapshotStore::connect(&url).await.unwrap();
    let (sql, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(async move {
        connection.await.unwrap();
    });
    let id = format!("generic-{}", test_suffix());
    let write = TransactionalRecordWrite {
        record: RecordKey::new("document", &id).unwrap(),
        schema: "document".into(),
        schema_version: 1,
        expected_revision: Revision::ZERO,
        payload: b"state".to_vec(),
        updated_at_unix_ms: 1,
    };
    let request = MultiRecordTransactionalWrite {
        operation_id: id.clone(),
        writes: vec![write],
        result: b"ok".to_vec(),
    };
    let effects = CommitEffects {
        appends: vec![AppendRecord {
            record: RecordKey::new("audit", &id).unwrap(),
            schema: "fact".into(),
            schema_version: 1,
            payload: b"fact".to_vec(),
            occurred_at_unix_ms: 1,
        }],
        outbox_events: vec![OutboxEvent {
            event_id: id.clone(),
            topic: "document.changed".into(),
            partition_key: id.clone(),
            payload: b"event".to_vec(),
            occurred_at_unix_ms: 1,
        }],
    };
    let mut stale = request.clone();
    stale.writes[0].expected_revision = Revision(10);
    assert!(store.commit_records(stale, effects.clone()).await.is_err());
    assert!(
        store
            .load(&request.writes[0].record)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        store
            .commit_records(request.clone(), effects.clone())
            .await
            .unwrap(),
        MultiRecordTransactionalWriteOutcome::Applied { .. }
    ));
    assert!(matches!(
        store
            .commit_records(request.clone(), effects.clone())
            .await
            .unwrap(),
        MultiRecordTransactionalWriteOutcome::Duplicate { .. }
    ));
    assert!(store.apply_multi(request.clone()).await.is_err());
    let row = sql
        .query_one(
            "SELECT trade_id, payload FROM dbproxy_outbox WHERE event_id=$1",
            &[&id],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, Option<String>>(0), None);
    assert_eq!(row.get::<_, Vec<u8>>(1), b"event");
    assert!(sql.execute("UPDATE dbproxy_append_records SET payload=$1 WHERE namespace='audit' AND record_key=$2", &[&b"tampered".to_vec(), &id]).await.is_err());
    assert!(
        sql.execute(
            "DELETE FROM dbproxy_append_records WHERE namespace='audit' AND record_key=$1",
            &[&id]
        )
        .await
        .is_err()
    );
    let mut next = request.clone();
    next.operation_id.push_str("-next");
    next.writes[0].expected_revision = Revision(1);
    next.writes[0].payload = b"wrong".to_vec();
    assert!(
        store
            .commit_records(next.clone(), effects.clone())
            .await
            .is_err()
    );
    assert!(
        store
            .commit_records(
                next,
                CommitEffects {
                    appends: vec![],
                    outbox_events: effects.outbox_events
                }
            )
            .await
            .is_err()
    );
    assert_eq!(
        store
            .load(&request.writes[0].record)
            .await
            .unwrap()
            .unwrap()
            .payload,
        b"state"
    );
    assert!(
        store
            .load_multi_receipt(&format!("{id}-next"), &[request.writes[0].record.clone()])
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
#[ignore = "需要本机 PostgreSQL；使用 --ignored 显式运行"]
async fn postgres_snapshot_table_uses_32_hash_partitions() {
    let postgres_url = std::env::var("DBPROXY_POSTGRES_URL")
        .expect("DBPROXY_POSTGRES_URL must be set for the integration test");
    let mut store = PostgresSnapshotStore::connect(&postgres_url)
        .await
        .expect("PostgreSQL and the partitioned snapshot schema must be available");
    let (sql, connection) = tokio_postgres::connect(&postgres_url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            panic!("partition test PostgreSQL connection failed: {error}");
        }
    });

    let parent = sql
        .query_one(
            "SELECT relkind::TEXT, pg_get_partkeydef(oid) FROM pg_class WHERE oid = 'dbproxy_snapshots'::regclass",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(parent.get::<_, String>(0), "p");
    assert_eq!(parent.get::<_, String>(1), "HASH (namespace, record_key)");
    let applied_migrations = sql
        .query(
            "SELECT version, name FROM dbproxy_schema_migrations ORDER BY version",
            &[],
        )
        .await
        .unwrap()
        .into_iter()
        .map(|row| (row.get::<_, i32>(0), row.get::<_, String>(1)))
        .collect::<Vec<_>>();
    assert_eq!(
        applied_migrations,
        vec![
            (1, "snapshot".to_string()),
            (2, "transactional".to_string()),
            (3, "multi-transactional".to_string()),
            (4, "cache-repair".to_string()),
            (5, "trade-outbox".to_string()),
            (6, "operation-registry".to_string()),
            (7, "hardening".to_string()),
            (8, "generic-commit".to_string()),
            (9, "outbox-relay".to_string()),
            (10, "cache-repair-leases".to_string()),
            (11, "outbox-index-cleanup".to_string()),
            (12, "queued-fence".to_string()),
            (13, "query-indexes".to_string()),
            (14, "cache-repair-claim-indexes".to_string()),
            (15, "receipt-retention".to_string()),
            (16, "operation-retirement".to_string()),
            (17, "retired-operation-purge".to_string()),
            (18, "producer-watermarks".to_string()),
            (19, "immutable-fact-archive".to_string()),
            (20, "lease-authority".to_string()),
        ]
    );

    let indexes = sql.query_one("SELECT to_regclass('dbproxy_outbox_partition_order') IS NULL, to_regclass('dbproxy_outbox_order') IS NOT NULL", &[]).await.unwrap();
    assert!(
        indexes.get::<_, bool>(0),
        "obsolete topic ordering index must be removed"
    );
    assert!(
        indexes.get::<_, bool>(1),
        "unpublished ordering-group index must remain"
    );
    let children = sql
        .query(
            r#"
SELECT child.relname, pg_get_expr(child.relpartbound, child.oid)
FROM pg_inherits AS inheritance
JOIN pg_class AS child ON child.oid = inheritance.inhrelid
WHERE inheritance.inhparent = 'dbproxy_snapshots'::regclass
"#,
            &[],
        )
        .await
        .unwrap()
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
    assert_eq!(children, expected);

    let namespace = format!("partition-integration-{}", test_suffix());
    for index in 0..64 {
        let request = SnapshotWrite {
            request_id: format!("partition-write-{namespace}-{index}"),
            record: RecordKey::new(&namespace, format!("record-{index}")).unwrap(),
            schema: "integration.partitioned-snapshot".to_string(),
            schema_version: 1,
            payload: vec![u8::try_from(index).unwrap()],
            expected_revision: Some(Revision::ZERO),
            updated_at_unix_ms: u64::try_from(index).unwrap() + 1,
        };
        assert_eq!(
            store.save(request).await.unwrap(),
            SnapshotWriteOutcome::Applied {
                revision: Revision(1)
            }
        );
    }
    let used_partitions = sql
        .query(
            r#"
SELECT DISTINCT child.relname
FROM dbproxy_snapshots AS snapshot
JOIN pg_class AS child ON child.oid = snapshot.tableoid
WHERE snapshot.namespace = $1
"#,
            &[&namespace],
        )
        .await
        .unwrap();
    assert!(
        used_partitions.len() > 1,
        "test snapshots must be routed into multiple physical partitions"
    );
    assert!(used_partitions.iter().all(|row| {
        let name: String = row.get(0);
        name.starts_with("dbproxy_snapshots_p")
    }));

    sql.execute(
        "DELETE FROM dbproxy_cache_repairs WHERE namespace = $1",
        &[&namespace],
    )
    .await
    .unwrap();
    sql.execute(
        "DELETE FROM dbproxy_idempotency WHERE namespace = $1",
        &[&namespace],
    )
    .await
    .unwrap();
    sql.execute(
        "DELETE FROM dbproxy_snapshots WHERE namespace = $1",
        &[&namespace],
    )
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "需要本机 Redis；使用 --ignored 显式运行"]
async fn redis_backlog_stats_report_depth_and_oldest_age() {
    let redis_url = std::env::var("DBPROXY_REDIS_URL")
        .expect("DBPROXY_REDIS_URL must be set for the integration test");
    let backlog = RedisSnapshotBacklog::connect(&redis_url).await.unwrap();
    let request = SnapshotWrite {
        request_id: format!("stats-{}", test_suffix()),
        record: RecordKey::new("backlog-stats", test_suffix()).unwrap(),
        schema: "integration.snapshot".to_string(),
        schema_version: 1,
        payload: b"stats".to_vec(),
        expected_revision: None,
        updated_at_unix_ms: 1,
    };
    backlog.enqueue(request).await.unwrap();
    let queued = backlog.stats().await.unwrap();
    assert!(queued.pending >= 1);
    assert!(queued.oldest_pending_age_ms.is_some());

    let lease = backlog.claim(5_000).await.unwrap().unwrap();
    let processing = backlog.stats().await.unwrap();
    assert!(processing.processing >= 1);
    assert_eq!(
        backlog.ack(&lease).await.unwrap(),
        SnapshotBacklogAck::Removed
    );
}

#[tokio::test]
#[ignore = "需要本机 PostgreSQL 和 Redis；使用 --ignored 显式运行"]
async fn postgres_and_redis_preserve_snapshot_semantics() {
    let postgres_url = std::env::var("DBPROXY_POSTGRES_URL")
        .expect("DBPROXY_POSTGRES_URL must be set for the integration test");
    let redis_url = std::env::var("DBPROXY_REDIS_URL")
        .expect("DBPROXY_REDIS_URL must be set for the integration test");
    let mut store = TieredSnapshotStore::connect(&postgres_url, &redis_url)
        .await
        .expect("PostgreSQL and Redis must be available");

    let key = RecordKey::new("integration", test_suffix()).unwrap();
    let first = SnapshotWrite {
        request_id: format!("first-{}", test_suffix()),
        record: key.clone(),
        schema: "integration.snapshot".to_string(),
        schema_version: 1,
        payload: b"v1".to_vec(),
        expected_revision: Some(Revision::ZERO),
        updated_at_unix_ms: 1,
    };

    assert_eq!(
        store.save(first.clone()).await.unwrap(),
        SnapshotWriteOutcome::Applied {
            revision: Revision(1)
        }
    );
    assert_eq!(
        store.save(first.clone()).await.unwrap(),
        SnapshotWriteOutcome::Duplicate {
            revision: Revision(1)
        }
    );
    assert_eq!(store.load(&key).await.unwrap().unwrap().payload, b"v1");

    let missing = RecordKey::new("integration", format!("missing-{}", test_suffix())).unwrap();
    let cache = RedisSnapshotCache::connect(&redis_url).await.unwrap();
    cache.delete(&key).await.unwrap();
    let loaded = store
        .load_cached_multi(&[missing.clone(), key.clone()])
        .await
        .unwrap();
    assert_eq!(loaded.len(), 2);
    assert!(
        loaded[0].is_none(),
        "missing records must preserve their slot"
    );
    assert_eq!(loaded[1].as_ref().unwrap().record, key);
    assert_eq!(loaded[1].as_ref().unwrap().payload, b"v1");
    assert!(
        cache.get(&key).await.unwrap().is_some(),
        "PostgreSQL batch fallback must warm Redis"
    );

    let mut changed_request = first.clone();
    changed_request.payload = b"tampered-retry".to_vec();
    assert!(matches!(
        store.save(changed_request).await,
        Err(StorageError::Core(StoreError::IdempotencyConflict { .. }))
    ));
    let mut changed_timestamp = first.clone();
    changed_timestamp.updated_at_unix_ms = 999;
    assert!(matches!(
        store.save(changed_timestamp).await,
        Err(StorageError::Core(StoreError::IdempotencyConflict { .. }))
    ));

    let stale = SnapshotWrite {
        request_id: format!("stale-{}", test_suffix()),
        record: key.clone(),
        schema: "integration.snapshot".to_string(),
        schema_version: 1,
        payload: b"stale".to_vec(),
        expected_revision: Some(Revision::ZERO),
        updated_at_unix_ms: 2,
    };
    assert!(matches!(
        store.save(stale).await,
        Err(StorageError::Core(StoreError::RevisionConflict {
            actual: Revision(1),
            ..
        }))
    ));

    let cached = RedisSnapshotCache::connect(&redis_url)
        .await
        .unwrap()
        .get(&key)
        .await
        .unwrap()
        .expect("successful durable write must warm Redis");
    assert_eq!(cached.revision, Revision(1));
    assert_eq!(cached.payload, b"v1");

    let newer = SnapshotEnvelope {
        record: key.clone(),
        schema: "integration.snapshot".to_string(),
        schema_version: 1,
        revision: Revision(2),
        payload: b"newer-cache-value".to_vec(),
        updated_at_unix_ms: 3,
    };
    let older = SnapshotEnvelope {
        revision: Revision(1),
        payload: b"older-cache-value".to_vec(),
        ..newer.clone()
    };
    cache.put(&newer).await.unwrap();
    cache.put(&older).await.unwrap();
    let guarded = cache
        .get(&key)
        .await
        .unwrap()
        .expect("revision-aware cache entry must remain present");
    assert_eq!(guarded.revision, Revision(2));
    assert_eq!(guarded.payload, b"newer-cache-value");
    cache.delete(&key).await.unwrap();
    cache.put(&older).await.unwrap();
    let reset = cache
        .get(&key)
        .await
        .unwrap()
        .expect("deleting a cache entry must also clear its revision guard");
    assert_eq!(reset.revision, Revision(1));
    assert_eq!(reset.payload, b"older-cache-value");
}

#[tokio::test]
#[ignore = "需要本机 PostgreSQL 和 Redis；使用 --ignored 显式运行"]
async fn batch_save_preserves_partial_results_and_batches_cache_updates() {
    let postgres_url = std::env::var("DBPROXY_POSTGRES_URL")
        .expect("DBPROXY_POSTGRES_URL must be set for the integration test");
    let redis_url = std::env::var("DBPROXY_REDIS_URL")
        .expect("DBPROXY_REDIS_URL must be set for the integration test");
    let suffix = test_suffix();
    let records = (0..4)
        .map(|index| {
            RecordKey::new(format!("batch-integration-{suffix}"), index.to_string()).unwrap()
        })
        .collect::<Vec<_>>();
    let requests = records
        .iter()
        .enumerate()
        .map(|(index, record)| SnapshotWrite {
            request_id: format!("batch-request-{suffix}-{index}"),
            record: record.clone(),
            schema: "batch.snapshot".to_string(),
            schema_version: 1,
            payload: format!("payload-{index}").into_bytes(),
            expected_revision: Some(if index == 3 {
                Revision(9)
            } else {
                Revision::ZERO
            }),
            updated_at_unix_ms: 1,
        })
        .collect::<Vec<_>>();

    let mut store = TieredSnapshotStore::connect(&postgres_url, &redis_url)
        .await
        .unwrap();
    let outcomes = store.save_batch(requests.clone()).await.unwrap();
    assert_eq!(outcomes.len(), requests.len());
    for outcome in outcomes.iter().take(3) {
        assert_eq!(
            outcome.as_ref().unwrap(),
            &SnapshotWriteOutcome::Applied {
                revision: Revision(1)
            }
        );
    }
    assert!(matches!(
        &outcomes[3],
        Err(StorageError::Core(StoreError::RevisionConflict {
            expected: Some(Revision(9)),
            actual: Revision::ZERO,
            ..
        }))
    ));

    let cache = RedisSnapshotCache::connect(&redis_url).await.unwrap();
    for (index, record) in records.iter().take(3).enumerate() {
        let cached = cache.get(record).await.unwrap().unwrap();
        assert_eq!(cached.revision, Revision(1));
        assert_eq!(cached.payload, format!("payload-{index}").into_bytes());
    }

    // Existing rows with a matching non-zero expected revision must take the UPDATE branch.
    // This guards against filtering the INSERT source before PostgreSQL can reach ON CONFLICT.
    let updates = requests
        .iter()
        .take(3)
        .enumerate()
        .map(|(index, request)| SnapshotWrite {
            request_id: format!("batch-update-{suffix}-{index}"),
            payload: format!("updated-{index}").into_bytes(),
            expected_revision: Some(Revision(1)),
            updated_at_unix_ms: 2,
            ..request.clone()
        })
        .collect::<Vec<_>>();
    let update_outcomes = store.save_batch(updates).await.unwrap();
    assert_eq!(update_outcomes.len(), 3);
    for (index, outcome) in update_outcomes.iter().enumerate() {
        assert_eq!(
            outcome.as_ref().unwrap(),
            &SnapshotWriteOutcome::Applied {
                revision: Revision(2)
            }
        );
        let cached = cache.get(&records[index]).await.unwrap().unwrap();
        assert_eq!(cached.revision, Revision(2));
        assert_eq!(cached.payload, format!("updated-{index}").into_bytes());
    }

    // The failed entry's provisional idempotency claim must not survive the shared transaction.
    let mut retry = requests[3].clone();
    retry.expected_revision = Some(Revision::ZERO);
    assert_eq!(
        store.save(retry).await.unwrap(),
        SnapshotWriteOutcome::Applied {
            revision: Revision(1)
        }
    );
}

fn queued_write(record: &RecordKey, request_id: &str, payload: &[u8]) -> SnapshotWrite {
    SnapshotWrite {
        request_id: request_id.to_string(),
        record: record.clone(),
        schema: "queued.fence".to_string(),
        schema_version: 1,
        payload: payload.to_vec(),
        expected_revision: None,
        updated_at_unix_ms: 1,
    }
}

async fn stored_payload(store: &PostgresSnapshotStore, record: &RecordKey) -> Vec<u8> {
    store.load(record).await.unwrap().unwrap().payload
}

/// 防护序号：只有更大的序号能覆盖；迟到的旧值、升级前的旧条目（序号0）都不写入。
/// Fence sequences: only a larger sequence overwrites; late older values and legacy entries (sequence 0) do not.
#[tokio::test]
#[ignore = "需要本机 PostgreSQL；使用 --ignored 显式运行"]
async fn queued_flush_fence_keeps_the_newest_sequence() {
    let url = std::env::var("DBPROXY_POSTGRES_URL").unwrap();
    let mut store = PostgresSnapshotStore::connect(&url).await.unwrap();
    let writer = store.clone();
    let suffix = test_suffix();
    let record = RecordKey::new(format!("queued-fence-{suffix}"), "1").unwrap();
    let save = |request: SnapshotWrite, sequence: u64| {
        let mut store = writer.clone();
        async move {
            store
                .save_queued_batch(&[request], &[sequence])
                .await
                .unwrap()
                .pop()
                .unwrap()
                .unwrap()
        }
    };
    let newer = queued_write(&record, &format!("{suffix}-newer"), b"newer");
    assert_eq!(
        save(newer, 20).await,
        SnapshotWriteOutcome::Applied {
            revision: Revision(1)
        }
    );
    let late = queued_write(&record, &format!("{suffix}-late"), b"late");
    assert_eq!(
        save(late.clone(), 10).await,
        SnapshotWriteOutcome::Duplicate {
            revision: Revision(1)
        }
    );
    assert_eq!(
        save(late, 10).await,
        SnapshotWriteOutcome::Duplicate {
            revision: Revision(1)
        }
    );
    let legacy = queued_write(&record, &format!("{suffix}-legacy"), b"legacy");
    assert_eq!(
        save(legacy, 0).await,
        SnapshotWriteOutcome::Duplicate {
            revision: Revision(1)
        }
    );
    assert_eq!(stored_payload(&store, &record).await, b"newer");
    let newest = queued_write(&record, &format!("{suffix}-newest"), b"newest");
    assert_eq!(
        save(newest, 30).await,
        SnapshotWriteOutcome::Applied {
            revision: Revision(2)
        }
    );
    assert_eq!(stored_payload(&store, &record).await, b"newest");

    // 普通无条件写入的行没有序号，第一次排队写照常覆盖。 / A row from a plain blind write has no sequence and accepts one.
    let plain = RecordKey::new(format!("queued-fence-{suffix}"), "plain").unwrap();
    store
        .save(queued_write(&plain, &format!("{suffix}-plain"), b"plain"))
        .await
        .unwrap();
    let fenced = queued_write(&plain, &format!("{suffix}-fenced"), b"fenced");
    assert_eq!(
        save(fenced, 5).await,
        SnapshotWriteOutcome::Applied {
            revision: Revision(2)
        }
    );
    assert_eq!(stored_payload(&store, &plain).await, b"fenced");
    let conditional = SnapshotWrite {
        expected_revision: Some(Revision(2)),
        ..queued_write(&plain, &format!("{suffix}-conditional"), b"conditional")
    };
    assert!(matches!(
        store
            .save_queued_batch(&[conditional], &[40])
            .await
            .unwrap()
            .pop()
            .unwrap(),
        Err(StorageError::Core(
            StoreError::QueuedSnapshotRequiresUnconditionalWrite { .. }
        ))
    ));
}

/// 落库任务的租约过期、记录被另一个任务领取落库后，原任务的旧值才到PG：必须被防护序号拒绝。
/// A worker whose lease expired writes its older value only after another worker flushed the newer one: the fence
/// sequence must reject it.
#[tokio::test]
#[ignore = "需要本机 PostgreSQL 与 Redis；使用 --ignored --test-threads=1 显式运行"]
async fn a_worker_writing_after_its_lease_expired_cannot_overwrite_newer_data() {
    let pg = std::env::var("DBPROXY_POSTGRES_URL").unwrap();
    let redis_url = std::env::var("DBPROXY_REDIS_URL")
        .expect("DBPROXY_REDIS_URL must be set for the integration test");
    let mut store = PostgresSnapshotStore::connect(&pg).await.unwrap();
    let slow_worker = RedisSnapshotBacklog::connect(&redis_url).await.unwrap();
    let other_worker = RedisSnapshotBacklog::connect(&redis_url).await.unwrap();
    let suffix = test_suffix();
    let record = RecordKey::new(format!("queued-stale-{suffix}"), "1").unwrap();
    async fn claim_own(
        backlog: &RedisSnapshotBacklog,
        record: &RecordKey,
        lease_ms: u64,
    ) -> Option<tiangz_dbproxy_storage::SnapshotBacklogLease> {
        let mut own = None;
        for lease in backlog.claim_multi(lease_ms, 1_024).await.unwrap() {
            if &lease.request.record == record {
                own = Some(lease);
            } else {
                backlog
                    .release_multi(std::slice::from_ref(&lease))
                    .await
                    .unwrap();
            }
        }
        own
    }

    slow_worker
        .enqueue(queued_write(&record, &format!("{suffix}-old"), b"old"))
        .await
        .unwrap();
    // 1毫秒租约：随后的“卡顿”必然超过租约。 / A 1 ms lease: the following stall always outlives it.
    let stale = claim_own(&slow_worker, &record, 1)
        .await
        .expect("slow worker claim");
    tokio::time::sleep(Duration::from_millis(50)).await;
    slow_worker
        .enqueue(queued_write(&record, &format!("{suffix}-new"), b"new"))
        .await
        .unwrap();
    let newer = claim_own(&other_worker, &record, 30_000)
        .await
        .expect("the expired lease is reclaimed and the newer payload claimed");
    assert_eq!(newer.request.payload, b"new");
    assert!(newer.fence_sequence.unwrap() > stale.fence_sequence.unwrap());

    let flush = |lease: &tiangz_dbproxy_storage::SnapshotBacklogLease| {
        (
            vec![lease.request.clone()],
            vec![lease.fence_sequence.unwrap()],
        )
    };
    let (requests, sequences) = flush(&newer);
    assert!(matches!(
        store
            .save_queued_batch(&requests, &sequences)
            .await
            .unwrap()[0],
        Ok(SnapshotWriteOutcome::Applied { .. })
    ));
    let (requests, sequences) = flush(&stale);
    assert!(matches!(
        store
            .save_queued_batch(&requests, &sequences)
            .await
            .unwrap()[0],
        Ok(SnapshotWriteOutcome::Duplicate { .. })
    ));
    assert_eq!(stored_payload(&store, &record).await, b"new");
    assert_eq!(
        other_worker.ack(&newer).await.unwrap(),
        SnapshotBacklogAck::Removed
    );
    assert_eq!(
        slow_worker.ack(&stale).await.unwrap(),
        SnapshotBacklogAck::LeaseLost
    );
}

// 本组Redis积压用例会领取并释放库中全部待处理条目，请用 --test-threads=1 串行运行。
// These Redis backlog tests claim and release every pending entry; run them with --test-threads=1.
/// 正在落库的记录又被入队时，其他worker不得并发领取；否则旧值可能后到PG覆盖新值。
/// A record re-enqueued while being flushed must not be claimed by another worker, or an older value could land last.
#[tokio::test]
#[ignore = "需要本机 Redis；使用 --ignored 显式运行"]
async fn redis_backlog_never_claims_a_record_under_a_live_lease() {
    let redis_url = std::env::var("DBPROXY_REDIS_URL")
        .expect("DBPROXY_REDIS_URL must be set for the integration test");
    let first_worker = RedisSnapshotBacklog::connect(&redis_url).await.unwrap();
    let second_worker = RedisSnapshotBacklog::connect(&redis_url).await.unwrap();
    let suffix = test_suffix();
    let record = RecordKey::new(format!("backlog-lease-{suffix}"), "1").unwrap();
    let write = |payload: u8| SnapshotWrite {
        request_id: format!("backlog-lease-{suffix}-{payload}"),
        record: record.clone(),
        schema: "backlog.lease".to_string(),
        schema_version: 1,
        payload: vec![payload],
        expected_revision: None,
        updated_at_unix_ms: u64::from(payload),
    };
    async fn claim_own(
        backlog: &RedisSnapshotBacklog,
        record: &RecordKey,
    ) -> Option<tiangz_dbproxy_storage::SnapshotBacklogLease> {
        let mut own = None;
        for lease in backlog.claim_multi(30_000, 1_024).await.unwrap() {
            if &lease.request.record == record {
                own = Some(lease);
            } else {
                backlog
                    .release_multi(std::slice::from_ref(&lease))
                    .await
                    .unwrap();
            }
        }
        own
    }
    first_worker.enqueue(write(1)).await.unwrap();
    let stale = claim_own(&first_worker, &record)
        .await
        .expect("first claim");
    assert_eq!(stale.request.payload, [1]);
    first_worker.enqueue(write(2)).await.unwrap();
    assert!(
        claim_own(&second_worker, &record).await.is_none(),
        "a record under a live lease must not be claimed twice"
    );
    assert_eq!(
        first_worker.ack(&stale).await.unwrap(),
        SnapshotBacklogAck::Superseded
    );
    let newer = claim_own(&second_worker, &record)
        .await
        .expect("newer payload re-queued");
    assert_eq!(newer.request.payload, [2]);
    assert_eq!(
        second_worker.ack(&newer).await.unwrap(),
        SnapshotBacklogAck::Removed
    );
}

/// 内存确认档位只少等AOF落盘，入队内容与领取语义不变。
/// The memory acknowledgement level only skips the AOF wait; queued content and claim semantics are unchanged.
#[tokio::test]
#[ignore = "需要本机 Redis；使用 --ignored 显式运行"]
async fn redis_backlog_memory_ack_keeps_queue_semantics() {
    let redis_url = std::env::var("DBPROXY_REDIS_URL")
        .expect("DBPROXY_REDIS_URL must be set for the integration test");
    let backlog = RedisSnapshotBacklog::connect_with_config(
        &redis_url,
        EnqueueBatchConfig {
            ack: EnqueueAck::Memory,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let suffix = test_suffix();
    let record = RecordKey::new(format!("backlog-memory-{suffix}"), "1").unwrap();
    let write = |payload: &[u8]| SnapshotWrite {
        request_id: format!("backlog-memory-{suffix}-{}", payload[0]),
        record: record.clone(),
        schema: "backlog.memory".to_string(),
        schema_version: 1,
        payload: payload.to_vec(),
        expected_revision: None,
        updated_at_unix_ms: 1,
    };
    backlog.enqueue(write(b"a")).await.unwrap();
    backlog.enqueue(write(b"b")).await.unwrap();
    let mut claimed = None;
    for lease in backlog.claim_multi(30_000, 1_024).await.unwrap() {
        if lease.request.record == record {
            claimed = Some(lease);
        } else {
            backlog
                .release_multi(std::slice::from_ref(&lease))
                .await
                .unwrap();
        }
    }
    let lease = claimed.expect("memory-acknowledged enqueue must be claimable");
    assert_eq!(lease.request.payload, b"b");
    assert_eq!(
        backlog.ack(&lease).await.unwrap(),
        SnapshotBacklogAck::Removed
    );
}

#[tokio::test]
#[ignore = "需要本机 Redis；使用 --ignored 显式运行"]
async fn redis_backlog_claim_ack_and_release_support_batches() {
    let redis_url = std::env::var("DBPROXY_REDIS_URL")
        .expect("DBPROXY_REDIS_URL must be set for the integration test");
    let backlog = RedisSnapshotBacklog::connect(&redis_url).await.unwrap();
    let suffix = test_suffix();
    let writes = (0..3)
        .map(|index| SnapshotWrite {
            request_id: format!("backlog-batch-request-{suffix}-{index}"),
            record: RecordKey::new(format!("backlog-batch-{suffix}"), index.to_string()).unwrap(),
            schema: "backlog.batch".to_string(),
            schema_version: 1,
            payload: vec![index],
            expected_revision: None,
            updated_at_unix_ms: 1,
        })
        .collect::<Vec<_>>();
    backlog.enqueue_multi(&writes).await.unwrap();
    let leases = backlog.claim_multi(30_000, writes.len()).await.unwrap();
    assert_eq!(leases.len(), writes.len());
    let released = backlog.release_multi(&leases[..1]).await.unwrap();
    assert_eq!(released, vec![true]);
    let acknowledged = backlog.ack_multi(&leases[1..]).await.unwrap();
    assert_eq!(acknowledged, vec![SnapshotBacklogAck::Removed; 2]);
    let reclaimed = backlog.claim_multi(30_000, 1).await.unwrap();
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(
        backlog.ack_multi(&reclaimed).await.unwrap(),
        vec![SnapshotBacklogAck::Removed]
    );
}

#[tokio::test]
#[ignore = "requires local PostgreSQL and Redis; run explicitly with --ignored"]
async fn distributed_fallback_lock_rechecks_cache_before_postgres() {
    let postgres_url = std::env::var("DBPROXY_POSTGRES_URL")
        .expect("DBPROXY_POSTGRES_URL must be set for the integration test");
    let redis_url = std::env::var("DBPROXY_REDIS_URL")
        .expect("DBPROXY_REDIS_URL must be set for the integration test");
    let metrics = Arc::new(StorageMetrics::default());
    let mut store = TieredSnapshotStore::connect_with_config(
        &postgres_url,
        &redis_url,
        TieredSnapshotStoreConfig {
            fallback: CacheFallbackConfig {
                max_concurrent: 1,
                timeout: Duration::from_secs(1),
            },
            lock: CacheFallbackLockConfig {
                lease: Duration::from_secs(1),
                wait: Duration::from_millis(500),
                poll_interval: Duration::from_millis(10),
            },
            ..TieredSnapshotStoreConfig::default()
        },
        Arc::clone(&metrics),
    )
    .await
    .expect("PostgreSQL and Redis must be available");

    let key = RecordKey::new("distributed-lock", test_suffix()).unwrap();
    let request = SnapshotWrite {
        request_id: format!("seed-{}", test_suffix()),
        record: key.clone(),
        schema: "integration.snapshot".to_string(),
        schema_version: 1,
        payload: b"durable".to_vec(),
        expected_revision: Some(Revision::ZERO),
        updated_at_unix_ms: 1,
    };
    assert_eq!(
        store.save(request).await.unwrap(),
        SnapshotWriteOutcome::Applied {
            revision: Revision(1)
        }
    );

    let cache = RedisSnapshotCache::connect(&redis_url).await.unwrap();
    cache.delete(&key).await.unwrap();
    let lock_key = format!("{}:fallback-lock", RedisSnapshotCache::cache_key(&key));
    let token = format!("test-holder-{}", test_suffix());
    let redis_client = redis::Client::open(redis_url.clone()).unwrap();
    let mut lock_connection = redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let acquired: Option<String> = redis::cmd("SET")
        .arg(&lock_key)
        .arg(&token)
        .arg("NX")
        .arg("PX")
        .arg(1_000)
        .query_async(&mut lock_connection)
        .await
        .unwrap();
    assert_eq!(acquired.as_deref(), Some("OK"));

    let cached = SnapshotEnvelope {
        record: key.clone(),
        schema: "integration.snapshot".to_string(),
        schema_version: 1,
        revision: Revision(1),
        payload: b"durable".to_vec(),
        updated_at_unix_ms: 1,
    };
    let encoded = bincode::serde::encode_to_vec(&cached, bincode::config::standard()).unwrap();
    let cache_key = RedisSnapshotCache::cache_key(&key);
    let filler = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let client = redis::Client::open(redis_url).unwrap();
        let mut connection = client.get_multiplexed_async_connection().await.unwrap();
        let _: String = redis::cmd("SET")
            .arg(cache_key)
            .arg(encoded)
            .query_async(&mut connection)
            .await
            .unwrap();
    });

    let loaded = tokio::time::timeout(Duration::from_secs(2), store.load_cached(&key))
        .await
        .expect("distributed lock wait must not hang")
        .unwrap()
        .expect("the filler must make the cache visible");
    filler.await.unwrap();
    assert_eq!(loaded.payload, b"durable");
    let snapshot = metrics.snapshot();
    assert!(snapshot.cache_fallback_lock_contention >= 1);
    assert_eq!(snapshot.cache_fallback_lock_timeouts, 0);
    assert_eq!(snapshot.postgres_fallbacks, 0);

    let _: i64 = redis::cmd("DEL")
        .arg(&lock_key)
        .query_async(&mut lock_connection)
        .await
        .unwrap();
    cache.delete(&key).await.unwrap();

    let loaded = store.load_cached(&key).await.unwrap().unwrap();
    assert_eq!(loaded.payload, b"durable");
    let snapshot = metrics.snapshot();
    assert!(snapshot.cache_fallback_lock_acquired >= 1);
    assert_eq!(snapshot.postgres_fallbacks, 1);
    let lock_exists: i64 = redis::cmd("EXISTS")
        .arg(&lock_key)
        .query_async(&mut lock_connection)
        .await
        .unwrap();
    assert_eq!(
        lock_exists, 0,
        "the owner must release its lock after warming cache"
    );
    cache.delete(&key).await.unwrap();
}

#[tokio::test]
#[ignore = "requires local PostgreSQL and Redis; run explicitly with --ignored"]
async fn cache_lifecycle_renews_serves_stale_and_negative_caches() {
    let postgres_url = std::env::var("DBPROXY_POSTGRES_URL")
        .expect("DBPROXY_POSTGRES_URL must be set for the integration test");
    let redis_url = std::env::var("DBPROXY_REDIS_URL")
        .expect("DBPROXY_REDIS_URL must be set for the integration test");
    let metrics = Arc::new(StorageMetrics::default());
    let cache_policy = SnapshotCacheConfig {
        ttl: Duration::from_millis(150),
        ttl_jitter: Duration::ZERO,
        negative_ttl: Duration::from_secs(1),
        stale_while_revalidate: Duration::from_secs(1),
        ..SnapshotCacheConfig::default()
    };
    let mut store = TieredSnapshotStore::connect_with_config(
        &postgres_url,
        &redis_url,
        TieredSnapshotStoreConfig {
            fallback: CacheFallbackConfig {
                max_concurrent: 2,
                timeout: Duration::from_secs(1),
            },
            lock: CacheFallbackLockConfig {
                lease: Duration::from_secs(2),
                wait: Duration::from_millis(250),
                poll_interval: Duration::from_millis(10),
            },
            cache: cache_policy,
            ..TieredSnapshotStoreConfig::default()
        },
        Arc::clone(&metrics),
    )
    .await
    .expect("PostgreSQL and Redis must be available");
    let cache = RedisSnapshotCache::connect_with_metrics_and_policy(
        &redis_url,
        Arc::new(StorageMetrics::default()),
        cache_policy,
    )
    .await
    .unwrap();
    let redis_client = redis::Client::open(redis_url).unwrap();
    let mut redis_connection = redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();

    let key = RecordKey::new("cache-lifecycle", test_suffix()).unwrap();
    store
        .save(SnapshotWrite {
            request_id: format!("lifecycle-seed-{}", test_suffix()),
            record: key.clone(),
            schema: "integration.snapshot".to_string(),
            schema_version: 1,
            payload: b"v1".to_vec(),
            expected_revision: Some(Revision::ZERO),
            updated_at_unix_ms: 1,
        })
        .await
        .unwrap();
    let freshness_key = format!("{}:fresh-until", RedisSnapshotCache::cache_key(&key));
    tokio::time::sleep(Duration::from_millis(90)).await;
    assert_eq!(store.repair_cache(&key).await.unwrap(), Some(Revision(1)));
    let renewed_ttl: i64 = redis::cmd("PTTL")
        .arg(&freshness_key)
        .query_async(&mut redis_connection)
        .await
        .unwrap();
    assert!(
        renewed_ttl > 70,
        "same-revision refresh must renew freshness TTL, got {renewed_ttl}ms"
    );

    tokio::time::sleep(Duration::from_millis(220)).await;
    let refreshes_before = metrics.snapshot().cache_refresh_completed;
    let stale = tokio::time::timeout(Duration::from_millis(500), store.load_cached(&key))
        .await
        .expect("stale reads must return without waiting for PostgreSQL")
        .unwrap()
        .unwrap();
    assert_eq!(stale.payload, b"v1");
    assert!(metrics.snapshot().cache_stale_hits >= 1);
    let refresh_deadline = Instant::now() + Duration::from_secs(2);
    while metrics.snapshot().cache_refresh_completed == refreshes_before {
        assert!(
            Instant::now() < refresh_deadline,
            "background stale refresh did not complete"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let freshness_exists: i64 = redis::cmd("EXISTS")
        .arg(&freshness_key)
        .query_async(&mut redis_connection)
        .await
        .unwrap();
    assert_eq!(
        freshness_exists, 1,
        "background refresh must restore freshness"
    );

    let missing = RecordKey::new("cache-lifecycle", format!("missing-{}", test_suffix())).unwrap();
    cache.delete(&missing).await.unwrap();
    let fallbacks_before = metrics.snapshot().postgres_fallbacks;
    assert!(store.load_cached(&missing).await.unwrap().is_none());
    let fallbacks_after_first = metrics.snapshot().postgres_fallbacks;
    assert_eq!(fallbacks_after_first, fallbacks_before + 1);
    assert!(store.load_cached(&missing).await.unwrap().is_none());
    assert!(
        store
            .load_cached_multi(std::slice::from_ref(&missing))
            .await
            .unwrap()[0]
            .is_none()
    );
    assert_eq!(
        metrics.snapshot().postgres_fallbacks,
        fallbacks_after_first,
        "negative cache hits must not query PostgreSQL again"
    );
    assert!(metrics.snapshot().cache_negative_hits >= 2);

    let negative_key = format!("{}:negative", RedisSnapshotCache::cache_key(&missing));
    let negative_exists: i64 = redis::cmd("EXISTS")
        .arg(&negative_key)
        .query_async(&mut redis_connection)
        .await
        .unwrap();
    assert_eq!(negative_exists, 1);
    store
        .save(SnapshotWrite {
            request_id: format!("negative-invalidate-{}", test_suffix()),
            record: missing.clone(),
            schema: "integration.snapshot".to_string(),
            schema_version: 1,
            payload: b"created".to_vec(),
            expected_revision: Some(Revision::ZERO),
            updated_at_unix_ms: 2,
        })
        .await
        .unwrap();
    let negative_exists: i64 = redis::cmd("EXISTS")
        .arg(&negative_key)
        .query_async(&mut redis_connection)
        .await
        .unwrap();
    assert_eq!(
        negative_exists, 0,
        "a committed write must clear negative cache"
    );
    assert_eq!(
        store.load_cached(&missing).await.unwrap().unwrap().payload,
        b"created"
    );

    cache.delete(&key).await.unwrap();
    cache.delete(&missing).await.unwrap();
}

#[tokio::test]
#[ignore = "需要本机 PostgreSQL 和 Redis；使用 --ignored 显式运行"]
async fn postgres_and_redis_preserve_transactional_semantics() {
    let postgres_url = std::env::var("DBPROXY_POSTGRES_URL")
        .expect("DBPROXY_POSTGRES_URL must be set for the integration test");
    let redis_url = std::env::var("DBPROXY_REDIS_URL")
        .expect("DBPROXY_REDIS_URL must be set for the integration test");
    let mut store = TieredSnapshotStore::connect(&postgres_url, &redis_url)
        .await
        .expect("PostgreSQL and Redis must be available");

    let key = RecordKey::new("transactional-integration", test_suffix()).unwrap();
    let first = TransactionalWrite {
        operation_id: format!("grant-{}", test_suffix()),
        record: key.clone(),
        schema: "player.wallet-inventory".to_string(),
        schema_version: 1,
        expected_revision: Revision::ZERO,
        payload: b"wallet=100;item=1001:51".to_vec(),
        result: b"granted_gold=100;granted_item=1".to_vec(),
        updated_at_unix_ms: 1,
    };

    assert_eq!(
        store.apply(first.clone()).await.unwrap(),
        TransactionalWriteOutcome::Applied {
            new_revision: Revision(1),
            result: b"granted_gold=100;granted_item=1".to_vec(),
        }
    );
    assert_eq!(
        store.apply(first.clone()).await.unwrap(),
        TransactionalWriteOutcome::Duplicate {
            new_revision: Revision(1),
            result: b"granted_gold=100;granted_item=1".to_vec(),
        }
    );
    let receipt = store
        .load_receipt(&first.operation_id, &key)
        .await
        .unwrap()
        .expect("committed transaction receipt must be durable");
    assert_eq!(receipt.new_revision, Revision(1));
    assert_eq!(receipt.result, b"granted_gold=100;granted_item=1");

    let mut tampered_retry = first.clone();
    tampered_retry.result = b"granted_gold=999".to_vec();
    assert!(matches!(
        store.apply(tampered_retry).await,
        Err(StorageError::Core(StoreError::OperationIdConflict { .. }))
    ));

    let stale = TransactionalWrite {
        operation_id: format!("stale-{}", test_suffix()),
        record: key.clone(),
        schema: "player.wallet-inventory".to_string(),
        schema_version: 1,
        expected_revision: Revision::ZERO,
        payload: b"stale".to_vec(),
        result: b"must-not-commit".to_vec(),
        updated_at_unix_ms: 2,
    };
    assert!(matches!(
        store.apply(stale).await,
        Err(StorageError::Core(StoreError::RevisionConflict {
            actual: Revision(1),
            ..
        }))
    ));

    let durable = store.load(&key).await.unwrap().unwrap();
    assert_eq!(durable.revision, Revision(1));
    assert_eq!(durable.payload, b"wallet=100;item=1001:51");
    let cached = RedisSnapshotCache::connect(&redis_url)
        .await
        .unwrap()
        .get(&key)
        .await
        .unwrap()
        .expect("successful transactional write must warm Redis");
    assert_eq!(cached.revision, Revision(1));
    assert_eq!(cached.payload, b"wallet=100;item=1001:51");

    assert_eq!(store.repair_cache(&key).await.unwrap(), Some(Revision(1)));
    let missing = RecordKey::new(
        "transactional-integration",
        format!("missing-{}", test_suffix()),
    )
    .unwrap();
    assert_eq!(store.repair_cache(&missing).await.unwrap(), None);
}

#[tokio::test]
#[ignore = "需要本机 PostgreSQL；使用 --ignored 显式运行"]
async fn single_and_multi_transaction_creation_share_one_atomic_revision_boundary() {
    let postgres_url = std::env::var("DBPROXY_POSTGRES_URL")
        .expect("DBPROXY_POSTGRES_URL must be set for the integration test");
    let record = RecordKey::new("cross-api-cas", test_suffix()).unwrap();
    let contenders = 8;
    let barrier = Arc::new(tokio::sync::Barrier::new(contenders + 1));
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..contenders {
        let postgres_url = postgres_url.clone();
        let record = record.clone();
        let barrier = Arc::clone(&barrier);
        tasks.spawn(async move {
            let mut store = PostgresSnapshotStore::connect(&postgres_url).await.unwrap();
            barrier.wait().await;
            let write = TransactionalRecordWrite {
                record: record.clone(),
                schema: "cross-api.snapshot".to_string(),
                schema_version: 1,
                expected_revision: Revision::ZERO,
                payload: format!("contender-{index}").into_bytes(),
                updated_at_unix_ms: index as u64,
            };
            if index % 2 == 0 {
                store
                    .apply(TransactionalWrite {
                        operation_id: format!("single-{index}-{}", test_suffix()),
                        record: write.record,
                        schema: write.schema,
                        schema_version: write.schema_version,
                        expected_revision: write.expected_revision,
                        payload: write.payload,
                        result: Vec::new(),
                        updated_at_unix_ms: write.updated_at_unix_ms,
                    })
                    .await
                    .map(|outcome| matches!(outcome, TransactionalWriteOutcome::Applied { .. }))
            } else {
                store
                    .apply_multi(MultiRecordTransactionalWrite {
                        operation_id: format!("multi-{index}-{}", test_suffix()),
                        writes: vec![write],
                        result: Vec::new(),
                    })
                    .await
                    .map(|outcome| {
                        matches!(
                            outcome,
                            MultiRecordTransactionalWriteOutcome::Applied { .. }
                        )
                    })
            }
        });
    }
    barrier.wait().await;
    let mut applied = 0;
    while let Some(result) = tasks.join_next().await {
        match result.unwrap() {
            Ok(true) => applied += 1,
            Ok(false) => panic!("a fresh operation cannot be reported as duplicate"),
            Err(StorageError::Core(StoreError::RevisionConflict {
                actual: Revision(1),
                ..
            })) => {}
            Err(error) => panic!("unexpected concurrent write result: {error}"),
        }
    }
    assert_eq!(
        applied, 1,
        "exactly one expected-revision-zero write may commit"
    );
    let store = PostgresSnapshotStore::connect(&postgres_url).await.unwrap();
    assert_eq!(
        store.load(&record).await.unwrap().unwrap().revision,
        Revision(1)
    );
}

#[tokio::test]
#[ignore = "需要本机 PostgreSQL 和 Redis；使用 --ignored 显式运行"]
async fn durable_cache_repair_queue_keeps_the_newest_revision() {
    let postgres_url = std::env::var("DBPROXY_POSTGRES_URL")
        .expect("DBPROXY_POSTGRES_URL must be set for the integration test");
    let redis_url = std::env::var("DBPROXY_REDIS_URL")
        .expect("DBPROXY_REDIS_URL must be set for the integration test");
    let mut postgres = PostgresSnapshotStore::connect(&postgres_url).await.unwrap();
    let (sql, connection) = tokio_postgres::connect(&postgres_url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(async move { connection.await.unwrap() });
    sql.execute(
        "DELETE FROM dbproxy_cache_repairs WHERE namespace LIKE 'repair-integration-%'",
        &[],
    )
    .await
    .unwrap();
    let record = RecordKey::new(format!("repair-integration-{}", test_suffix()), "record").unwrap();
    let first = SnapshotWrite {
        request_id: format!("repair-first-{}", test_suffix()),
        record: record.clone(),
        schema: "repair.snapshot".to_string(),
        schema_version: 1,
        payload: b"v1".to_vec(),
        expected_revision: Some(Revision::ZERO),
        updated_at_unix_ms: 1,
    };
    assert_eq!(
        postgres.save(first).await.unwrap(),
        SnapshotWriteOutcome::Applied {
            revision: Revision(1)
        }
    );
    let queue = postgres.cache_repair_queue();
    sql.execute(
        "UPDATE dbproxy_cache_repairs SET requested_at = to_timestamp(0) WHERE namespace = $1 AND record_key = $2",
        &[&record.namespace, &record.key],
    )
    .await
    .unwrap();
    let old_lease = queue
        .claim("repair-test-old", 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old_lease.record, record);
    assert_eq!(old_lease.target_revision, Revision(1));

    let second = SnapshotWrite {
        request_id: format!("repair-second-{}", test_suffix()),
        record: record.clone(),
        schema: "repair.snapshot".to_string(),
        schema_version: 1,
        payload: b"v2".to_vec(),
        expected_revision: Some(Revision(1)),
        updated_at_unix_ms: 2,
    };
    assert_eq!(
        postgres.save(second).await.unwrap(),
        SnapshotWriteOutcome::Applied {
            revision: Revision(2)
        }
    );
    assert!(
        queue
            .acknowledge(&old_lease, Some(Revision(1)))
            .await
            .unwrap(),
        "a live lease must release, but not delete, an uncovered newer target"
    );
    sql.execute(
        "UPDATE dbproxy_cache_repairs SET requested_at = to_timestamp(0) WHERE namespace = $1 AND record_key = $2",
        &[&record.namespace, &record.key],
    )
    .await
    .unwrap();
    let dead_letter = queue
        .claim("repair-test-current", 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dead_letter.record, record);
    assert_eq!(dead_letter.target_revision, Revision(2));
    assert!(
        queue
            .fail(&dead_letter, "intentional integration-test failure", 0, 1)
            .await
            .unwrap()
    );
    assert!(queue.stats().await.unwrap().dead_lettered >= 1);
    assert!(queue.requeue_dead_letter(&record).await.unwrap());
    let current = queue
        .claim("repair-test-requeued", 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.record, record);
    assert_eq!(current.attempt_count, 0);

    let store = TieredSnapshotStore::connect(&postgres_url, &redis_url)
        .await
        .unwrap();
    assert_eq!(
        store.repair_cache(&record).await.unwrap(),
        Some(Revision(2))
    );
    assert!(
        queue
            .acknowledge(&current, Some(Revision(2)))
            .await
            .unwrap()
    );
    let cached = RedisSnapshotCache::connect(&redis_url)
        .await
        .unwrap()
        .get(&record)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cached.revision, Revision(2));
    assert_eq!(cached.payload, b"v2");
}

#[tokio::test]
#[ignore = "需要本机 PostgreSQL 和 Redis；使用 --ignored 显式运行"]
async fn trade_state_ledger_and_outbox_commit_atomically() {
    let postgres_url = std::env::var("DBPROXY_POSTGRES_URL")
        .expect("DBPROXY_POSTGRES_URL must be set for the integration test");
    let redis_url = std::env::var("DBPROXY_REDIS_URL")
        .expect("DBPROXY_REDIS_URL must be set for the integration test");
    // Legacy claims intentionally scan all publishers. Give this test its own schema
    // instead of marking unrelated pending events published to make its assertions pass.
    assert!(postgres_url.starts_with("postgres://") || postgres_url.starts_with("postgresql://"));
    assert!(
        !postgres_url.contains("options="),
        "test requires an unscoped PostgreSQL URI"
    );
    let schema = format!("trade_test_{}", test_suffix().replace('-', "_"));
    let (admin, connection) = tokio_postgres::connect(&postgres_url, tokio_postgres::NoTls)
        .await
        .unwrap();
    let admin_task = tokio::spawn(async move { connection.await.unwrap() });
    admin
        .batch_execute(&format!("CREATE SCHEMA {schema}"))
        .await
        .unwrap();
    drop(admin);
    admin_task.await.unwrap();
    let separator = if postgres_url.contains('?') { '&' } else { '?' };
    let postgres_url = format!("{postgres_url}{separator}options=-csearch_path%3D{schema}");
    let mut store = TieredSnapshotStore::connect(&postgres_url, &redis_url)
        .await
        .expect("PostgreSQL and Redis must be available");
    let (sql, connection) = tokio_postgres::connect(&postgres_url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(async move { connection.await.unwrap() });
    let suffix = test_suffix();
    let trade_id = format!("trade-{suffix}");
    let operation_id = format!("escrow-{suffix}");
    let buyer = RecordKey::new("trade-player", format!("buyer-{suffix}")).unwrap();
    let seller = RecordKey::new("trade-player", format!("seller-{suffix}")).unwrap();
    let topic = format!("trade.escrowed-{suffix}");
    let event_id = format!("000-event-{suffix}");
    let request = TradeTransaction {
        operation_id: operation_id.clone(),
        transition: TradeTransition {
            trade_id: trade_id.clone(),
            expected_version: Revision::ZERO,
            expected_state: None,
            next_state: TradeState::Escrowed,
            payload: b"item=1001;price=100".to_vec(),
            updated_at_unix_ms: 1,
        },
        writes: vec![
            TransactionalRecordWrite {
                record: seller.clone(),
                schema: "player.inventory".to_string(),
                schema_version: 1,
                expected_revision: Revision::ZERO,
                payload: b"item=escrowed".to_vec(),
                updated_at_unix_ms: 1,
            },
            TransactionalRecordWrite {
                record: buyer.clone(),
                schema: "player.wallet".to_string(),
                schema_version: 1,
                expected_revision: Revision::ZERO,
                payload: b"gold=900".to_vec(),
                updated_at_unix_ms: 1,
            },
        ],
        ledger_postings: vec![
            LedgerPosting {
                posting_id: format!("buyer-debit-{suffix}"),
                account_id: buyer.key.clone(),
                asset: "gold".to_string(),
                amount: -100,
                metadata: Vec::new(),
            },
            LedgerPosting {
                posting_id: format!("escrow-credit-{suffix}"),
                account_id: format!("escrow:{trade_id}"),
                asset: "gold".to_string(),
                amount: 100,
                metadata: Vec::new(),
            },
        ],
        outbox_events: vec![OutboxEvent {
            event_id: event_id.clone(),
            topic: topic.clone(),
            partition_key: trade_id.clone(),
            payload: b"escrowed".to_vec(),
            occurred_at_unix_ms: 0,
        }],
        result: b"escrowed".to_vec(),
    };

    let applied = store.apply_trade(request.clone()).await.unwrap();
    assert!(matches!(
        &applied,
        TradeTransactionOutcome::Applied(receipt)
            if receipt.new_trade_version == Revision(1)
                && receipt.records.len() == 2
                && receipt.ledger_posting_ids.len() == 2
                && receipt.outbox_event_ids == [event_id.clone()]
    ));
    assert!(matches!(
        store.apply_trade(request.clone()).await.unwrap(),
        TradeTransactionOutcome::Duplicate(_)
    ));
    let trade = store.load_trade(&trade_id).await.unwrap().unwrap();
    assert_eq!(trade.version, Revision(1));
    assert_eq!(trade.state, TradeState::Escrowed);
    let receipt = store
        .load_trade_receipt(&operation_id, &trade_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt, applied.receipt().clone());

    let mut tampered = request;
    tampered.result = b"tampered".to_vec();
    assert!(matches!(
        store.apply_trade(tampered).await,
        Err(StorageError::Core(StoreError::OperationIdConflict { .. }))
    ));

    let settled_event_id = format!("001-event-{suffix}");
    let settled = TradeTransaction {
        operation_id: format!("settle-{suffix}"),
        transition: TradeTransition {
            trade_id: trade_id.clone(),
            expected_version: Revision(1),
            expected_state: Some(TradeState::Escrowed),
            next_state: TradeState::Settled,
            payload: b"settled".to_vec(),
            updated_at_unix_ms: 2,
        },
        writes: vec![
            TransactionalRecordWrite {
                record: seller.clone(),
                schema: "player.inventory".to_string(),
                schema_version: 1,
                expected_revision: Revision(1),
                payload: b"item=transferred".to_vec(),
                updated_at_unix_ms: 2,
            },
            TransactionalRecordWrite {
                record: buyer.clone(),
                schema: "player.wallet".to_string(),
                schema_version: 1,
                expected_revision: Revision(1),
                payload: b"gold=900;item=1001".to_vec(),
                updated_at_unix_ms: 2,
            },
        ],
        ledger_postings: Vec::new(),
        outbox_events: vec![OutboxEvent {
            event_id: settled_event_id.clone(),
            topic: topic.clone(),
            partition_key: trade_id.clone(),
            payload: b"settled".to_vec(),
            occurred_at_unix_ms: 2,
        }],
        result: b"settled".to_vec(),
    };
    assert!(matches!(
        store.apply_trade(settled).await.unwrap(),
        TradeTransactionOutcome::Applied(receipt)
            if receipt.new_trade_version == Revision(2)
                && receipt.outbox_event_ids == [settled_event_id.clone()]
    ));

    let immutable = sql
        .execute(
            "UPDATE dbproxy_ledger_postings SET amount = amount + 1 WHERE posting_id = $1",
            &[&receipt.ledger_posting_ids[0]],
        )
        .await;
    assert!(immutable.is_err(), "ledger trigger must reject updates");
    let immutable_order = sql
        .execute(
            "UPDATE dbproxy_outbox SET created_at = created_at + interval '1 second' WHERE event_id = $1",
            &[&event_id],
        )
        .await;
    assert!(
        immutable_order.is_err(),
        "outbox ordering metadata must be immutable"
    );
    let unpublished_delete = sql
        .execute(
            "DELETE FROM dbproxy_outbox WHERE event_id = $1",
            &[&event_id],
        )
        .await;
    assert!(
        unpublished_delete.is_err(),
        "an unpublished outbox event must not be deletable"
    );

    let outbox = store.outbox_queue();
    let lease = outbox
        .claim("outbox-integration", 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.event.event_id, event_id);
    assert!(
        outbox
            .fail(&lease, "intentional integration-test failure", 0, 1)
            .await
            .unwrap()
    );
    assert!(outbox.stats().await.unwrap().dead_lettered >= 1);
    assert!(
        outbox
            .claim("outbox-integration-blocked", 30_000)
            .await
            .unwrap()
            .is_none(),
        "a dead-letter predecessor must block later events in its partition"
    );
    assert!(outbox.requeue_dead_letter(&event_id).await.unwrap());
    let lease = outbox
        .claim("outbox-integration-requeued", 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.event.event_id, event_id);
    assert_eq!(lease.attempt_count, 0);
    let publisher = RedisOutboxPublisher::connect(&redis_url, DEFAULT_OUTBOX_STREAM_PREFIX)
        .await
        .unwrap();
    publisher.publish(&lease).await.unwrap();
    assert!(outbox.acknowledge(&lease).await.unwrap());
    let settled_lease = outbox
        .claim("outbox-integration-settled", 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(settled_lease.event.event_id, settled_event_id);
    publisher.publish(&settled_lease).await.unwrap();
    assert!(outbox.acknowledge(&settled_lease).await.unwrap());
    let redis_client = redis::Client::open(redis_url).unwrap();
    let mut redis = redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let stream_len: u64 = redis::cmd("XLEN")
        .arg(format!("{DEFAULT_OUTBOX_STREAM_PREFIX}{topic}"))
        .query_async(&mut redis)
        .await
        .unwrap();
    assert!(stream_len >= 2);
}

#[tokio::test]
#[ignore = "需要本机 PostgreSQL 和 Redis；使用 --ignored 显式运行"]
async fn redis_backlog_late_retry_after_newer_snapshot_persists_newer_value_in_postgres() {
    let postgres_url =
        std::env::var("DBPROXY_POSTGRES_URL").expect("DBPROXY_POSTGRES_URL must be set");
    let redis_url = std::env::var("DBPROXY_REDIS_URL").expect("DBPROXY_REDIS_URL must be set");
    let mut store = PostgresSnapshotStore::connect(&postgres_url).await.unwrap();
    let backlog = RedisSnapshotBacklog::connect(&redis_url).await.unwrap();
    let suffix = test_suffix();
    let record = RecordKey::new(format!("backlog-h1-{suffix}"), "player-1").unwrap();

    let write_a = SnapshotWrite {
        request_id: format!("req-a-{suffix}"),
        record: record.clone(),
        schema: "player.snapshot".to_string(),
        schema_version: 1,
        payload: b"snapshot-A".to_vec(),
        expected_revision: None,
        updated_at_unix_ms: 100,
    };
    let write_b = SnapshotWrite {
        request_id: format!("req-b-{suffix}"),
        record: record.clone(),
        schema: "player.snapshot".to_string(),
        schema_version: 1,
        payload: b"snapshot-B".to_vec(),
        expected_revision: None,
        updated_at_unix_ms: 200,
    };

    // Simulate A enqueued (caller missed response), B confirmed, then A retried with original ID.
    backlog.enqueue(write_a.clone()).await.unwrap();
    backlog.enqueue(write_b.clone()).await.unwrap();
    backlog.enqueue(write_a.clone()).await.unwrap();

    let mut target_lease = None;
    for lease in backlog.claim_multi(30_000, 1_024).await.unwrap() {
        if lease.request.record == record {
            target_lease = Some(lease);
        } else {
            backlog
                .release_multi(std::slice::from_ref(&lease))
                .await
                .unwrap();
        }
    }
    let lease = target_lease.expect("record must be claimable");
    let outcomes = store
        .save_queued_batch(
            std::slice::from_ref(&lease.request),
            &[lease.fence_sequence.unwrap_or(0)],
        )
        .await
        .unwrap();
    assert!(outcomes[0].is_ok());
    backlog.ack(&lease).await.unwrap();

    let persisted = store
        .load(&record)
        .await
        .unwrap()
        .expect("persisted snapshot");
    assert_eq!(persisted.payload, b"snapshot-B");
    assert_eq!(persisted.updated_at_unix_ms, 200);
}

#[tokio::test]
#[ignore = "需要本机 PostgreSQL 和 Redis；使用 --ignored 显式运行"]
async fn redis_backlog_partial_pending_marker_retry_persists_snapshot_and_never_clobbers_newer_write()
 {
    let postgres_url =
        std::env::var("DBPROXY_POSTGRES_URL").expect("DBPROXY_POSTGRES_URL must be set");
    let redis_url = std::env::var("DBPROXY_REDIS_URL").expect("DBPROXY_REDIS_URL must be set");
    let mut store = PostgresSnapshotStore::connect(&postgres_url).await.unwrap();
    let backlog = RedisSnapshotBacklog::connect(&redis_url).await.unwrap();
    let client = redis::Client::open(redis_url).unwrap();
    let mut redis = client.get_multiplexed_async_connection().await.unwrap();
    let suffix = test_suffix();

    // 1. Seed a real P: marker in Redis (as if ENQUEUE_BATCH_SCRIPT aborted on -OOM before SET entry_key)
    //    and verify retrying through real Redis Lua materializes the entry and persists to PostgreSQL.
    let record_1 = RecordKey::new(format!("backlog-p-only-{suffix}"), "1").unwrap();
    let req_1_id = format!("req-p-only-{suffix}");
    let write_1 = SnapshotWrite {
        request_id: req_1_id.clone(),
        record: record_1.clone(),
        schema: "player.snapshot".to_string(),
        schema_version: 1,
        payload: b"recovered-after-p".to_vec(),
        expected_revision: None,
        updated_at_unix_ms: 111,
    };
    let encoded_1 = bincode::serde::encode_to_vec(&write_1, bincode::config::standard()).unwrap();
    let body_1 = &encoded_1[1 + req_1_id.len()..];
    let fp_1: String = redis::Script::new("return redis.sha1hex(ARGV[1])")
        .arg(body_1)
        .invoke_async(&mut redis)
        .await
        .unwrap();
    let req_1_key = format!(
        "dbproxy:snapshot-backlog:request:{}:{req_1_id}",
        req_1_id.len()
    );
    let _: () = redis::cmd("SET")
        .arg(&req_1_key)
        .arg(format!("P:{fp_1}:100"))
        .arg("PX")
        .arg(3_600_000_i64)
        .query_async(&mut redis)
        .await
        .unwrap();

    backlog.enqueue(write_1).await.unwrap();
    let mut found_1 = None;
    for lease in backlog.claim_multi(30_000, 1_024).await.unwrap() {
        if lease.request.record == record_1 {
            found_1 = Some(lease);
        } else {
            backlog
                .release_multi(std::slice::from_ref(&lease))
                .await
                .unwrap();
        }
    }
    let lease_1 = found_1.expect("retry after P: must enqueue entry in real Redis");
    store
        .save_queued_batch(
            std::slice::from_ref(&lease_1.request),
            &[lease_1.fence_sequence.unwrap_or(0)],
        )
        .await
        .unwrap()[0]
        .as_ref()
        .unwrap();
    backlog.ack(&lease_1).await.unwrap();
    assert_eq!(
        store.load(&record_1).await.unwrap().unwrap().payload,
        b"recovered-after-p"
    );

    // 2. Cross-version v0.7.6 entry (no request_key) -> v0.7.7 B -> retry v0.7.6 A -> PG persists B!
    let record_2 = RecordKey::new(format!("backlog-v076-{suffix}"), "1").unwrap();
    let write_a = SnapshotWrite {
        request_id: format!("req-v076-a-{suffix}"),
        record: record_2.clone(),
        schema: "player.snapshot".to_string(),
        schema_version: 1,
        payload: b"legacy-v076-A".to_vec(),
        expected_revision: None,
        updated_at_unix_ms: 100,
    };
    let write_b = SnapshotWrite {
        request_id: format!("req-v077-b-{suffix}"),
        record: record_2.clone(),
        schema: "player.snapshot".to_string(),
        schema_version: 1,
        payload: b"confirmed-v077-B".to_vec(),
        expected_revision: None,
        updated_at_unix_ms: 200,
    };
    let member_2 = RedisSnapshotBacklog::member(&record_2);
    let mut raw_v076_a = b"\0Q1:500:".to_vec();
    raw_v076_a.extend_from_slice(
        &bincode::serde::encode_to_vec(&write_a, bincode::config::standard()).unwrap(),
    );
    let _: () = redis::cmd("SET")
        .arg(format!("dbproxy:snapshot-backlog:entry:{member_2}"))
        .arg(raw_v076_a)
        .query_async(&mut redis)
        .await
        .unwrap();
    let _: () = redis::cmd("ZADD")
        .arg("dbproxy:snapshot-backlog:pending")
        .arg(1_000_i64)
        .arg(&member_2)
        .query_async(&mut redis)
        .await
        .unwrap();

    backlog.enqueue(write_b).await.unwrap();
    backlog.enqueue(write_a).await.unwrap();

    let mut found_2 = None;
    for lease in backlog.claim_multi(30_000, 1_024).await.unwrap() {
        if lease.request.record == record_2 {
            found_2 = Some(lease);
        } else {
            backlog
                .release_multi(std::slice::from_ref(&lease))
                .await
                .unwrap();
        }
    }
    let lease_2 = found_2.expect("record_2 must be claimable");
    store
        .save_queued_batch(
            std::slice::from_ref(&lease_2.request),
            &[lease_2.fence_sequence.unwrap_or(0)],
        )
        .await
        .unwrap()[0]
        .as_ref()
        .unwrap();
    backlog.ack(&lease_2).await.unwrap();
    let persisted_2 = store.load(&record_2).await.unwrap().unwrap();
    assert_eq!(persisted_2.payload, b"confirmed-v077-B");
}

#[tokio::test]
#[ignore = "需要本机 PostgreSQL 和 Redis；使用 --ignored 显式运行"]
async fn upgrade_window_already_acked_v076_request_backfilled_from_postgres_never_overwrites_newer_write()
 {
    let postgres_url =
        std::env::var("DBPROXY_POSTGRES_URL").expect("DBPROXY_POSTGRES_URL must be set");
    let redis_url = std::env::var("DBPROXY_REDIS_URL").expect("DBPROXY_REDIS_URL must be set");
    let mut store = PostgresSnapshotStore::connect(&postgres_url).await.unwrap();
    let backlog = RedisSnapshotBacklog::connect(&redis_url).await.unwrap();
    let suffix = test_suffix();
    let record = RecordKey::new(format!("backlog-upgrade-acked-{suffix}"), "1").unwrap();

    // 1. A committed & ACKed in v0.7.6: present in PostgreSQL dbproxy_idempotency, absent from Redis.
    let write_a = SnapshotWrite {
        request_id: format!("req-v076-acked-a-{suffix}"),
        record: record.clone(),
        schema: "player.snapshot".to_string(),
        schema_version: 1,
        payload: b"already-acked-A".to_vec(),
        expected_revision: None,
        updated_at_unix_ms: 100,
    };
    store
        .save_queued_batch(std::slice::from_ref(&write_a), &[0])
        .await
        .unwrap()[0]
        .as_ref()
        .unwrap();

    // 2. Startup backfill seeds Redis req:<request_id> with C:<fp>:0 via SET ... NX PX.
    let seeded = backlog
        .backfill_committed_idempotency_from_postgres(&store)
        .await
        .unwrap();
    assert!(seeded >= 1);

    // 3. Newer write B enqueued & accepted on upgraded node, then late retry of A arrives.
    let write_b = SnapshotWrite {
        request_id: format!("req-v077-new-b-{suffix}"),
        record: record.clone(),
        schema: "player.snapshot".to_string(),
        schema_version: 1,
        payload: b"newer-accepted-B".to_vec(),
        expected_revision: None,
        updated_at_unix_ms: 200,
    };
    backlog.enqueue(write_b).await.unwrap();
    backlog.enqueue(write_a).await.unwrap();

    // 4. Verify B survives in Redis and persists to PostgreSQL.
    let mut target_lease = None;
    for lease in backlog.claim_multi(30_000, 1_024).await.unwrap() {
        if lease.request.record == record {
            target_lease = Some(lease);
        } else {
            backlog
                .release_multi(std::slice::from_ref(&lease))
                .await
                .unwrap();
        }
    }
    let lease = target_lease.expect("B must remain claimable after late retry of A");
    assert_eq!(lease.request.payload, b"newer-accepted-B");
    store
        .save_queued_batch(
            std::slice::from_ref(&lease.request),
            &[lease.fence_sequence.unwrap_or(0)],
        )
        .await
        .unwrap()[0]
        .as_ref()
        .unwrap();
    backlog.ack(&lease).await.unwrap();

    let persisted = store.load(&record).await.unwrap().unwrap();
    assert_eq!(persisted.payload, b"newer-accepted-B");
    assert_eq!(persisted.updated_at_unix_ms, 200);
}

#[tokio::test]
#[ignore = "需要本机 Redis；使用 --ignored 显式运行"]
async fn negative_cache_refuses_evicted_value_when_revision_key_survives() {
    let redis_url = std::env::var("DBPROXY_REDIS_URL").expect("DBPROXY_REDIS_URL must be set");
    let cache = RedisSnapshotCache::connect(&redis_url).await.unwrap();
    let client = redis::Client::open(redis_url).unwrap();
    let mut redis = client.get_multiplexed_async_connection().await.unwrap();
    let suffix = test_suffix();
    let record = RecordKey::new(format!("neg-fence-{suffix}"), "1").unwrap();

    let snapshot = SnapshotEnvelope {
        record: record.clone(),
        schema: "player.snapshot".to_string(),
        schema_version: 1,
        revision: Revision(4),
        payload: b"v4".to_vec(),
        updated_at_unix_ms: 40,
    };
    cache.put(&snapshot).await.unwrap();

    // Simulate LRU eviction of value key while revision key survives.
    let val_key = RedisSnapshotCache::cache_key(&record);
    let rev_key = format!("{val_key}:revision");
    let fresh_key = format!("{val_key}:fresh-until");
    let neg_key = format!("{val_key}:negative");
    let _: () = redis::cmd("DEL")
        .arg(&val_key)
        .arg(&fresh_key)
        .query_async(&mut redis)
        .await
        .unwrap();

    cache.put_negative(&record).await.unwrap();
    let neg_exists: i64 = redis::cmd("EXISTS")
        .arg(&neg_key)
        .query_async(&mut redis)
        .await
        .unwrap();
    let rev_val: Option<String> = redis::cmd("GET")
        .arg(&rev_key)
        .query_async(&mut redis)
        .await
        .unwrap();
    assert_eq!(
        neg_exists, 0,
        "negative cache must be refused when revision key survives"
    );
    assert_eq!(rev_val.as_deref(), Some("00000000000000000004"));
}

#[tokio::test]
#[ignore = "需要本机 PostgreSQL 和 Redis；使用 --ignored 显式运行"]
async fn idempotency_backfill_sql_handles_empty_table_byte_budget_pages_and_oversized_single_row() {
    let postgres_url =
        std::env::var("DBPROXY_POSTGRES_URL").expect("DBPROXY_POSTGRES_URL must be set");
    let redis_url = std::env::var("DBPROXY_REDIS_URL").expect("DBPROXY_REDIS_URL must be set");
    let suffix = test_suffix();
    let schema_name = format!("idempotency_backfill_{}", suffix.replace('-', "_"));

    let (admin_sql, admin_conn) = tokio_postgres::connect(&postgres_url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = admin_conn.await;
    });
    admin_sql
        .execute(&format!("CREATE SCHEMA {schema_name}"), &[])
        .await
        .unwrap();

    let isolated_pg_url =
        if postgres_url.starts_with("postgres://") || postgres_url.starts_with("postgresql://") {
            let sep = if postgres_url.contains('?') { '&' } else { '?' };
            format!("{postgres_url}{sep}options=-c%20search_path%3D{schema_name}")
        } else {
            format!("{postgres_url} options='-c search_path={schema_name}'")
        };

    let test_result = async {
        let mut store = PostgresSnapshotStore::connect(&isolated_pg_url)
            .await
            .unwrap();
        let backlog = RedisSnapshotBacklog::connect(&redis_url).await.unwrap();
        let max_page_bytes = 2_048_i64;
        let retention = Duration::from_secs(3_600);

        // 1. Empty dbproxy_idempotency table startup (0 rows): verifies PostgreSQL PREPARE parameter types ($1..$5).
        let empty_page = store
            .load_recent_queued_idempotency_page_with_budget(retention, None, 256, max_page_bytes)
            .await
            .unwrap();
        assert!(empty_page.records.is_empty());
        assert_eq!(empty_page.scanned_rows, 0);
        assert!(!empty_page.has_more);
        assert!(empty_page.next_cursor.is_none());
        assert_eq!(
            backlog
                .backfill_committed_idempotency_from_postgres(&store)
                .await
                .unwrap(),
            0
        );

        // 2. Multi-page pagination forced by byte budget (each 700-byte payload costs 700 + 256 = 956 bytes;
        //    2 rows = 1,912 <= 2,048, 3rd row = 2,868 > 2,048 -> [2, 2, 1] across 3 pages).
        let mut expected_ids = HashSet::new();
        for idx in 0..5 {
            let write = SnapshotWrite {
                request_id: format!("req-budget-page-{idx}-{suffix}"),
                record: RecordKey::new(format!("budget-page-{suffix}"), idx.to_string()).unwrap(),
                schema: "player.snapshot".to_string(),
                schema_version: 1,
                payload: vec![b'p' + (idx as u8); 700],
                expected_revision: None,
                updated_at_unix_ms: 100 + idx as u64,
            };
            expected_ids.insert(write.request_id.clone());
            store
                .save_queued_batch(std::slice::from_ref(&write), &[0])
                .await
                .unwrap()[0]
                .as_ref()
                .unwrap();
        }

        let mut cursor = None;
        let mut page_sizes = Vec::new();
        let mut collected_ids = Vec::new();
        loop {
            let page = store
                .load_recent_queued_idempotency_page_with_budget(
                    retention,
                    cursor.as_ref(),
                    256,
                    max_page_bytes,
                )
                .await
                .unwrap();
            assert!(page.scanned_rows > 0);
            page_sizes.push(page.scanned_rows);
            for rec in &page.records {
                collected_ids.push(rec.request_id.clone());
            }
            cursor = page.next_cursor;
            if !page.has_more {
                break;
            }
            assert!(
                cursor.is_some(),
                "non-final page must provide a keyset cursor"
            );
        }
        assert_eq!(page_sizes, vec![2, 2, 1]);
        assert_eq!(collected_ids.len(), 5);
        assert_eq!(
            collected_ids.into_iter().collect::<HashSet<_>>(),
            expected_ids
        );

        // 3. Single row whose payload exceeds max_page_bytes (4,096 + 256 > 2,048) -> rn = 1 forward-progress path.
        let oversized_record = RecordKey::new(format!("budget-oversized-{suffix}"), "1").unwrap();
        let oversized_write = SnapshotWrite {
            request_id: format!("req-budget-oversized-{suffix}"),
            record: oversized_record.clone(),
            schema: "player.snapshot".to_string(),
            schema_version: 1,
            payload: vec![b'X'; 4_096],
            expected_revision: None,
            updated_at_unix_ms: 500,
        };
        store
            .save_queued_batch(std::slice::from_ref(&oversized_write), &[0])
            .await
            .unwrap()[0]
            .as_ref()
            .unwrap();

        let first_page = store
            .load_recent_queued_idempotency_page_with_budget(retention, None, 256, max_page_bytes)
            .await
            .unwrap();
        assert_eq!(
            first_page.scanned_rows, 1,
            "oversized newest row must still make forward progress via rn = 1"
        );
        assert_eq!(first_page.records[0].request_id, oversized_write.request_id);
        assert!(
            first_page.has_more,
            "remaining rows behind oversized rn = 1 row must set has_more = true"
        );

        let mut total_after_oversized = first_page.scanned_rows;
        let mut cursor = first_page.next_cursor;
        while let Some(cur) = cursor.as_ref() {
            let page = store
                .load_recent_queued_idempotency_page_with_budget(
                    retention,
                    Some(cur),
                    256,
                    max_page_bytes,
                )
                .await
                .unwrap();
            total_after_oversized += page.scanned_rows;
            if !page.has_more {
                break;
            }
            cursor = page.next_cursor;
        }
        assert_eq!(total_after_oversized, 6);

        let seeded = backlog
            .backfill_committed_idempotency_from_postgres(&store)
            .await
            .unwrap();
        assert_eq!(seeded, 6);

        let newer_b = SnapshotWrite {
            request_id: format!("req-budget-newer-b-{suffix}"),
            record: oversized_record.clone(),
            schema: "player.snapshot".to_string(),
            schema_version: 1,
            payload: b"newer-after-oversized".to_vec(),
            expected_revision: None,
            updated_at_unix_ms: 600,
        };
        backlog.enqueue(newer_b).await.unwrap();
        backlog.enqueue(oversized_write).await.unwrap();

        let mut target_lease = None;
        for lease in backlog.claim_multi(30_000, 1_024).await.unwrap() {
            if lease.request.record == oversized_record {
                target_lease = Some(lease);
            } else {
                backlog
                    .release_multi(std::slice::from_ref(&lease))
                    .await
                    .unwrap();
            }
        }
        let lease =
            target_lease.expect("newer B must remain claimable after backfilled oversized retry");
        assert_eq!(lease.request.payload, b"newer-after-oversized");
        backlog.ack(&lease).await.unwrap();
    }
    .await;

    let _ = admin_sql
        .execute(&format!("DROP SCHEMA IF EXISTS {schema_name} CASCADE"), &[])
        .await;
    let () = test_result;
}

#[tokio::test]
#[ignore = "需要本机 PostgreSQL 和 Redis；使用 --ignored 显式运行"]
async fn claim_and_claim_multi_quarantine_corrupt_redis_entries_and_skip_invalid_batch_saves() {
    let postgres_url =
        std::env::var("DBPROXY_POSTGRES_URL").expect("DBPROXY_POSTGRES_URL must be set");
    let redis_url = std::env::var("DBPROXY_REDIS_URL").expect("DBPROXY_REDIS_URL must be set");
    let suffix = test_suffix();
    let schema_name = format!("corrupt_quarantine_{}", suffix.replace('-', "_"));

    let (admin_sql, admin_conn) = tokio_postgres::connect(&postgres_url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = admin_conn.await;
    });
    admin_sql
        .execute(&format!("CREATE SCHEMA {schema_name}"), &[])
        .await
        .unwrap();
    let isolated_pg_url =
        if postgres_url.starts_with("postgres://") || postgres_url.starts_with("postgresql://") {
            let sep = if postgres_url.contains('?') { '&' } else { '?' };
            format!("{postgres_url}{sep}options=-c%20search_path%3D{schema_name}")
        } else {
            format!("{postgres_url} options='-c search_path={schema_name}'")
        };

    async {
        let mut store = PostgresSnapshotStore::connect(&isolated_pg_url)
            .await
            .unwrap();
        let backlog = RedisSnapshotBacklog::connect(&redis_url).await.unwrap();
        let mut raw_redis = redis::Client::open(redis_url.as_str())
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();

        // 1. Corrupt bincode entry claimed & quarantined by single `claim`.
        let corrupt_rec = RecordKey::new(format!("corrupt-single-{suffix}"), "1").unwrap();
        let corrupt_member = RedisSnapshotBacklog::member(&corrupt_rec);
        let corrupt_entry_key = format!("dbproxy:snapshot-backlog:entry:{corrupt_member}");
        let _: () = redis::cmd("SET")
            .arg(&corrupt_entry_key)
            .arg(b"corrupt-bytes".as_slice())
            .query_async(&mut raw_redis)
            .await
            .unwrap();
        let _: () = redis::cmd("ZADD")
            .arg("dbproxy:snapshot-backlog:pending")
            .arg(1_i64)
            .arg(&corrupt_member)
            .query_async(&mut raw_redis)
            .await
            .unwrap();

        // Single claim must quarantine the corrupt entry and return None when nothing else is pending.
        let claimed = backlog.claim(10_000).await.unwrap();
        assert!(claimed.is_none());

        // 2. Mix 1 valid write + 1 member-mismatched corrupt entry for `claim_multi_with_quarantined`.
        let valid_rec = RecordKey::new(format!("valid-sib-{suffix}"), "1").unwrap();
        let mismatch_rec = RecordKey::new(format!("mismatch-sib-{suffix}"), "2").unwrap();
        let valid_write = SnapshotWrite {
            request_id: format!("req-valid-{suffix}"),
            record: valid_rec.clone(),
            schema: "player.snapshot".to_string(),
            schema_version: 1,
            payload: b"healthy-sibling".to_vec(),
            expected_revision: None,
            updated_at_unix_ms: 100,
        };
        backlog.enqueue(valid_write.clone()).await.unwrap();

        // Store `valid_write`'s encoded bytes under `mismatch_rec`'s member slot.
        let valid_encoded: Vec<u8> = redis::cmd("GET")
            .arg(format!(
                "dbproxy:snapshot-backlog:entry:{}",
                RedisSnapshotBacklog::member(&valid_rec)
            ))
            .query_async(&mut raw_redis)
            .await
            .unwrap();
        let mismatch_member = RedisSnapshotBacklog::member(&mismatch_rec);
        let _: () = redis::cmd("SET")
            .arg(format!("dbproxy:snapshot-backlog:entry:{mismatch_member}"))
            .arg(valid_encoded)
            .query_async(&mut raw_redis)
            .await
            .unwrap();
        let _: () = redis::cmd("ZADD")
            .arg("dbproxy:snapshot-backlog:pending")
            .arg(2_i64)
            .arg(&mismatch_member)
            .query_async(&mut raw_redis)
            .await
            .unwrap();

        let (leases, quarantined) = backlog
            .claim_multi_with_quarantined(10_000, 16)
            .await
            .unwrap();
        assert_eq!(leases.len(), 1);
        assert_eq!(leases[0].request.record, valid_rec);
        assert_eq!(quarantined.len(), 1);

        // 3. Exercise `save_queued_batch` mixing invalid entry (`prepared[i] = None`) and valid entry.
        let invalid_write = SnapshotWrite {
            request_id: format!("req-bad-ts-{suffix}"),
            record: RecordKey::new(format!("bad-ts-{suffix}"), "9").unwrap(),
            schema: "player.snapshot".to_string(),
            schema_version: 1,
            payload: b"bad".to_vec(),
            expected_revision: None,
            updated_at_unix_ms: (i64::MAX as u64) + 1,
        };
        let batch_outcomes = store
            .save_queued_batch(
                &[invalid_write, leases[0].request.clone()],
                &[0, leases[0].fence_sequence.unwrap_or(1)],
            )
            .await
            .unwrap();
        assert!(batch_outcomes[0].is_err());
        assert!(batch_outcomes[1].is_ok());
        backlog.ack(&leases[0]).await.unwrap();
    }
    .await;

    let _ = admin_sql
        .execute(&format!("DROP SCHEMA IF EXISTS {schema_name} CASCADE"), &[])
        .await;
}
