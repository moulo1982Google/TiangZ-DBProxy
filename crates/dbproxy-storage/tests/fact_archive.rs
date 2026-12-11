//! Wave 4B 不可变追加事实冷热分区、永久跨冷热索引、归档校验与安全冷读/摘除验收套件（§3.4 & §3.5）。
//! Comprehensive acceptance tests for immutable append-fact hot/cold archiving, permanent unique
//! index, 5-stage verification/detach gates, transparent cold reads, reattach, and index rebuild.

use std::{
    fs,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use tiangz_dbproxy_core::{
    AppendFactOutcome, AppendRecord, ArchivePartitionKey, CommitEffects, FactArchiveDetachPolicy,
    FactArchivePartitionState, FactArchiveVerificationInput, FactStorageTier,
    MultiRecordTransactionalWrite, RecordKey, Revision, StoreError, TransactionalRecordWrite,
};
use tiangz_dbproxy_storage::{
    ColdArtifactLocations, DEFAULT_OPERATION_RECEIPT_RETENTION, FactColdStore,
    InMemoryFactArchiveStore, LocalFileColdStore, PostgresSnapshotStore, StorageError,
};
use tokio_postgres::{Client, NoTls};

static TEMP_DIR_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempColdDir {
    path: PathBuf,
}

impl TempColdDir {
    fn new(label: &str) -> Self {
        let seq = TEMP_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "dbproxy-fact-archive-{label}-{}-{seq}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }
}

impl Drop for TempColdDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// 带一次失败注入能力的冷副本包装器，用于验证导出中途失败保留可读热副本且重试幂等。
struct FailOnceColdStore {
    inner: LocalFileColdStore,
    fail_next_write: AtomicBool,
}

impl FailOnceColdStore {
    fn new(inner: LocalFileColdStore, fail_first_write: bool) -> Self {
        Self {
            inner,
            fail_next_write: AtomicBool::new(fail_first_write),
        }
    }
}

#[async_trait]
impl FactColdStore for FailOnceColdStore {
    async fn write_partition_artifacts(
        &self,
        partition: &ArchivePartitionKey,
        data_bytes: &[u8],
        manifest_json: &[u8],
    ) -> Result<ColdArtifactLocations, StorageError> {
        if self.fail_next_write.swap(false, Ordering::AcqRel) {
            return Err(StorageError::PersistenceProtocol(
                "injected mid-export cold write failure".to_string(),
            ));
        }
        self.inner
            .write_partition_artifacts(partition, data_bytes, manifest_json)
            .await
    }

    async fn read_manifest(&self, manifest_uri: &str) -> Result<Vec<u8>, StorageError> {
        self.inner.read_manifest(manifest_uri).await
    }

    async fn read_data_slice(
        &self,
        data_uri: &str,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>, StorageError> {
        self.inner.read_data_slice(data_uri, offset, len).await
    }

    async fn read_data_all(&self, data_uri: &str) -> Result<Vec<u8>, StorageError> {
        self.inner.read_data_all(data_uri).await
    }

    async fn list_primary_manifests(&self) -> Result<Vec<String>, StorageError> {
        self.inner.list_primary_manifests().await
    }
}

#[derive(Clone, Copy)]
enum MidDetachTamperMode {
    DeleteColdData,
    CorruptColdData,
}

/// 在事务外冷读探针刚完成、尚未进入事务内二次校验的确定性间隙里删除或篡改冷副本，
/// 证明 `detach_verified_archive_partition` 的事务内二次校验能够拦截并完整保留热行。
struct MidDetachTamperingColdStore {
    inner: LocalFileColdStore,
    root: PathBuf,
    trigger_after_slice_reads: usize,
    slice_reads: AtomicUsize,
    tampered: AtomicBool,
    mode: MidDetachTamperMode,
}

impl MidDetachTamperingColdStore {
    fn new(
        inner: LocalFileColdStore,
        root: PathBuf,
        trigger_after_slice_reads: usize,
        mode: MidDetachTamperMode,
    ) -> Self {
        Self {
            inner,
            root,
            trigger_after_slice_reads,
            slice_reads: AtomicUsize::new(0),
            tampered: AtomicBool::new(false),
            mode,
        }
    }

    fn did_tamper(&self) -> bool {
        self.tampered.load(Ordering::Acquire)
    }
}

#[async_trait]
impl FactColdStore for MidDetachTamperingColdStore {
    async fn write_partition_artifacts(
        &self,
        partition: &ArchivePartitionKey,
        data_bytes: &[u8],
        manifest_json: &[u8],
    ) -> Result<ColdArtifactLocations, StorageError> {
        self.inner
            .write_partition_artifacts(partition, data_bytes, manifest_json)
            .await
    }

    async fn read_manifest(&self, manifest_uri: &str) -> Result<Vec<u8>, StorageError> {
        self.inner.read_manifest(manifest_uri).await
    }

    async fn read_data_slice(
        &self,
        data_uri: &str,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>, StorageError> {
        let bytes = self.inner.read_data_slice(data_uri, offset, len).await?;
        let seen = self.slice_reads.fetch_add(1, Ordering::AcqRel) + 1;
        if seen == self.trigger_after_slice_reads && !self.tampered.swap(true, Ordering::AcqRel) {
            let target_path = self.root.join(data_uri);
            match self.mode {
                MidDetachTamperMode::DeleteColdData => {
                    fs::remove_file(&target_path).expect("delete cold data file between probes");
                }
                MidDetachTamperMode::CorruptColdData => {
                    let mut corrupted =
                        fs::read(&target_path).expect("read cold data file before corrupt");
                    let last = corrupted.len() - 1;
                    corrupted[last] ^= 0xff;
                    fs::write(&target_path, &corrupted)
                        .expect("write tampered cold data between probes");
                }
            }
        }
        Ok(bytes)
    }

    async fn read_data_all(&self, data_uri: &str) -> Result<Vec<u8>, StorageError> {
        self.inner.read_data_all(data_uri).await
    }

    async fn list_primary_manifests(&self) -> Result<Vec<String>, StorageError> {
        self.inner.list_primary_manifests().await
    }
}

fn make_append(ns: &str, key: &str, occurred_at: u64, payload: &[u8]) -> AppendRecord {
    AppendRecord {
        record: RecordKey::new(ns, key).unwrap(),
        schema: format!("{ns}.fact.v1"),
        schema_version: 2,
        payload: payload.to_vec(),
        occurred_at_unix_ms: occurred_at,
    }
}

#[tokio::test]
async fn full_five_stage_lifecycle_tamper_detection_gates_detach_cold_read_no_resurrection_and_reattach()
 {
    let temp = TempColdDir::new("lifecycle");
    let local_cold = LocalFileColdStore::new(&temp.path).unwrap();
    let cold = FailOnceColdStore::new(local_cold, true);
    let store = InMemoryFactArchiveStore::new();

    let p1 = ArchivePartitionKey::new("append-2026-01", 1).unwrap();
    let p2 = ArchivePartitionKey::new("append-2026-02", 1).unwrap();
    let opened = store.open_archive_partition(p1.clone()).await.unwrap();
    assert_eq!(opened.state, FactArchivePartitionState::Open);

    // 写入 12 条不可变事实：故意设置远早于服务端写入时间的业务发生时间，验证保留期只认服务端 written_at。
    let base_written_at = 1_770_000_000_000_u64;
    let ancient_occurred_at = 1_000_000_000_000_u64;
    for i in 1..=12_u64 {
        let key = format!("evt-{i:02}-\u{4e2d}\u{6587}");
        let payload = format!("gold={i}\0fact").into_bytes();
        let outcome = store
            .append_hot_fact(
                p1.clone(),
                make_append("ledger_fact", &key, ancient_occurred_at + i, &payload),
                &format!("op-p1-{i:02}"),
                base_written_at + i * 1_000,
            )
            .await
            .unwrap();
        assert_eq!(outcome, AppendFactOutcome::Applied);
    }

    // 同摘要重复写幂等返回 Duplicate；同键异载荷触发 AppendRecordConflict。
    let dup = store
        .append_hot_fact(
            p1.clone(),
            make_append(
                "ledger_fact",
                "evt-01-\u{4e2d}\u{6587}",
                ancient_occurred_at + 1,
                b"gold=1\0fact",
            ),
            "op-p1-01",
            base_written_at + 1_000,
        )
        .await
        .unwrap();
    assert_eq!(dup, AppendFactOutcome::Duplicate);
    assert!(matches!(
        store
            .append_hot_fact(
                p1.clone(),
                make_append(
                    "ledger_fact",
                    "evt-01-\u{4e2d}\u{6587}",
                    ancient_occurred_at + 1,
                    b"TAMPER"
                ),
                "op-p1-conflict",
                base_written_at + 99_000,
            )
            .await,
        Err(StorageError::Core(StoreError::AppendRecordConflict { .. }))
    ));

    // 严禁跳级状态推进：open 状态不能直接 export / verify / detach。
    assert!(matches!(
        store
            .export_archive_partition_to_cold(p1.clone(), &cold)
            .await,
        Err(StorageError::Core(
            StoreError::FactArchiveInvalidTransition { .. }
        ))
    ));
    assert!(matches!(
        store
            .verify_cold_archive_partition(
                p1.clone(),
                &cold,
                FactArchiveVerificationInput::default()
            )
            .await,
        Err(StorageError::Core(
            StoreError::FactArchiveInvalidTransition { .. }
        ))
    ));

    // 阶段 1（open -> sealed）：按固定切换点封旧 p1 并打开新 p2，同参重试幂等；封后拒绝向 p1 写入，新写进 p2。
    let seal_ts = base_written_at + 20_000;
    let sealed = store
        .seal_archive_partition(p1.clone(), p2.clone(), seal_ts)
        .await
        .unwrap();
    assert!(!sealed.already_sealed);
    assert_eq!(sealed.sealed.state, FactArchivePartitionState::Sealed);
    assert_eq!(sealed.next_open.state, FactArchivePartitionState::Open);
    assert_eq!(store.active_hot_partition().await, Some(p2.clone()));

    let sealed_retry = store
        .seal_archive_partition(p1.clone(), p2.clone(), seal_ts)
        .await
        .unwrap();
    assert!(sealed_retry.already_sealed);

    assert!(matches!(
        store
            .append_hot_fact(
                p1.clone(),
                make_append("ledger_fact", "late-p1", ancient_occurred_at, b"late"),
                "op-late-p1",
                seal_ts + 1,
            )
            .await,
        Err(StorageError::Core(
            StoreError::FactArchivePartitionClosed { .. }
        ))
    ));
    let (routed_part, routed_out) = store
        .append_routed_hot_fact(
            make_append("ledger_fact", "evt-p2-01", seal_ts + 100, b"p2-hot-fact"),
            "op-p2-01",
            seal_ts + 100,
        )
        .await
        .unwrap();
    assert_eq!(routed_part, p2);
    assert_eq!(routed_out, AppendFactOutcome::Applied);

    // 阶段 2（sealed -> copied）：首次导出注入 I/O 失败 -> 状态保持 Sealed 且热副本可读；重试导出成功且幂等。
    assert!(
        store
            .export_archive_partition_to_cold(p1.clone(), &cold)
            .await
            .is_err()
    );
    assert_eq!(
        store.partition_metadata(&p1).await.unwrap().state,
        FactArchivePartitionState::Sealed
    );
    assert_eq!(store.hot_row_count(&p1).await, 12);
    let hot_read = store
        .load_archived_fact(
            &RecordKey::new("ledger_fact", "evt-06-\u{4e2d}\u{6587}").unwrap(),
            &cold,
        )
        .await
        .unwrap()
        .expect("hot copy must remain readable after failed export");
    assert_eq!(hot_read.payload, b"gold=6\0fact");

    let copied = store
        .export_archive_partition_to_cold(p1.clone(), &cold)
        .await
        .unwrap();
    assert_eq!(copied.state, FactArchivePartitionState::Copied);
    assert!(copied.manifest_sha256.is_some());
    assert!(copied.cold_copy_bytes > 0);
    // 同参数重复导出完全幂等并产出相同 manifest_sha256。
    let copied_retry = store
        .export_archive_partition_to_cold(p1.clone(), &cold)
        .await
        .unwrap();
    assert_eq!(copied_retry.manifest_sha256, copied.manifest_sha256);

    // 阶段 3（copied -> verified）：先篡改冷副本文件 1 字节 -> 独立冷校验必须拦截且保持 Copied！
    let cold_data_path = temp.path.join("cold").join("append-2026-01__g1.tzfa");
    let intact_cold_bytes = fs::read(&cold_data_path).unwrap();
    let mut tampered_bytes = intact_cold_bytes.clone();
    tampered_bytes[24] ^= 0xff;
    fs::write(&cold_data_path, &tampered_bytes).unwrap();
    assert!(matches!(
        store
            .verify_cold_archive_partition(
                p1.clone(),
                &cold,
                FactArchiveVerificationInput {
                    outbox_published_verified: true,
                    consumer_ack_verified: true,
                    reconciliation_verified: true,
                    sample_size: 4,
                },
            )
            .await,
        Err(StorageError::Core(
            StoreError::FactArchiveIntegrityError { .. }
        ))
    ));
    assert_eq!(
        store.partition_metadata(&p1).await.unwrap().state,
        FactArchivePartitionState::Copied
    );
    // 恢复完好冷副本后，模拟 op-p1-02 存在未投递 outbox -> 即使外部声明 true，核验结果仍记录 outbox=false！
    fs::write(&cold_data_path, &intact_cold_bytes).unwrap();
    store.set_unpublished_outbox_count("op-p1-02", 1).await;
    let verified_outbox_pending = store
        .verify_cold_archive_partition(
            p1.clone(),
            &cold,
            FactArchiveVerificationInput {
                outbox_published_verified: true,
                consumer_ack_verified: false,
                reconciliation_verified: true,
                sample_size: 5,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        verified_outbox_pending.partition.state,
        FactArchivePartitionState::Verified
    );
    assert!(!verified_outbox_pending.partition.outbox_published_verified);
    assert!(!verified_outbox_pending.partition.consumer_ack_verified);
    assert_eq!(verified_outbox_pending.verified_rows, 12);
    assert_eq!(verified_outbox_pending.sampled_rows, 5);

    // 阶段 4（verified -> detached）逐项硬门禁核验：任一不满足都必须拒绝且完整保留 12 条热副本！
    let retention_ms = 30 * 86_400 * 1_000_u64;
    let after_retention_now = base_written_at + 12_000 + retention_ms + 1_000;

    // 门禁 1：物理摘除开关默认关闭（allow_physical_detach == false）。
    assert!(matches!(
        store
            .detach_verified_archive_partition(
                p1.clone(),
                &cold,
                FactArchiveDetachPolicy {
                    allow_physical_detach: false,
                    require_consumer_ack: true,
                    min_hot_retention_ms: retention_ms,
                    now_unix_ms: after_retention_now,
                    cold_read_probe_samples: 4,
                },
            )
            .await,
        Err(StorageError::Core(StoreError::FactArchiveDetachBlocked {
            reason: "physical_detach_disabled",
            ..
        }))
    ));
    assert_eq!(store.hot_row_count(&p1).await, 12);

    // 门禁 2：存在未确认 outbox 事件阻断摘除。
    assert!(matches!(
        store
            .detach_verified_archive_partition(
                p1.clone(),
                &cold,
                FactArchiveDetachPolicy {
                    allow_physical_detach: true,
                    require_consumer_ack: true,
                    min_hot_retention_ms: retention_ms,
                    now_unix_ms: after_retention_now,
                    cold_read_probe_samples: 4,
                },
            )
            .await,
        Err(StorageError::Core(StoreError::FactArchiveDetachBlocked {
            reason: "outbox_not_verified",
            ..
        }))
    ));

    // 清空未发布 outbox 并刷新核验，但仍缺少业务消费回执（consumer_ack_verified == false）。
    store.set_unpublished_outbox_count("op-p1-02", 0).await;
    let verified_no_consumer = store
        .verify_cold_archive_partition(
            p1.clone(),
            &cold,
            FactArchiveVerificationInput {
                outbox_published_verified: true,
                consumer_ack_verified: false,
                reconciliation_verified: true,
                sample_size: 4,
            },
        )
        .await
        .unwrap();
    assert!(verified_no_consumer.partition.outbox_published_verified);
    assert!(!verified_no_consumer.partition.consumer_ack_verified);

    // 门禁 3：需要业务消费回执却缺失 -> 阻断摘除并保留热副本。
    assert!(matches!(
        store
            .detach_verified_archive_partition(
                p1.clone(),
                &cold,
                FactArchiveDetachPolicy {
                    allow_physical_detach: true,
                    require_consumer_ack: true,
                    min_hot_retention_ms: retention_ms,
                    now_unix_ms: after_retention_now,
                    cold_read_probe_samples: 4,
                },
            )
            .await,
        Err(StorageError::Core(StoreError::FactArchiveDetachBlocked {
            reason: "consumer_ack_missing",
            ..
        }))
    ));
    assert_eq!(store.hot_row_count(&p1).await, 12);

    // 补齐业务消费回执，但尚未通过恢复演练（recovery_drill_verified == false）。
    store
        .verify_cold_archive_partition(
            p1.clone(),
            &cold,
            FactArchiveVerificationInput {
                outbox_published_verified: true,
                consumer_ack_verified: true,
                reconciliation_verified: true,
                sample_size: 4,
            },
        )
        .await
        .unwrap();
    // 门禁 4：缺少恢复演练 -> 阻断摘除。
    assert!(matches!(
        store
            .detach_verified_archive_partition(
                p1.clone(),
                &cold,
                FactArchiveDetachPolicy {
                    allow_physical_detach: true,
                    require_consumer_ack: true,
                    min_hot_retention_ms: retention_ms,
                    now_unix_ms: after_retention_now,
                    cold_read_probe_samples: 4,
                },
            )
            .await,
        Err(StorageError::Core(StoreError::FactArchiveDetachBlocked {
            reason: "recovery_drill_not_verified",
            ..
        }))
    ));

    // 执行真实可重新挂接备份恢复演练。
    let drilled = store
        .run_archive_recovery_drill(p1.clone(), &cold)
        .await
        .unwrap();
    assert!(drilled.recovery_drill_verified);

    // 门禁 5：保留期未满（按服务端 written_at 计算，哪怕 occurred_at 在十年前仍阻断！）。
    assert!(matches!(
        store
            .detach_verified_archive_partition(
                p1.clone(),
                &cold,
                FactArchiveDetachPolicy {
                    allow_physical_detach: true,
                    require_consumer_ack: true,
                    min_hot_retention_ms: retention_ms,
                    now_unix_ms: base_written_at + 12_000 + retention_ms - 1,
                    cold_read_probe_samples: 4,
                },
            )
            .await,
        Err(StorageError::Core(StoreError::FactArchiveDetachBlocked {
            reason: "hot_retention_not_elapsed",
            ..
        }))
    ));

    // 门禁 6：永久索引缺失 1 条 -> 立即拒绝摘除并保留热副本；重建索引后恢复完整。
    let missing_key = RecordKey::new("ledger_fact", "evt-05-\u{4e2d}\u{6587}").unwrap();
    assert!(store.remove_index_entry_for_fault_test(&missing_key).await);
    assert!(matches!(
        store
            .detach_verified_archive_partition(
                p1.clone(),
                &cold,
                FactArchiveDetachPolicy {
                    allow_physical_detach: true,
                    require_consumer_ack: true,
                    min_hot_retention_ms: retention_ms,
                    now_unix_ms: after_retention_now,
                    cold_read_probe_samples: 4,
                },
            )
            .await,
        Err(StorageError::Core(StoreError::FactArchiveIndexMissing {
            expected_rows: 12,
            indexed_rows: 11,
            ..
        }))
    ));
    assert_eq!(store.hot_row_count(&p1).await, 12);
    let repaired = store
        .rebuild_archive_index_from_cold_and_hot(&cold)
        .await
        .unwrap();
    assert_eq!(repaired.rebuilt_hot_entries, 1);

    // 门禁 7：摘除前冷副本突遭篡改 -> 冷读探针拦截，绝不释放热副本。
    fs::write(&cold_data_path, &tampered_bytes).unwrap();
    assert!(matches!(
        store
            .detach_verified_archive_partition(
                p1.clone(),
                &cold,
                FactArchiveDetachPolicy {
                    allow_physical_detach: true,
                    require_consumer_ack: true,
                    min_hot_retention_ms: retention_ms,
                    now_unix_ms: after_retention_now,
                    cold_read_probe_samples: 4,
                },
            )
            .await,
        Err(StorageError::Core(
            StoreError::FactArchiveIntegrityError { .. }
        ))
    ));
    assert_eq!(store.hot_row_count(&p1).await, 12);
    fs::write(&cold_data_path, &intact_cold_bytes).unwrap();

    // 全部门禁齐备 -> 摘除热副本成功，热表/热索引字节下降，冷副本字节保持，且重试幂等。
    let stats_before_detach = store.stats().await;
    assert_eq!(stats_before_detach.verified_cold_partitions, 1);
    assert_eq!(stats_before_detach.detached_cold_partitions, 0);
    assert!(stats_before_detach.hot_table_bytes > 0);
    assert!(stats_before_detach.hot_index_bytes > 0);
    assert!(stats_before_detach.cold_copy_bytes > 0);

    let detached = store
        .detach_verified_archive_partition(
            p1.clone(),
            &cold,
            FactArchiveDetachPolicy {
                allow_physical_detach: true,
                require_consumer_ack: true,
                min_hot_retention_ms: retention_ms,
                now_unix_ms: after_retention_now,
                cold_read_probe_samples: 4,
            },
        )
        .await
        .unwrap();
    assert!(!detached.already_detached);
    assert_eq!(detached.removed_hot_rows, 12);
    assert_eq!(
        detached.partition.state,
        FactArchivePartitionState::Detached
    );
    assert_eq!(store.hot_row_count(&p1).await, 0);

    let detached_retry = store
        .detach_verified_archive_partition(
            p1.clone(),
            &cold,
            FactArchiveDetachPolicy {
                allow_physical_detach: true,
                require_consumer_ack: true,
                min_hot_retention_ms: retention_ms,
                now_unix_ms: after_retention_now,
                cold_read_probe_samples: 4,
            },
        )
        .await
        .unwrap();
    assert!(detached_retry.already_detached);
    assert_eq!(detached_retry.removed_hot_rows, 0);

    let stats_after_detach = store.stats().await;
    assert_eq!(stats_after_detach.verified_cold_partitions, 1);
    assert_eq!(stats_after_detach.detached_cold_partitions, 1);
    assert!(stats_after_detach.hot_table_bytes < stats_before_detach.hot_table_bytes);
    assert!(stats_after_detach.hot_index_bytes < stats_before_detach.hot_index_bytes);
    assert_eq!(
        stats_after_detach.cold_copy_bytes,
        stats_before_detach.cold_copy_bytes
    );

    // 跨冷热透明读取：12 条已摘除记录全部经冷文件 O(1) 切片精确还原，p2 热记录同时可读。
    for i in 1..=12_u64 {
        let key = RecordKey::new("ledger_fact", format!("evt-{i:02}-\u{4e2d}\u{6587}")).unwrap();
        assert_eq!(
            store.index_entry(&key).await.unwrap().storage_tier,
            FactStorageTier::Cold
        );
        let loaded = store
            .load_archived_fact(&key, &cold)
            .await
            .unwrap()
            .expect("detached fact must be readable from cold store");
        assert_eq!(loaded.operation_id, format!("op-p1-{i:02}"));
        assert_eq!(loaded.payload, format!("gold={i}\0fact").into_bytes());
        assert_eq!(loaded.occurred_at_unix_ms, ancient_occurred_at + i);
        assert_eq!(loaded.written_at_unix_ms, base_written_at + i * 1_000);
    }
    let p2_loaded = store
        .load_archived_fact(&RecordKey::new("ledger_fact", "evt-p2-01").unwrap(), &cold)
        .await
        .unwrap()
        .expect("hot p2 fact must be readable");
    assert_eq!(p2_loaded.payload, b"p2-hot-fact");

    // 全局永久唯一键防复活：向新 open 分区 p2 再次写入已冷归档的 (namespace, record_key) 必触发冲突！
    assert!(matches!(
        store
            .append_hot_fact(
                p2.clone(),
                make_append(
                    "ledger_fact",
                    "evt-03-\u{4e2d}\u{6587}",
                    seal_ts + 500,
                    b"resurrect-attempt"
                ),
                "op-resurrect",
                seal_ts + 500,
            )
            .await,
        Err(StorageError::Core(StoreError::AppendRecordConflict { .. }))
    ));

    // 冷读遭篡改立即拦截，同时凭借完好的可重新挂接备份仍可将分区还原回热表！
    fs::write(&cold_data_path, &tampered_bytes).unwrap();
    assert!(matches!(
        store
            .load_archived_fact(
                &RecordKey::new("ledger_fact", "evt-01-\u{4e2d}\u{6587}").unwrap(),
                &cold
            )
            .await,
        Err(StorageError::Core(
            StoreError::FactArchiveIntegrityError { .. }
        ))
    ));

    let reattached = store
        .reattach_archive_partition(p1.clone(), &cold)
        .await
        .unwrap();
    assert!(!reattached.already_reattached);
    assert_eq!(reattached.restored_hot_rows, 12);
    assert_eq!(
        reattached.partition.state,
        FactArchivePartitionState::Verified
    );
    assert_eq!(store.hot_row_count(&p1).await, 12);
    let loaded_hot_again = store
        .load_archived_fact(
            &RecordKey::new("ledger_fact", "evt-01-\u{4e2d}\u{6587}").unwrap(),
            &cold,
        )
        .await
        .unwrap()
        .expect("reattached fact must be served from hot storage");
    assert_eq!(loaded_hot_again.payload, b"gold=1\0fact");
    assert_eq!(
        store
            .index_entry(&RecordKey::new("ledger_fact", "evt-01-\u{4e2d}\u{6587}").unwrap())
            .await
            .unwrap()
            .storage_tier,
        FactStorageTier::Hot
    );
}

#[tokio::test]
async fn backup_recovery_rebuilds_permanent_unique_index_from_cold_manifests_and_hot_table() {
    let temp = TempColdDir::new("rebuild");
    let cold = LocalFileColdStore::new(&temp.path).unwrap();
    let store = InMemoryFactArchiveStore::new();

    let p_cold = ArchivePartitionKey::new("arch-cold", 1).unwrap();
    let p_hot = ArchivePartitionKey::new("arch-hot", 1).unwrap();
    store.open_archive_partition(p_cold.clone()).await.unwrap();

    for i in 1..=5_u64 {
        store
            .append_hot_fact(
                p_cold.clone(),
                make_append(
                    "fact",
                    &format!("cold-{i}"),
                    1_700_000_000_000 + i,
                    b"cold-body",
                ),
                &format!("op-cold-{i}"),
                1_700_000_100_000 + i,
            )
            .await
            .unwrap();
    }
    store
        .seal_archive_partition(p_cold.clone(), p_hot.clone(), 1_700_000_200_000)
        .await
        .unwrap();
    for i in 1..=3_u64 {
        store
            .append_hot_fact(
                p_hot.clone(),
                make_append(
                    "fact",
                    &format!("hot-{i}"),
                    1_700_000_300_000 + i,
                    b"hot-body",
                ),
                &format!("op-hot-{i}"),
                1_700_000_300_000 + i,
            )
            .await
            .unwrap();
    }

    store
        .export_archive_partition_to_cold(p_cold.clone(), &cold)
        .await
        .unwrap();
    store
        .verify_cold_archive_partition(
            p_cold.clone(),
            &cold,
            FactArchiveVerificationInput {
                outbox_published_verified: true,
                consumer_ack_verified: true,
                reconciliation_verified: true,
                sample_size: 5,
            },
        )
        .await
        .unwrap();
    store
        .run_archive_recovery_drill(p_cold.clone(), &cold)
        .await
        .unwrap();
    store
        .detach_verified_archive_partition(
            p_cold.clone(),
            &cold,
            FactArchiveDetachPolicy {
                allow_physical_detach: true,
                require_consumer_ack: true,
                min_hot_retention_ms: 1_000,
                now_unix_ms: 1_700_000_500_000,
                cold_read_probe_samples: 5,
            },
        )
        .await
        .unwrap();

    // 模拟备份恢复后永久唯一索引与冷分区目录清空，仅剩热表行 + 冷副本清单文件。
    store
        .clear_index_and_detached_catalog_for_recovery_test()
        .await;
    assert!(
        store
            .index_entry(&RecordKey::new("fact", "cold-1").unwrap())
            .await
            .is_none()
    );
    assert!(
        store
            .index_entry(&RecordKey::new("fact", "hot-1").unwrap())
            .await
            .is_none()
    );

    let report = store
        .rebuild_archive_index_from_cold_and_hot(&cold)
        .await
        .unwrap();
    assert_eq!(report.verified_cold_partitions, 1);
    assert_eq!(report.rebuilt_cold_entries, 5);
    assert_eq!(report.rebuilt_hot_entries, 3);
    // 重建出的 detached 分区不伪造业务消费回执，重新挂接后若需消费回执仍须重新确认。
    let rebuilt_meta = store.partition_metadata(&p_cold).await.unwrap();
    assert_eq!(rebuilt_meta.state, FactArchivePartitionState::Detached);
    assert!(!rebuilt_meta.consumer_ack_verified);
    assert!(store.stats().await.hot_index_bytes > 0);

    // 全部 5 条冷事实与 3 条热事实可透明读回且永久唯一键防复活依然生效。
    for i in 1..=5_u64 {
        let key = RecordKey::new("fact", format!("cold-{i}")).unwrap();
        let loaded = store
            .load_archived_fact(&key, &cold)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded.payload, b"cold-body");
        assert_eq!(
            store.index_entry(&key).await.unwrap().storage_tier,
            FactStorageTier::Cold
        );
    }
    for i in 1..=3_u64 {
        let key = RecordKey::new("fact", format!("hot-{i}")).unwrap();
        let loaded = store
            .load_archived_fact(&key, &cold)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded.payload, b"hot-body");
        assert_eq!(
            store.index_entry(&key).await.unwrap().storage_tier,
            FactStorageTier::Hot
        );
    }
    assert!(matches!(
        store
            .append_hot_fact(
                p_hot,
                make_append("fact", "cold-2", 1_700_000_999_000, b"dup-after-rebuild"),
                "op-dup-after-rebuild",
                1_700_000_999_000,
            )
            .await,
        Err(StorageError::Core(StoreError::AppendRecordConflict { .. }))
    ));
}

#[tokio::test]
async fn legacy_append_records_consistent_snapshot_backfill_delta_catchup_and_fixed_cutover() {
    let temp = TempColdDir::new("backfill");
    let cold = LocalFileColdStore::new(&temp.path).unwrap();
    let store = InMemoryFactArchiveStore::new();

    // 1. 历史数据落在旧表 dbproxy_append_records（A, B, C）。
    for (k, op, ts) in [
        ("legacy-a", "op-leg-a", 1_700_000_001_000_u64),
        ("legacy-b", "op-leg-b", 1_700_000_002_000_u64),
        ("legacy-c", "op-leg-c", 1_700_000_003_000_u64),
    ] {
        store
            .insert_legacy_append_record(make_append("audit", k, ts, k.as_bytes()), op)
            .await
            .unwrap();
    }

    // 2. 捕获旧表一致快照，同时模拟快照回填期间旧表产生并发增量（D, E）。
    let consistent_snapshot = store.capture_legacy_append_snapshot().await;
    assert_eq!(consistent_snapshot.len(), 3);
    for (k, op, ts) in [
        ("legacy-d", "op-leg-d", 1_700_000_004_000_u64),
        ("legacy-e", "op-leg-e", 1_700_000_005_000_u64),
    ] {
        store
            .insert_legacy_append_record(make_append("audit", k, ts, k.as_bytes()), op)
            .await
            .unwrap();
    }

    // 3. 回填一致快照到 legacy-backfill 分区，再增量追平 D, E（重复追平幂等无重复）。
    let backfill_part = ArchivePartitionKey::new("legacy-backfill", 1).unwrap();
    let post_cutover_part = ArchivePartitionKey::new("hot-cutover-2026", 1).unwrap();
    store
        .open_archive_partition(backfill_part.clone())
        .await
        .unwrap();

    let snap_report = store
        .apply_legacy_snapshot_backfill(
            backfill_part.clone(),
            &consistent_snapshot,
            1_700_000_010_000,
        )
        .await
        .unwrap();
    assert_eq!(snap_report.scanned_rows, 3);
    assert_eq!(snap_report.inserted_rows, 3);

    let delta_report = store
        .catchup_legacy_append_delta(backfill_part.clone(), 1_700_000_011_000)
        .await
        .unwrap();
    assert_eq!(delta_report.scanned_rows, 2);
    assert_eq!(delta_report.inserted_rows, 2);

    let delta_retry = store
        .catchup_legacy_append_delta(backfill_part.clone(), 1_700_000_011_000)
        .await
        .unwrap();
    assert_eq!(delta_retry.scanned_rows, 0);
    assert_eq!(delta_retry.inserted_rows, 0);

    // 4. 按固定切换点封住 legacy-backfill 并切流至新分区 hot-cutover-2026。
    store
        .seal_archive_partition(
            backfill_part.clone(),
            post_cutover_part.clone(),
            1_700_000_020_000,
        )
        .await
        .unwrap();
    assert!(matches!(
        store
            .append_hot_fact(
                backfill_part.clone(),
                make_append("audit", "should-fail", 1_700_000_021_000, b"x"),
                "op-sealed-fail",
                1_700_000_021_000,
            )
            .await,
        Err(StorageError::Core(
            StoreError::FactArchivePartitionClosed { .. }
        ))
    ));

    for (k, op, ts) in [
        ("post-f", "op-post-f", 1_700_000_030_000_u64),
        ("post-g", "op-post-g", 1_700_000_031_000_u64),
    ] {
        let (part, outcome) = store
            .append_routed_hot_fact(make_append("audit", k, ts, k.as_bytes()), op, ts)
            .await
            .unwrap();
        assert_eq!(part, post_cutover_part);
        assert_eq!(outcome, AppendFactOutcome::Applied);
    }

    // 全部 7 条事实（快照 3 + 增量 2 + 切流后 2）均可读取，且尝试用旧键写新分区触发唯一冲突。
    for k in [
        "legacy-a", "legacy-b", "legacy-c", "legacy-d", "legacy-e", "post-f", "post-g",
    ] {
        let loaded = store
            .load_archived_fact(&RecordKey::new("audit", k).unwrap(), &cold)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded.payload, k.as_bytes());
    }
    assert!(matches!(
        store
            .append_routed_hot_fact(
                make_append("audit", "legacy-d", 1_700_000_099_000, b"dup-legacy"),
                "op-dup-legacy",
                1_700_000_099_000,
            )
            .await,
        Err(StorageError::Core(StoreError::AppendRecordConflict { .. }))
    ));
}

#[tokio::test]
async fn seal_rejects_non_open_successor_optional_consumer_ack_and_backup_tamper_guards() {
    let temp = TempColdDir::new("edge-guards");
    let cold = LocalFileColdStore::new(&temp.path).unwrap();
    let store = InMemoryFactArchiveStore::new();

    let p1 = ArchivePartitionKey::new("edge-2026-01", 1).unwrap();
    let p2 = ArchivePartitionKey::new("edge-2026-02", 1).unwrap();
    let p3 = ArchivePartitionKey::new("edge-2026-03", 1).unwrap();
    store.open_archive_partition(p1.clone()).await.unwrap();

    let base_ts = 1_780_000_000_000_u64;
    for i in 1..=3_u64 {
        store
            .append_hot_fact(
                p1.clone(),
                make_append("edge_fact", &format!("k-{i}"), base_ts, b"edge-payload"),
                &format!("op-edge-{i}"),
                base_ts + i * 1_000,
            )
            .await
            .unwrap();
    }

    // 未导出冷副本前不得执行恢复演练。
    assert!(matches!(
        store.run_archive_recovery_drill(p1.clone(), &cold).await,
        Err(StorageError::Core(
            StoreError::FactArchiveInvalidTransition { .. }
        ))
    ));

    // 封存 p1 打开 p2；随后尝试将 p2 封存并指向已 Sealed 的 p1，必须拒绝且保持 p2 为 Open。
    store
        .seal_archive_partition(p1.clone(), p2.clone(), base_ts + 5_000)
        .await
        .unwrap();
    assert!(matches!(
        store
            .seal_archive_partition(p2.clone(), p1.clone(), base_ts + 6_000)
            .await,
        Err(StorageError::Core(
            StoreError::FactArchiveInvalidTransition { .. }
        ))
    ));
    assert_eq!(
        store.partition_metadata(&p2).await.unwrap().state,
        FactArchivePartitionState::Open
    );
    assert_eq!(store.active_hot_partition().await, Some(p2.clone()));

    store
        .export_archive_partition_to_cold(p1.clone(), &cold)
        .await
        .unwrap();

    // 破坏可重新挂接备份数据文件 -> 独立冷校验与恢复演练都必须拒绝。
    let backup_data_path = temp.path.join("backup").join("edge-2026-01__g1.tzfa");
    let intact_backup = fs::read(&backup_data_path).unwrap();
    let mut bad_backup = intact_backup.clone();
    bad_backup[10] ^= 0xff;
    fs::write(&backup_data_path, &bad_backup).unwrap();
    assert!(matches!(
        store
            .verify_cold_archive_partition(
                p1.clone(),
                &cold,
                FactArchiveVerificationInput {
                    outbox_published_verified: true,
                    consumer_ack_verified: false,
                    reconciliation_verified: false,
                    sample_size: 3,
                },
            )
            .await,
        Err(StorageError::Core(
            StoreError::FactArchiveIntegrityError { .. }
        ))
    ));
    assert!(matches!(
        store.run_archive_recovery_drill(p1.clone(), &cold).await,
        Err(StorageError::Core(
            StoreError::FactArchiveIntegrityError { .. }
        ))
    ));
    fs::write(&backup_data_path, &intact_backup).unwrap();

    // 对账未完成时即使不要求业务消费回执也必须拒摘。
    store
        .verify_cold_archive_partition(
            p1.clone(),
            &cold,
            FactArchiveVerificationInput {
                outbox_published_verified: true,
                consumer_ack_verified: false,
                reconciliation_verified: false,
                sample_size: 3,
            },
        )
        .await
        .unwrap();
    store
        .run_archive_recovery_drill(p1.clone(), &cold)
        .await
        .unwrap();
    assert!(matches!(
        store
            .detach_verified_archive_partition(
                p1.clone(),
                &cold,
                FactArchiveDetachPolicy {
                    allow_physical_detach: true,
                    require_consumer_ack: false,
                    min_hot_retention_ms: 1_000,
                    now_unix_ms: base_ts + 50_000,
                    cold_read_probe_samples: 3,
                },
            )
            .await,
        Err(StorageError::Core(StoreError::FactArchiveDetachBlocked {
            reason: "reconciliation_not_verified",
            ..
        }))
    ));

    // 对账完成后，显式关闭 require_consumer_ack 允许摘除；随后备份损坏时 reattach 必拒，恢复备份后成功重挂。
    store
        .verify_cold_archive_partition(
            p1.clone(),
            &cold,
            FactArchiveVerificationInput {
                outbox_published_verified: true,
                consumer_ack_verified: false,
                reconciliation_verified: true,
                sample_size: 3,
            },
        )
        .await
        .unwrap();
    let detached = store
        .detach_verified_archive_partition(
            p1.clone(),
            &cold,
            FactArchiveDetachPolicy {
                allow_physical_detach: true,
                require_consumer_ack: false,
                min_hot_retention_ms: 1_000,
                now_unix_ms: base_ts + 50_000,
                cold_read_probe_samples: 3,
            },
        )
        .await
        .unwrap();
    assert_eq!(detached.removed_hot_rows, 3);
    assert_eq!(store.hot_row_count(&p1).await, 0);

    fs::write(&backup_data_path, &bad_backup).unwrap();
    assert!(matches!(
        store.reattach_archive_partition(p1.clone(), &cold).await,
        Err(StorageError::Core(
            StoreError::FactArchiveIntegrityError { .. }
        ))
    ));
    fs::write(&backup_data_path, &intact_backup).unwrap();

    let reattached = store
        .reattach_archive_partition(p1.clone(), &cold)
        .await
        .unwrap();
    assert_eq!(reattached.restored_hot_rows, 3);
    // 幂等重挂不重复恢复行。
    let reattached_again = store
        .reattach_archive_partition(p1.clone(), &cold)
        .await
        .unwrap();
    assert!(reattached_again.already_reattached);
    assert_eq!(reattached_again.restored_hot_rows, 0);

    // 验证空分区也能正常封存到 p3。
    let sealed_p2 = store
        .seal_archive_partition(p2, p3.clone(), base_ts + 60_000)
        .await
        .unwrap();
    assert_eq!(sealed_p2.next_open.partition_id, p3.partition_id);
}

async fn pg_fixture() -> (PostgresSnapshotStore, PostgresSnapshotStore, Client) {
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
    (store, maintenance, sql)
}

#[tokio::test]
#[ignore = "fresh isolated PG; migration 019 triggers, 5-stage archive, detach, cold read, reattach, and rebuild"]
async fn postgres_immutable_fact_archive_triggers_five_stage_detach_cold_read_and_rebuild() {
    let temp = TempColdDir::new("pg-archive");
    let cold = LocalFileColdStore::new(&temp.path).unwrap();
    let (mut store, maintenance, sql) = pg_fixture().await;

    let p1 = ArchivePartitionKey::new("pg-arch-2026-01", 1).unwrap();
    let p2 = ArchivePartitionKey::new("pg-arch-2026-02", 1).unwrap();
    store.open_archive_partition(p1.clone()).await.unwrap();

    let written_at = 1_770_000_000_000_u64;
    for i in 1..=4_u64 {
        let outcome = store
            .append_hot_fact(
                p1.clone(),
                make_append(
                    "pg_fact",
                    &format!("k-{i}"),
                    1_600_000_000_000 + i,
                    b"pg-fact",
                ),
                &format!("pg-fact-op-{i}"),
                written_at + i * 1_000,
            )
            .await
            .unwrap();
        assert_eq!(outcome, AppendFactOutcome::Applied);
    }

    // 不可变触发器必须拦截业务对热事实表与永久索引的 UPDATE / DELETE / TRUNCATE。
    assert!(
        sql.execute(
            "UPDATE dbproxy_append_fact_hot_entries SET payload = '\\x00' WHERE namespace = 'pg_fact' AND record_key = 'k-1'",
            &[],
        )
        .await
        .is_err()
    );
    assert!(
        sql.execute(
            "DELETE FROM dbproxy_append_fact_hot_entries WHERE namespace = 'pg_fact' AND record_key = 'k-1'",
            &[],
        )
        .await
        .is_err()
    );
    assert!(
        sql.execute(
            "DELETE FROM dbproxy_fact_archive_index WHERE namespace = 'pg_fact' AND record_key = 'k-1'",
            &[],
        )
        .await
        .is_err()
    );
    // 即便手动打开事务局部摘除开关，未验证分区的删除仍须被数据库触发器拦截。
    assert!(
        sql.batch_execute(
            "BEGIN; SELECT set_config('dbproxy.fact_archive_controlled_detach', 'on', true); DELETE FROM dbproxy_append_fact_hot_entries WHERE namespace = 'pg_fact' AND record_key = 'k-1'; COMMIT;",
        )
        .await
        .is_err()
    );
    let _ = sql.batch_execute("ROLLBACK").await;

    // 老化 claim 后运行原有 TTL 退休：引用永久索引的操作号绝不得被退休。
    sql.execute(
        "UPDATE dbproxy_operation_claims SET claimed_at = clock_timestamp() - interval '60 days' WHERE operation_id = 'pg-fact-op-1'",
        &[],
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

    store
        .seal_archive_partition(p1.clone(), p2.clone(), written_at + 10_000)
        .await
        .unwrap();
    store
        .export_archive_partition_to_cold(p1.clone(), &cold)
        .await
        .unwrap();
    store
        .verify_cold_archive_partition(
            p1.clone(),
            &cold,
            FactArchiveVerificationInput {
                outbox_published_verified: true,
                consumer_ack_verified: true,
                reconciliation_verified: true,
                sample_size: 4,
            },
        )
        .await
        .unwrap();
    store
        .run_archive_recovery_drill(p1.clone(), &cold)
        .await
        .unwrap();
    let detached = store
        .detach_verified_archive_partition(
            p1.clone(),
            &cold,
            FactArchiveDetachPolicy {
                allow_physical_detach: true,
                require_consumer_ack: true,
                min_hot_retention_ms: 1_000,
                now_unix_ms: written_at + 50_000,
                cold_read_probe_samples: 4,
            },
        )
        .await
        .unwrap();
    assert_eq!(detached.removed_hot_rows, 4);

    // 透明冷读 + 防复活 + 重新挂接 + 实际表/索引/冷字节统计。
    let loaded = store
        .load_archived_fact(&RecordKey::new("pg_fact", "k-2").unwrap(), &cold)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded.payload, b"pg-fact");
    assert!(matches!(
        store
            .append_hot_fact(
                p2,
                make_append("pg_fact", "k-2", written_at + 60_000, b"resurrect"),
                "pg-fact-resurrect",
                written_at + 60_000,
            )
            .await,
        Err(StorageError::Core(StoreError::AppendRecordConflict { .. }))
    ));
    let stats = maintenance.fact_archive_stats().await.unwrap();
    assert_eq!(stats.verified_cold_partitions, 1);
    assert_eq!(stats.detached_cold_partitions, 1);
    assert!(stats.cold_copy_bytes > 0);

    let reattached = store.reattach_archive_partition(p1, &cold).await.unwrap();
    assert_eq!(reattached.restored_hot_rows, 4);

    // 幂等索引重建核验：冷清单与现存热表完全对账通过，不产生冲突或重复条目。
    let rebuilt = store
        .rebuild_archive_index_from_cold_and_hot(&cold)
        .await
        .unwrap();
    assert_eq!(rebuilt.verified_cold_partitions, 1);
    assert_eq!(rebuilt.rebuilt_hot_entries, 0);
    assert_eq!(rebuilt.rebuilt_cold_entries, 0);
}

#[tokio::test]
async fn memory_detach_rejects_cold_copy_tampered_between_probe_and_commit() {
    for (label, mode) in [
        ("mem-mid-delete", MidDetachTamperMode::DeleteColdData),
        ("mem-mid-corrupt", MidDetachTamperMode::CorruptColdData),
    ] {
        let temp = TempColdDir::new(label);
        let cold = LocalFileColdStore::new(&temp.path).unwrap();
        let store = InMemoryFactArchiveStore::new();
        let p1 = ArchivePartitionKey::new(format!("{label}-p1"), 1).unwrap();
        let p2 = ArchivePartitionKey::new(format!("{label}-p2"), 1).unwrap();
        store.open_archive_partition(p1.clone()).await.unwrap();

        let written_at = 1_771_000_000_000_u64;
        for i in 1..=3_u64 {
            store
                .append_hot_fact(
                    p1.clone(),
                    make_append("mid_tamper", &format!("k-{i}"), written_at + i, b"intact"),
                    &format!("{label}-op-{i}"),
                    written_at + i * 1_000,
                )
                .await
                .unwrap();
        }
        store
            .seal_archive_partition(p1.clone(), p2, written_at + 10_000)
            .await
            .unwrap();
        store
            .export_archive_partition_to_cold(p1.clone(), &cold)
            .await
            .unwrap();
        store
            .verify_cold_archive_partition(
                p1.clone(),
                &cold,
                FactArchiveVerificationInput {
                    outbox_published_verified: true,
                    consumer_ack_verified: true,
                    reconciliation_verified: true,
                    sample_size: 3,
                },
            )
            .await
            .unwrap();
        store
            .run_archive_recovery_drill(p1.clone(), &cold)
            .await
            .unwrap();

        let tampering = MidDetachTamperingColdStore::new(
            LocalFileColdStore::new(&temp.path).unwrap(),
            temp.path.clone(),
            2,
            mode,
        );
        let err = store
            .detach_verified_archive_partition(
                p1.clone(),
                &tampering,
                FactArchiveDetachPolicy {
                    allow_physical_detach: true,
                    require_consumer_ack: true,
                    min_hot_retention_ms: 1_000,
                    now_unix_ms: written_at + 50_000,
                    cold_read_probe_samples: 2,
                },
            )
            .await;
        assert!(
            tampering.did_tamper(),
            "fault injector must trigger between out-of-tx probe and in-lock verification"
        );
        assert!(
            matches!(
                err,
                Err(StorageError::Core(
                    StoreError::FactArchiveIntegrityError { .. }
                ))
            ),
            "unexpected detach outcome for {label}: {err:?}"
        );
        // 热副本必须完整保留，分区仍处于 verified 状态，且所有事实仍可从热层正常读取。
        assert_eq!(store.hot_row_count(&p1).await, 3);
        let part = store.partition_metadata(&p1).await.unwrap();
        assert_eq!(part.state, FactArchivePartitionState::Verified);
        let loaded = store
            .load_archived_fact(&RecordKey::new("mid_tamper", "k-2").unwrap(), &cold)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded.payload, b"intact");
    }
}

#[tokio::test]
#[ignore = "fresh isolated PG; P2-B8(a) cold copy deleted/tampered between out-of-tx probe and in-tx secondary verification"]
async fn postgres_detach_rejects_cold_copy_tampered_between_probe_and_commit() {
    let (mut store, _maintenance, sql) = pg_fixture().await;

    for (label, mode) in [
        ("pg-mid-delete", MidDetachTamperMode::DeleteColdData),
        ("pg-mid-corrupt", MidDetachTamperMode::CorruptColdData),
    ] {
        let temp = TempColdDir::new(label);
        let cold = LocalFileColdStore::new(&temp.path).unwrap();
        let p1 = ArchivePartitionKey::new(format!("{label}-2026-01"), 1).unwrap();
        let p2 = ArchivePartitionKey::new(format!("{label}-2026-02"), 1).unwrap();
        store.open_archive_partition(p1.clone()).await.unwrap();

        let written_at = 1_772_000_000_000_u64;
        for i in 1..=3_u64 {
            store
                .append_hot_fact(
                    p1.clone(),
                    make_append(label, &format!("k-{i}"), written_at + i, b"pg-intact"),
                    &format!("{label}-op-{i}"),
                    written_at + i * 1_000,
                )
                .await
                .unwrap();
        }
        store
            .seal_archive_partition(p1.clone(), p2, written_at + 10_000)
            .await
            .unwrap();
        store
            .export_archive_partition_to_cold(p1.clone(), &cold)
            .await
            .unwrap();
        store
            .verify_cold_archive_partition(
                p1.clone(),
                &cold,
                FactArchiveVerificationInput {
                    outbox_published_verified: true,
                    consumer_ack_verified: true,
                    reconciliation_verified: true,
                    sample_size: 3,
                },
            )
            .await
            .unwrap();
        store
            .run_archive_recovery_drill(p1.clone(), &cold)
            .await
            .unwrap();

        let tampering = MidDetachTamperingColdStore::new(
            LocalFileColdStore::new(&temp.path).unwrap(),
            temp.path.clone(),
            2,
            mode,
        );
        let err = store
            .detach_verified_archive_partition(
                p1.clone(),
                &tampering,
                FactArchiveDetachPolicy {
                    allow_physical_detach: true,
                    require_consumer_ack: true,
                    min_hot_retention_ms: 1_000,
                    now_unix_ms: written_at + 50_000,
                    cold_read_probe_samples: 2,
                },
            )
            .await;
        assert!(
            tampering.did_tamper(),
            "PG fault injector must trigger between out-of-tx probe and in-tx verification"
        );
        assert!(
            matches!(
                err,
                Err(StorageError::Core(
                    StoreError::FactArchiveIntegrityError { .. }
                ))
            ),
            "unexpected PG detach outcome for {label}: {err:?}"
        );

        let hot_rows: i64 = sql
            .query_one(
                "SELECT count(*) FROM dbproxy_append_fact_hot_entries WHERE partition_id = $1 AND partition_generation = 1",
                &[&p1.partition_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(hot_rows, 3, "hot rows must remain intact after rollback");
        let state_str: String = sql
            .query_one(
                "SELECT state FROM dbproxy_fact_archive_partitions WHERE partition_id = $1 AND partition_generation = 1",
                &[&p1.partition_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(state_str, "verified");
    }
}

#[tokio::test]
#[ignore = "fresh isolated PG; P2-B8(b) backfill_legacy_append_records interleaved with concurrent CommitRecords"]
async fn postgres_backfill_legacy_append_records_interleaved_with_concurrent_commit_records() {
    let url = std::env::var("DBPROXY_TEST_POSTGRES_URL").unwrap();
    let (mut store, _maintenance, sql) = pg_fixture().await;
    let ns = "pg_b8b_legacy";
    let backfill_part = ArchivePartitionKey::new("pg-b8b-backfill-2026", 1).unwrap();
    store
        .open_archive_partition(backfill_part.clone())
        .await
        .unwrap();

    // 1. 先通过旧 CommitRecords 写入 10 条历史 append_records。
    for i in 1..=10_u64 {
        store
            .commit_records(
                MultiRecordTransactionalWrite {
                    operation_id: format!("b8b-seed-op-{i}"),
                    writes: vec![TransactionalRecordWrite {
                        record: RecordKey::new(ns, format!("snap-seed-{i}")).unwrap(),
                        schema: "snap.v1".into(),
                        schema_version: 1,
                        expected_revision: Revision(0),
                        payload: format!("seed-{i}").into_bytes(),
                        updated_at_unix_ms: 1_773_000_000_000 + i,
                    }],
                    result: b"seed".to_vec(),
                },
                CommitEffects {
                    appends: vec![make_append(
                        ns,
                        &format!("append-seed-{i:03}"),
                        1_773_000_000_000 + i,
                        format!("payload-seed-{i}").as_bytes(),
                    )],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }

    // 2. 并发启动 4 路 CommitRecords 持续追加新旧表事实，同时交错执行多轮 backfill_legacy_append_records。
    let url_arc = Arc::new(url);
    let barrier = Arc::new(tokio::sync::Barrier::new(5));
    let mut writers = Vec::new();
    for worker in 0..4_u64 {
        let pg_url = Arc::clone(&url_arc);
        let b = Arc::clone(&barrier);
        writers.push(tokio::spawn(async move {
            let mut conn = PostgresSnapshotStore::connect_existing(&pg_url)
                .await
                .unwrap();
            b.wait().await;
            for step in 1..=8_u64 {
                conn.commit_records(
                    MultiRecordTransactionalWrite {
                        operation_id: format!("b8b-live-op-{worker}-{step}"),
                        writes: vec![TransactionalRecordWrite {
                            record: RecordKey::new(ns, format!("snap-live-{worker}-{step}"))
                                .unwrap(),
                            schema: "snap.v1".into(),
                            schema_version: 1,
                            expected_revision: Revision(0),
                            payload: format!("live-{worker}-{step}").into_bytes(),
                            updated_at_unix_ms: 1_773_000_100_000 + worker * 100 + step,
                        }],
                        result: b"live".to_vec(),
                    },
                    CommitEffects {
                        appends: vec![make_append(
                            ns,
                            &format!("append-live-{worker}-{step:03}"),
                            1_773_000_100_000 + worker * 100 + step,
                            format!("payload-live-{worker}-{step}").as_bytes(),
                        )],
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            }
        }));
    }

    let b_bf = Arc::clone(&barrier);
    let bf_part = backfill_part.clone();
    let backfill_task = tokio::spawn(async move {
        b_bf.wait().await;
        let mut total_inserted = 0_u64;
        for round in 0..6_u64 {
            let rep = store
                .backfill_legacy_append_records(bf_part.clone(), 1_773_000_500_000 + round * 1_000)
                .await
                .unwrap();
            total_inserted += rep.inserted_rows;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        (store, total_inserted)
    });

    tokio::time::timeout(Duration::from_secs(20), async {
        for w in writers {
            w.await.unwrap();
        }
    })
    .await
    .expect("concurrent CommitRecords writers must finish without deadlock");

    let (mut store, during_inserted) = tokio::time::timeout(Duration::from_secs(20), backfill_task)
        .await
        .expect("concurrent backfill_legacy_append_records must finish without deadlock")
        .unwrap();

    // 3. 写入结束后执行一次追平回填，再执行一次空跑校验幂等性。
    let catchup = store
        .backfill_legacy_append_records(backfill_part.clone(), 1_773_000_600_000)
        .await
        .unwrap();
    let total_backfilled = during_inserted + catchup.inserted_rows;

    let idempotent_noop = store
        .backfill_legacy_append_records(backfill_part.clone(), 1_773_000_700_000)
        .await
        .unwrap();
    assert_eq!(idempotent_noop.scanned_rows, 0);
    assert_eq!(idempotent_noop.inserted_rows, 0);

    // 4. 逐条核对旧表 dbproxy_append_records 与永久索引/热表 100% 一致（10 seed + 4*8 live = 42 条）。
    let expected_total = 10_i64 + 4 * 8;
    let legacy_count: i64 = sql
        .query_one(
            "SELECT count(*) FROM dbproxy_append_records WHERE namespace = $1",
            &[&ns],
        )
        .await
        .unwrap()
        .get(0);
    let indexed_count: i64 = sql
        .query_one(
            "SELECT count(*) FROM dbproxy_fact_archive_index WHERE namespace = $1",
            &[&ns],
        )
        .await
        .unwrap()
        .get(0);
    let hot_count: i64 = sql
        .query_one(
            "SELECT count(*) FROM dbproxy_append_fact_hot_entries WHERE namespace = $1",
            &[&ns],
        )
        .await
        .unwrap()
        .get(0);
    let mismatched_count: i64 = sql
        .query_one(
            r#"
SELECT count(*)
FROM dbproxy_append_records AS a
LEFT JOIN dbproxy_append_fact_hot_entries AS h
  ON h.namespace = a.namespace AND h.record_key = a.record_key
WHERE a.namespace = $1
  AND (h.record_key IS NULL OR h.payload <> a.payload OR h.operation_id <> a.operation_id)
"#,
            &[&ns],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(legacy_count, expected_total);
    assert_eq!(indexed_count, expected_total);
    assert_eq!(hot_count, expected_total);
    assert_eq!(mismatched_count, 0);
    assert!(total_backfilled >= expected_total as u64);
}
