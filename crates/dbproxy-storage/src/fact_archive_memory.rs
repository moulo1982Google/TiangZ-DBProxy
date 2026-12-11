//! 与 PostgreSQL 迁移 019 100% 语义同构的内存不可变事实冷热归档模型，
//! 配合真实 [`FactColdStore`]（如 [`LocalFileColdStore`]）支撑无容器全链端到端验收。
//! Semantically isomorphic in-memory model of migration 019 paired with a real [`FactColdStore`].

use std::collections::{BTreeMap, HashMap, HashSet};

use tiangz_dbproxy_core::{
    AppendFactOutcome, AppendRecord, ArchivePartitionKey, DetachPartitionOutcome,
    FACT_ARCHIVE_MANIFEST_SCHEMA_VERSION, FactArchiveDetachPolicy, FactArchiveIndexEntry,
    FactArchiveIndexRebuildReport, FactArchiveManifest, FactArchivePartitionMetadata,
    FactArchivePartitionState, FactArchiveRecord, FactArchiveStats, FactArchiveVerificationInput,
    FactStorageTier, LegacyBackfillReport, ReattachPartitionOutcome, RecordKey,
    SealPartitionOutcome, StoreError, VerifyColdPartitionOutcome, decode_cold_fact_frame,
    parse_digest_hex,
};
use tokio::sync::Mutex;

use crate::{
    FactColdStore, LocalFileColdStore, StorageError,
    fact_archive::{
        build_cold_partition_artifacts, estimate_hot_index_bytes, estimate_hot_row_bytes,
        estimate_permanent_index_entry_bytes, select_sample_indices,
        verify_backup_artifacts_for_reattach, verify_cold_artifacts_independently,
    },
};

#[derive(Clone, Debug)]
struct LegacyAppendRow {
    append: AppendRecord,
    operation_id: String,
}

#[derive(Default)]
struct ArchiveInner {
    partitions: BTreeMap<ArchivePartitionKey, FactArchivePartitionMetadata>,
    index: HashMap<RecordKey, FactArchiveIndexEntry>,
    hot_entries: HashMap<(ArchivePartitionKey, RecordKey), FactArchiveRecord>,
    operation_claims: HashMap<String, &'static str>,
    /// 模拟 `dbproxy_outbox`：记录各 `operation_id` 尚未发布（`published_at IS NULL`）的事件数。
    unpublished_outbox_counts: HashMap<String, u64>,
    /// 模拟既有不可变表 `dbproxy_append_records`，用于验证一致快照回填 + 增量追平 + 固定切换点。
    legacy_append_records: HashMap<RecordKey, LegacyAppendRow>,
    /// 固定切换点激活后，新写直达当前 `open` 分区，旧表冻结回填收尾。
    active_hot_partition: Option<ArchivePartitionKey>,
}

/// 内存同构不可变事实归档存储引擎（配合真实冷副本存储执行全部五阶段与故障演练）。
/// In-memory semantically isomorphic immutable fact archive engine paired with a real cold store.
#[derive(Default)]
pub struct InMemoryFactArchiveStore {
    inner: Mutex<ArchiveInner>,
}

impl InMemoryFactArchiveStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// 模拟旧表 `dbproxy_append_records` 写入（切流前历史事实或快照期间并发增量）。
    /// Inserts one legacy append record into simulated `dbproxy_append_records`.
    pub async fn insert_legacy_append_record(
        &self,
        append: AppendRecord,
        operation_id: impl Into<String>,
    ) -> Result<(), StorageError> {
        let operation_id = operation_id.into();
        append.record.validate()?;
        tiangz_dbproxy_core::validate_persisted_text(
            &operation_id,
            StoreError::EmptyOperationId,
            "operation_id contains NUL",
        )?;
        let mut state = self.inner.lock().await;
        if state.legacy_append_records.contains_key(&append.record) {
            return Err(StoreError::AppendRecordConflict {
                record: append.record,
            }
            .into());
        }
        state
            .operation_claims
            .entry(operation_id.clone())
            .or_insert("multi");
        state.legacy_append_records.insert(
            append.record.clone(),
            LegacyAppendRow {
                append,
                operation_id,
            },
        );
        Ok(())
    }

    /// 模拟某 `operation_id` 存在未发布 outbox 事件（或已全部发布清零），验证未投递 outbox 阻断摘除。
    /// Sets unpublished outbox event count for `operation_id` (0 means all delivered).
    pub async fn set_unpublished_outbox_count(&self, operation_id: &str, count: u64) {
        let mut state = self.inner.lock().await;
        if count == 0 {
            state.unpublished_outbox_counts.remove(operation_id);
        } else {
            state
                .unpublished_outbox_counts
                .insert(operation_id.to_string(), count);
        }
    }

    /// 故障测试专用：模拟永久索引丢失一条或全部条目（用于验证索引缺失阻断摘除与备份重建目录）。
    /// Fault-test helper simulating missing permanent index entries.
    pub async fn remove_index_entry_for_fault_test(&self, record: &RecordKey) -> bool {
        self.inner.lock().await.index.remove(record).is_some()
    }

    /// 故障测试专用：清空永久索引与分区目录（模拟备份恢复后从冷副本清单 + 热表重建目录）。
    /// Fault-test helper clearing the permanent index and detached partition catalog for rebuild tests.
    pub async fn clear_index_and_detached_catalog_for_recovery_test(&self) {
        let mut state = self.inner.lock().await;
        state.index.clear();
        state
            .partitions
            .retain(|_, meta| meta.state != FactArchivePartitionState::Detached);
    }

    /// 导出当前旧表 `dbproxy_append_records` 的一致只读快照（用于模拟快照回填期间并发产生增量写入）。
    /// Captures a consistent read snapshot of simulated `dbproxy_append_records`.
    pub async fn capture_legacy_append_snapshot(&self) -> Vec<(RecordKey, AppendRecord, String)> {
        let state = self.inner.lock().await;
        let mut rows: Vec<(RecordKey, AppendRecord, String)> = state
            .legacy_append_records
            .iter()
            .map(|(k, v)| (k.clone(), v.append.clone(), v.operation_id.clone()))
            .collect();
        rows.sort_by(|a, b| {
            a.0.namespace
                .cmp(&b.0.namespace)
                .then_with(|| a.0.key.cmp(&b.0.key))
        });
        rows
    }

    /// 将已捕获的旧表一致快照回填到指定 `open` 分区，同时写入永久索引。
    /// Backfills a previously captured consistent legacy snapshot into the target `open` partition.
    pub async fn apply_legacy_snapshot_backfill(
        &self,
        target_partition: ArchivePartitionKey,
        snapshot: &[(RecordKey, AppendRecord, String)],
        assigned_written_at_unix_ms: u64,
    ) -> Result<LegacyBackfillReport, StorageError> {
        target_partition.validate_persisted()?;
        let mut state = self.inner.lock().await;
        let meta = state.partitions.get(&target_partition).ok_or_else(|| {
            StoreError::FactArchivePartitionNotFound {
                partition_id: target_partition.partition_id.clone(),
                partition_generation: target_partition.partition_generation,
            }
        })?;
        if meta.state != FactArchivePartitionState::Open {
            return Err(StoreError::FactArchivePartitionClosed {
                partition_id: target_partition.partition_id,
                partition_generation: target_partition.partition_generation,
                state: meta.state.as_str(),
            }
            .into());
        }
        let mut report = LegacyBackfillReport {
            scanned_rows: snapshot.len() as u64,
            ..Default::default()
        };
        for (_, append, op_id) in snapshot {
            let fact =
                FactArchiveRecord::from_append(append.clone(), op_id, assigned_written_at_unix_ms)?;
            match insert_hot_fact_in_memory(&mut state, &target_partition, fact)? {
                AppendFactOutcome::Applied => report.inserted_rows += 1,
                AppendFactOutcome::Duplicate => report.already_indexed_rows += 1,
            }
        }
        Ok(report)
    }

    /// 增量追平旧表中尚未进入永久索引的新增事实到指定 `open` 分区。
    /// Catches up any legacy `dbproxy_append_records` rows inserted after the initial snapshot.
    pub async fn catchup_legacy_append_delta(
        &self,
        target_partition: ArchivePartitionKey,
        assigned_written_at_unix_ms: u64,
    ) -> Result<LegacyBackfillReport, StorageError> {
        target_partition.validate_persisted()?;
        let mut state = self.inner.lock().await;
        let meta = state.partitions.get(&target_partition).ok_or_else(|| {
            StoreError::FactArchivePartitionNotFound {
                partition_id: target_partition.partition_id.clone(),
                partition_generation: target_partition.partition_generation,
            }
        })?;
        if meta.state != FactArchivePartitionState::Open {
            return Err(StoreError::FactArchivePartitionClosed {
                partition_id: target_partition.partition_id,
                partition_generation: target_partition.partition_generation,
                state: meta.state.as_str(),
            }
            .into());
        }
        let mut delta: Vec<LegacyAppendRow> = state
            .legacy_append_records
            .iter()
            .filter(|(k, _)| !state.index.contains_key(*k))
            .map(|(_, row)| row.clone())
            .collect();
        delta.sort_by(|a, b| {
            a.append
                .record
                .namespace
                .cmp(&b.append.record.namespace)
                .then_with(|| a.append.record.key.cmp(&b.append.record.key))
        });
        let mut report = LegacyBackfillReport {
            scanned_rows: delta.len() as u64,
            ..Default::default()
        };
        for row in delta {
            let fact = FactArchiveRecord::from_append(
                row.append,
                row.operation_id,
                assigned_written_at_unix_ms,
            )?;
            match insert_hot_fact_in_memory(&mut state, &target_partition, fact)? {
                AppendFactOutcome::Applied => report.inserted_rows += 1,
                AppendFactOutcome::Duplicate => report.already_indexed_rows += 1,
            }
        }
        Ok(report)
    }

    pub async fn open_archive_partition(
        &self,
        partition: ArchivePartitionKey,
    ) -> Result<FactArchivePartitionMetadata, StorageError> {
        partition.validate_persisted()?;
        let mut state = self.inner.lock().await;
        let meta = state
            .partitions
            .entry(partition.clone())
            .or_insert_with(|| FactArchivePartitionMetadata {
                partition_id: partition.partition_id.clone(),
                partition_generation: partition.partition_generation,
                state: FactArchivePartitionState::Open,
                schema_version: FACT_ARCHIVE_MANIFEST_SCHEMA_VERSION,
                min_written_at_unix_ms: None,
                max_written_at_unix_ms: None,
                row_count: 0,
                payload_bytes: 0,
                manifest_sha256: None,
                cold_manifest_uri: None,
                reattachable_backup_uri: None,
                outbox_published_verified: false,
                consumer_ack_verified: false,
                reconciliation_verified: false,
                recovery_drill_verified: false,
                hot_table_bytes: 0,
                hot_index_bytes: 0,
                cold_copy_bytes: 0,
                sealed_at_unix_ms: None,
            })
            .clone();
        if meta.state != FactArchivePartitionState::Open {
            return Err(StoreError::FactArchiveInvalidTransition {
                partition_id: partition.partition_id,
                partition_generation: partition.partition_generation,
                from: meta.state.as_str(),
                to: FactArchivePartitionState::Open.as_str(),
            }
            .into());
        }
        state.active_hot_partition = Some(partition);
        Ok(meta)
    }

    /// 返回当前切流激活的热分区键。
    /// Returns the currently routed open hot partition key, if any.
    pub async fn active_hot_partition(&self) -> Option<ArchivePartitionKey> {
        self.inner.lock().await.active_hot_partition.clone()
    }

    pub async fn append_hot_fact(
        &self,
        partition: ArchivePartitionKey,
        append: AppendRecord,
        operation_id: &str,
        written_at_unix_ms: u64,
    ) -> Result<AppendFactOutcome, StorageError> {
        partition.validate_persisted()?;
        let fact = FactArchiveRecord::from_append(append, operation_id, written_at_unix_ms)?;
        let mut state = self.inner.lock().await;
        let meta = state.partitions.get(&partition).ok_or_else(|| {
            StoreError::FactArchivePartitionNotFound {
                partition_id: partition.partition_id.clone(),
                partition_generation: partition.partition_generation,
            }
        })?;
        if meta.state != FactArchivePartitionState::Open {
            return Err(StoreError::FactArchivePartitionClosed {
                partition_id: partition.partition_id,
                partition_generation: partition.partition_generation,
                state: meta.state.as_str(),
            }
            .into());
        }
        insert_hot_fact_in_memory(&mut state, &partition, fact)
    }

    /// 按当前激活路由写入新热事实（验证固定切换点后新写自动路由新分区）。
    /// Routes a new hot fact write to the currently active `open` partition.
    pub async fn append_routed_hot_fact(
        &self,
        append: AppendRecord,
        operation_id: &str,
        written_at_unix_ms: u64,
    ) -> Result<(ArchivePartitionKey, AppendFactOutcome), StorageError> {
        let active = self
            .active_hot_partition()
            .await
            .ok_or(StoreError::InvalidField(
                "no active open hot archive partition configured",
            ))?;
        let outcome = self
            .append_hot_fact(active.clone(), append, operation_id, written_at_unix_ms)
            .await?;
        Ok((active, outcome))
    }

    pub async fn seal_archive_partition(
        &self,
        current: ArchivePartitionKey,
        next_open: ArchivePartitionKey,
        sealed_at_unix_ms: u64,
    ) -> Result<SealPartitionOutcome, StorageError> {
        current.validate_persisted()?;
        next_open.validate_persisted()?;
        if current == next_open {
            return Err(StoreError::InvalidField(
                "next_open partition must differ from sealed partition",
            )
            .into());
        }
        tiangz_dbproxy_core::validate_persisted_i64(
            sealed_at_unix_ms,
            "sealed_at_unix_ms exceeds i64::MAX",
        )?;
        let mut state = self.inner.lock().await;
        let current_state = state
            .partitions
            .get(&current)
            .ok_or_else(|| StoreError::FactArchivePartitionNotFound {
                partition_id: current.partition_id.clone(),
                partition_generation: current.partition_generation,
            })?
            .state;
        let already_sealed = match current_state {
            FactArchivePartitionState::Open => {
                if let Some(existing_next) = state.partitions.get(&next_open)
                    && existing_next.state != FactArchivePartitionState::Open
                {
                    return Err(StoreError::FactArchiveInvalidTransition {
                        partition_id: next_open.partition_id,
                        partition_generation: next_open.partition_generation,
                        from: existing_next.state.as_str(),
                        to: FactArchivePartitionState::Open.as_str(),
                    }
                    .into());
                }
                false
            }
            FactArchivePartitionState::Sealed => true,
            other => {
                return Err(StoreError::FactArchiveInvalidTransition {
                    partition_id: current.partition_id,
                    partition_generation: current.partition_generation,
                    from: other.as_str(),
                    to: FactArchivePartitionState::Sealed.as_str(),
                }
                .into());
            }
        };
        if !already_sealed {
            let meta = state.partitions.get_mut(&current).unwrap();
            meta.state = FactArchivePartitionState::Sealed;
            meta.sealed_at_unix_ms = Some(sealed_at_unix_ms);
        }
        let sealed = state.partitions.get(&current).unwrap().clone();
        let next_meta = state
            .partitions
            .entry(next_open.clone())
            .or_insert_with(|| FactArchivePartitionMetadata {
                partition_id: next_open.partition_id.clone(),
                partition_generation: next_open.partition_generation,
                state: FactArchivePartitionState::Open,
                schema_version: FACT_ARCHIVE_MANIFEST_SCHEMA_VERSION,
                min_written_at_unix_ms: None,
                max_written_at_unix_ms: None,
                row_count: 0,
                payload_bytes: 0,
                manifest_sha256: None,
                cold_manifest_uri: None,
                reattachable_backup_uri: None,
                outbox_published_verified: false,
                consumer_ack_verified: false,
                reconciliation_verified: false,
                recovery_drill_verified: false,
                hot_table_bytes: 0,
                hot_index_bytes: 0,
                cold_copy_bytes: 0,
                sealed_at_unix_ms: None,
            })
            .clone();
        if next_meta.state == FactArchivePartitionState::Open {
            state.active_hot_partition = Some(next_open);
        }
        Ok(SealPartitionOutcome {
            sealed,
            next_open: next_meta,
            already_sealed,
        })
    }

    pub async fn export_archive_partition_to_cold(
        &self,
        partition: ArchivePartitionKey,
        cold_store: &dyn FactColdStore,
    ) -> Result<FactArchivePartitionMetadata, StorageError> {
        partition.validate_persisted()?;
        let (expected_rows, records) = {
            let state = self.inner.lock().await;
            let meta = state.partitions.get(&partition).ok_or_else(|| {
                StoreError::FactArchivePartitionNotFound {
                    partition_id: partition.partition_id.clone(),
                    partition_generation: partition.partition_generation,
                }
            })?;
            if !matches!(
                meta.state,
                FactArchivePartitionState::Sealed | FactArchivePartitionState::Copied
            ) {
                return Err(StoreError::FactArchiveInvalidTransition {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    from: meta.state.as_str(),
                    to: FactArchivePartitionState::Copied.as_str(),
                }
                .into());
            }
            let records: Vec<FactArchiveRecord> = state
                .hot_entries
                .iter()
                .filter(|((p, _), _)| p == &partition)
                .map(|(_, r)| r.clone())
                .collect();
            (meta.row_count, records)
        };
        if records.len() as u64 != expected_rows {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: format!(
                    "hot row count {} differs from partition metadata {}",
                    records.len(),
                    expected_rows
                ),
            }
            .into());
        }

        let data_uri = LocalFileColdStore::cold_data_uri(&partition);
        let built = build_cold_partition_artifacts(&partition, &records, data_uri)?;
        let locations = cold_store
            .write_partition_artifacts(&partition, &built.data_bytes, &built.manifest_json)
            .await?;
        tiangz_dbproxy_core::validate_archive_uri(&locations.data_file_uri, "cold.data_file_uri")?;
        tiangz_dbproxy_core::validate_archive_uri(
            &locations.cold_manifest_uri,
            "cold.cold_manifest_uri",
        )?;
        tiangz_dbproxy_core::validate_archive_uri(
            &locations.reattachable_backup_uri,
            "cold.reattachable_backup_uri",
        )?;
        if locations.data_file_uri != built.manifest.data_file_uri {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: format!(
                    "cold store returned data_file_uri {} differing from manifest {}",
                    locations.data_file_uri, built.manifest.data_file_uri
                ),
            }
            .into());
        }

        let mut state = self.inner.lock().await;
        let meta = state.partitions.get(&partition).ok_or_else(|| {
            StoreError::FactArchivePartitionNotFound {
                partition_id: partition.partition_id.clone(),
                partition_generation: partition.partition_generation,
            }
        })?;
        if !matches!(
            meta.state,
            FactArchivePartitionState::Sealed | FactArchivePartitionState::Copied
        ) {
            return Err(StoreError::FactArchiveInvalidTransition {
                partition_id: partition.partition_id,
                partition_generation: partition.partition_generation,
                from: meta.state.as_str(),
                to: FactArchivePartitionState::Copied.as_str(),
            }
            .into());
        }
        let expected_row_count = meta.row_count;
        // 先完整预检全部索引项归属与摘要，失败时零部分修改。
        let mut validated_keys = Vec::with_capacity(built.manifest.entries.len());
        for (checked_rows, entry) in built.manifest.entries.iter().enumerate() {
            let key = RecordKey::new(&entry.namespace, &entry.record_key)?;
            let digest = parse_digest_hex(&entry.fact_digest_hex)?;
            let matches_index = state.index.get(&key).is_some_and(|idx_entry| {
                idx_entry.partition_id == partition.partition_id
                    && idx_entry.partition_generation == partition.partition_generation
                    && idx_entry.fact_digest == digest
            });
            if !matches_index {
                return Err(StoreError::FactArchiveIndexMissing {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    expected_rows: expected_row_count,
                    indexed_rows: checked_rows as u64,
                }
                .into());
            }
            validated_keys.push((key, entry.cold_offset, entry.cold_bytes));
        }
        for (key, cold_offset, cold_bytes) in validated_keys {
            let idx_entry = state.index.get_mut(&key).unwrap();
            idx_entry.cold_uri = Some(locations.data_file_uri.clone());
            idx_entry.cold_offset = Some(cold_offset);
            idx_entry.cold_bytes = Some(cold_bytes);
        }
        let meta = state.partitions.get_mut(&partition).unwrap();
        meta.state = FactArchivePartitionState::Copied;
        meta.manifest_sha256 = Some(built.manifest_sha256);
        meta.cold_manifest_uri = Some(locations.cold_manifest_uri);
        meta.reattachable_backup_uri = Some(locations.reattachable_backup_uri);
        meta.cold_copy_bytes = locations.cold_copy_bytes;
        Ok(meta.clone())
    }

    pub async fn verify_cold_archive_partition(
        &self,
        partition: ArchivePartitionKey,
        cold_store: &dyn FactColdStore,
        input: FactArchiveVerificationInput,
    ) -> Result<VerifyColdPartitionOutcome, StorageError> {
        partition.validate_persisted()?;
        let meta = {
            let state = self.inner.lock().await;
            state.partitions.get(&partition).cloned().ok_or_else(|| {
                StoreError::FactArchivePartitionNotFound {
                    partition_id: partition.partition_id.clone(),
                    partition_generation: partition.partition_generation,
                }
            })?
        };
        if !matches!(
            meta.state,
            FactArchivePartitionState::Copied | FactArchivePartitionState::Verified
        ) {
            return Err(StoreError::FactArchiveInvalidTransition {
                partition_id: partition.partition_id,
                partition_generation: partition.partition_generation,
                from: meta.state.as_str(),
                to: FactArchivePartitionState::Verified.as_str(),
            }
            .into());
        }
        let (Some(expected_sha), Some(manifest_uri), Some(backup_uri)) = (
            meta.manifest_sha256,
            meta.cold_manifest_uri.as_deref(),
            meta.reattachable_backup_uri.as_deref(),
        ) else {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: "partition missing cold manifest metadata".to_string(),
            }
            .into());
        };
        let (manifest, records) = verify_cold_artifacts_independently(
            &partition,
            expected_sha,
            manifest_uri,
            backup_uri,
            meta.row_count,
            meta.payload_bytes,
            cold_store,
        )
        .await?;

        let sample_indices = select_sample_indices(manifest.entries.len(), input.sample_size);
        let mut sampled_records = Vec::with_capacity(sample_indices.len());
        for idx in &sample_indices {
            let entry = &manifest.entries[*idx];
            let slice = cold_store
                .read_data_slice(&manifest.data_file_uri, entry.cold_offset, entry.cold_bytes)
                .await?;
            let decoded = decode_cold_fact_frame(&slice)?;
            if decoded != records[*idx] {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: "sampled cold slice diverges from full cold decode".to_string(),
                }
                .into());
            }
            sampled_records.push((decoded, entry.cold_offset, entry.cold_bytes));
        }

        let mut state = self.inner.lock().await;
        {
            let locked = state.partitions.get(&partition).ok_or_else(|| {
                StoreError::FactArchivePartitionNotFound {
                    partition_id: partition.partition_id.clone(),
                    partition_generation: partition.partition_generation,
                }
            })?;
            if !matches!(
                locked.state,
                FactArchivePartitionState::Copied | FactArchivePartitionState::Verified
            ) {
                return Err(StoreError::FactArchiveInvalidTransition {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    from: locked.state.as_str(),
                    to: FactArchivePartitionState::Verified.as_str(),
                }
                .into());
            }
            if locked.manifest_sha256 != Some(expected_sha)
                || locked.cold_manifest_uri.as_deref() != Some(manifest_uri)
                || locked.reattachable_backup_uri.as_deref() != Some(backup_uri)
                || locked.row_count != meta.row_count
                || locked.payload_bytes != meta.payload_bytes
            {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: "partition manifest metadata changed during cold verification"
                        .to_string(),
                }
                .into());
            }
        }
        for (sample, expected_offset, expected_bytes) in &sampled_records {
            let Some(hot) = state
                .hot_entries
                .get(&(partition.clone(), sample.record.clone()))
            else {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: format!(
                        "sampled fact {}/{} missing from hot table during verify",
                        sample.record.namespace, sample.record.key
                    ),
                }
                .into());
            };
            if hot != sample {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: format!(
                        "sampled cold fact {}/{} diverges from hot table",
                        sample.record.namespace, sample.record.key
                    ),
                }
                .into());
            }
            let Some(idx_entry) = state.index.get(&sample.record) else {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: format!(
                        "sampled fact {}/{} missing from permanent archive index during verify",
                        sample.record.namespace, sample.record.key
                    ),
                }
                .into());
            };
            if idx_entry.partition_id != partition.partition_id
                || idx_entry.partition_generation != partition.partition_generation
                || idx_entry.operation_id != sample.operation_id
                || idx_entry.fact_digest != sample.fact_digest
                || idx_entry.cold_uri.as_deref() != Some(manifest.data_file_uri.as_str())
                || idx_entry.cold_offset != Some(*expected_offset)
                || idx_entry.cold_bytes != Some(*expected_bytes)
            {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: format!(
                        "sampled cold fact {}/{} diverges from permanent archive index",
                        sample.record.namespace, sample.record.key
                    ),
                }
                .into());
            }
        }
        let unpublished_outbox = count_unpublished_outbox_in_memory(&state, &partition);
        let actual_outbox_verified = input.outbox_published_verified && unpublished_outbox == 0;

        let locked = state.partitions.get_mut(&partition).unwrap();
        locked.state = FactArchivePartitionState::Verified;
        locked.outbox_published_verified = actual_outbox_verified;
        locked.consumer_ack_verified = input.consumer_ack_verified;
        locked.reconciliation_verified = input.reconciliation_verified;
        Ok(VerifyColdPartitionOutcome {
            partition: locked.clone(),
            verified_rows: records.len() as u64,
            sampled_rows: sampled_records.len(),
        })
    }

    pub async fn run_archive_recovery_drill(
        &self,
        partition: ArchivePartitionKey,
        cold_store: &dyn FactColdStore,
    ) -> Result<FactArchivePartitionMetadata, StorageError> {
        partition.validate_persisted()?;
        let meta = {
            let state = self.inner.lock().await;
            state.partitions.get(&partition).cloned().ok_or_else(|| {
                StoreError::FactArchivePartitionNotFound {
                    partition_id: partition.partition_id.clone(),
                    partition_generation: partition.partition_generation,
                }
            })?
        };
        if !matches!(
            meta.state,
            FactArchivePartitionState::Copied
                | FactArchivePartitionState::Verified
                | FactArchivePartitionState::Detached
        ) {
            return Err(StoreError::FactArchiveInvalidTransition {
                partition_id: partition.partition_id,
                partition_generation: partition.partition_generation,
                from: meta.state.as_str(),
                to: FactArchivePartitionState::Verified.as_str(),
            }
            .into());
        }
        let (Some(expected_sha), Some(backup_uri)) = (
            meta.manifest_sha256,
            meta.reattachable_backup_uri.as_deref(),
        ) else {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: "cannot run recovery drill before cold artifacts exist".to_string(),
            }
            .into());
        };
        verify_backup_artifacts_for_reattach(
            &partition,
            expected_sha,
            backup_uri,
            meta.row_count,
            meta.payload_bytes,
            cold_store,
        )
        .await?;

        let mut state = self.inner.lock().await;
        let locked = state.partitions.get_mut(&partition).ok_or_else(|| {
            StoreError::FactArchivePartitionNotFound {
                partition_id: partition.partition_id.clone(),
                partition_generation: partition.partition_generation,
            }
        })?;
        if !matches!(
            locked.state,
            FactArchivePartitionState::Copied
                | FactArchivePartitionState::Verified
                | FactArchivePartitionState::Detached
        ) {
            return Err(StoreError::FactArchiveInvalidTransition {
                partition_id: partition.partition_id,
                partition_generation: partition.partition_generation,
                from: locked.state.as_str(),
                to: FactArchivePartitionState::Verified.as_str(),
            }
            .into());
        }
        if locked.manifest_sha256 != Some(expected_sha)
            || locked.reattachable_backup_uri.as_deref() != Some(backup_uri)
        {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: "partition backup metadata changed during recovery drill".to_string(),
            }
            .into());
        }
        locked.recovery_drill_verified = true;
        Ok(locked.clone())
    }

    pub async fn detach_verified_archive_partition(
        &self,
        partition: ArchivePartitionKey,
        cold_store: &dyn FactColdStore,
        policy: FactArchiveDetachPolicy,
    ) -> Result<DetachPartitionOutcome, StorageError> {
        partition.validate_persisted()?;
        if !policy.allow_physical_detach {
            return Err(StoreError::FactArchiveDetachBlocked {
                partition_id: partition.partition_id,
                partition_generation: partition.partition_generation,
                reason: "physical_detach_disabled",
            }
            .into());
        }

        let (meta_snapshot, expected_sha, manifest_uri, backup_uri) = {
            let state = self.inner.lock().await;
            let meta = state.partitions.get(&partition).ok_or_else(|| {
                StoreError::FactArchivePartitionNotFound {
                    partition_id: partition.partition_id.clone(),
                    partition_generation: partition.partition_generation,
                }
            })?;
            if meta.state == FactArchivePartitionState::Detached {
                return Ok(DetachPartitionOutcome {
                    partition: meta.clone(),
                    removed_hot_rows: 0,
                    already_detached: true,
                });
            }
            if meta.state != FactArchivePartitionState::Verified {
                return Err(StoreError::FactArchiveInvalidTransition {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    from: meta.state.as_str(),
                    to: FactArchivePartitionState::Detached.as_str(),
                }
                .into());
            }
            let unpublished_outbox = count_unpublished_outbox_in_memory(&state, &partition);
            if !meta.outbox_published_verified || unpublished_outbox > 0 {
                return Err(StoreError::FactArchiveDetachBlocked {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    reason: "outbox_not_verified",
                }
                .into());
            }
            if policy.require_consumer_ack && !meta.consumer_ack_verified {
                return Err(StoreError::FactArchiveDetachBlocked {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    reason: "consumer_ack_missing",
                }
                .into());
            }
            if !meta.reconciliation_verified {
                return Err(StoreError::FactArchiveDetachBlocked {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    reason: "reconciliation_not_verified",
                }
                .into());
            }
            if !meta.recovery_drill_verified {
                return Err(StoreError::FactArchiveDetachBlocked {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    reason: "recovery_drill_not_verified",
                }
                .into());
            }
            let Some(reference_ts) = meta.max_written_at_unix_ms.or(meta.sealed_at_unix_ms) else {
                return Err(StoreError::FactArchiveDetachBlocked {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    reason: "hot_retention_not_elapsed",
                }
                .into());
            };
            if policy.now_unix_ms < reference_ts.saturating_add(policy.min_hot_retention_ms) {
                return Err(StoreError::FactArchiveDetachBlocked {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    reason: "hot_retention_not_elapsed",
                }
                .into());
            }
            verify_index_completeness_in_memory(&state, &partition, meta.row_count)?;
            let (Some(sha), Some(m_uri), Some(b_uri)) = (
                meta.manifest_sha256,
                meta.cold_manifest_uri.clone(),
                meta.reattachable_backup_uri.clone(),
            ) else {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: "partition missing cold manifest metadata".to_string(),
                }
                .into());
            };
            (meta.clone(), sha, m_uri, b_uri)
        };

        // 摘除前实时执行冷读探针，冷副本异常绝不释放热副本。
        let (manifest, records) = verify_cold_artifacts_independently(
            &partition,
            expected_sha,
            &manifest_uri,
            &backup_uri,
            meta_snapshot.row_count,
            meta_snapshot.payload_bytes,
            cold_store,
        )
        .await?;
        for idx in select_sample_indices(manifest.entries.len(), policy.cold_read_probe_samples) {
            let entry = &manifest.entries[idx];
            let slice = cold_store
                .read_data_slice(&manifest.data_file_uri, entry.cold_offset, entry.cold_bytes)
                .await?;
            let decoded = decode_cold_fact_frame(&slice)?;
            if decoded != records[idx] {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: "pre-detach cold read probe failed".to_string(),
                }
                .into());
            }
        }

        let mut state = self.inner.lock().await;
        let expected_rows = {
            let unpublished_outbox = count_unpublished_outbox_in_memory(&state, &partition);
            let meta = state.partitions.get(&partition).ok_or_else(|| {
                StoreError::FactArchivePartitionNotFound {
                    partition_id: partition.partition_id.clone(),
                    partition_generation: partition.partition_generation,
                }
            })?;
            if meta.state == FactArchivePartitionState::Detached {
                return Ok(DetachPartitionOutcome {
                    partition: meta.clone(),
                    removed_hot_rows: 0,
                    already_detached: true,
                });
            }
            if meta.state != FactArchivePartitionState::Verified {
                return Err(StoreError::FactArchiveInvalidTransition {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    from: meta.state.as_str(),
                    to: FactArchivePartitionState::Detached.as_str(),
                }
                .into());
            }
            if meta.manifest_sha256 != Some(expected_sha)
                || meta.cold_manifest_uri.as_deref() != Some(manifest_uri.as_str())
                || meta.reattachable_backup_uri.as_deref() != Some(backup_uri.as_str())
            {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: "partition manifest metadata changed during pre-detach cold probe"
                        .to_string(),
                }
                .into());
            }
            if !meta.outbox_published_verified || unpublished_outbox > 0 {
                return Err(StoreError::FactArchiveDetachBlocked {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    reason: "outbox_not_verified",
                }
                .into());
            }
            if policy.require_consumer_ack && !meta.consumer_ack_verified {
                return Err(StoreError::FactArchiveDetachBlocked {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    reason: "consumer_ack_missing",
                }
                .into());
            }
            if !meta.reconciliation_verified {
                return Err(StoreError::FactArchiveDetachBlocked {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    reason: "reconciliation_not_verified",
                }
                .into());
            }
            if !meta.recovery_drill_verified {
                return Err(StoreError::FactArchiveDetachBlocked {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    reason: "recovery_drill_not_verified",
                }
                .into());
            }
            let Some(reference_ts) = meta.max_written_at_unix_ms.or(meta.sealed_at_unix_ms) else {
                return Err(StoreError::FactArchiveDetachBlocked {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    reason: "hot_retention_not_elapsed",
                }
                .into());
            };
            if policy.now_unix_ms < reference_ts.saturating_add(policy.min_hot_retention_ms) {
                return Err(StoreError::FactArchiveDetachBlocked {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    reason: "hot_retention_not_elapsed",
                }
                .into());
            }
            meta.row_count
        };
        verify_index_completeness_in_memory(&state, &partition, expected_rows)?;
        // 临界区内二次冷副本完整性复核：封堵探针与热行删除之间的 TOCTOU 窗口。
        let (locked_rows, locked_payload) = {
            let meta = state.partitions.get(&partition).unwrap();
            (meta.row_count, meta.payload_bytes)
        };
        let (tx_manifest, tx_records) = verify_cold_artifacts_independently(
            &partition,
            expected_sha,
            &manifest_uri,
            &backup_uri,
            locked_rows,
            locked_payload,
            cold_store,
        )
        .await?;
        for idx in select_sample_indices(tx_manifest.entries.len(), policy.cold_read_probe_samples)
        {
            let entry = &tx_manifest.entries[idx];
            let slice = cold_store
                .read_data_slice(
                    &tx_manifest.data_file_uri,
                    entry.cold_offset,
                    entry.cold_bytes,
                )
                .await?;
            let decoded = decode_cold_fact_frame(&slice)?;
            if decoded != tx_records[idx] {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: "in-lock pre-detach cold read verification failed".to_string(),
                }
                .into());
            }
        }
        let hot_keys: Vec<(ArchivePartitionKey, RecordKey)> = state
            .hot_entries
            .keys()
            .filter(|(p, _)| p == &partition)
            .cloned()
            .collect();
        let removed_hot_rows = hot_keys.len() as u64;
        for key in hot_keys {
            state.hot_entries.remove(&key);
        }
        for idx_entry in state.index.values_mut() {
            if idx_entry.partition_id == partition.partition_id
                && idx_entry.partition_generation == partition.partition_generation
            {
                idx_entry.storage_tier = FactStorageTier::Cold;
            }
        }
        let meta = state.partitions.get_mut(&partition).unwrap();
        meta.state = FactArchivePartitionState::Detached;
        meta.hot_table_bytes = 0;
        meta.hot_index_bytes = 0;
        Ok(DetachPartitionOutcome {
            partition: meta.clone(),
            removed_hot_rows,
            already_detached: false,
        })
    }

    pub async fn load_archived_fact(
        &self,
        record: &RecordKey,
        cold_store: &dyn FactColdStore,
    ) -> Result<Option<FactArchiveRecord>, StorageError> {
        record.validate()?;
        let index_entry = {
            let state = self.inner.lock().await;
            let Some(entry) = state.index.get(record).cloned() else {
                return Ok(None);
            };
            if entry.storage_tier == FactStorageTier::Hot {
                let pkey =
                    ArchivePartitionKey::new(&entry.partition_id, entry.partition_generation)?;
                let Some(hot) = state.hot_entries.get(&(pkey, record.clone())).cloned() else {
                    return Err(StoreError::FactArchiveIntegrityError {
                        detail: format!(
                            "hot index entry {}/{} missing hot payload",
                            record.namespace, record.key
                        ),
                    }
                    .into());
                };
                hot.verify_digest()?;
                if hot.fact_digest != entry.fact_digest || hot.operation_id != entry.operation_id {
                    return Err(StoreError::FactArchiveIntegrityError {
                        detail: "hot fact digest diverges from permanent index".to_string(),
                    }
                    .into());
                }
                return Ok(Some(hot));
            }
            entry
        };

        let (Some(cold_uri), Some(cold_offset), Some(cold_bytes)) = (
            index_entry.cold_uri.as_deref(),
            index_entry.cold_offset,
            index_entry.cold_bytes,
        ) else {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: "cold index entry missing cold_uri/offset/bytes".to_string(),
            }
            .into());
        };
        let slice = cold_store
            .read_data_slice(cold_uri, cold_offset, cold_bytes)
            .await?;
        let decoded = decode_cold_fact_frame(&slice)?;
        if decoded.record != index_entry.record
            || decoded.operation_id != index_entry.operation_id
            || decoded.fact_digest != index_entry.fact_digest
            || decoded.written_at_unix_ms != index_entry.written_at_unix_ms
            || decoded.occurred_at_unix_ms != index_entry.occurred_at_unix_ms
        {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: format!(
                    "cold fact {}/{} diverges from permanent archive index",
                    record.namespace, record.key
                ),
            }
            .into());
        }
        Ok(Some(decoded))
    }

    pub async fn reattach_archive_partition(
        &self,
        partition: ArchivePartitionKey,
        cold_store: &dyn FactColdStore,
    ) -> Result<ReattachPartitionOutcome, StorageError> {
        partition.validate_persisted()?;
        let meta = {
            let state = self.inner.lock().await;
            state.partitions.get(&partition).cloned().ok_or_else(|| {
                StoreError::FactArchivePartitionNotFound {
                    partition_id: partition.partition_id.clone(),
                    partition_generation: partition.partition_generation,
                }
            })?
        };
        if meta.state == FactArchivePartitionState::Verified {
            return Ok(ReattachPartitionOutcome {
                partition: meta,
                restored_hot_rows: 0,
                already_reattached: true,
            });
        }
        if meta.state != FactArchivePartitionState::Detached {
            return Err(StoreError::FactArchiveInvalidTransition {
                partition_id: partition.partition_id,
                partition_generation: partition.partition_generation,
                from: meta.state.as_str(),
                to: FactArchivePartitionState::Verified.as_str(),
            }
            .into());
        }
        let (Some(expected_sha), Some(backup_uri)) = (
            meta.manifest_sha256,
            meta.reattachable_backup_uri.as_deref(),
        ) else {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: "detached partition missing backup manifest metadata".to_string(),
            }
            .into());
        };
        let (_, records) = verify_backup_artifacts_for_reattach(
            &partition,
            expected_sha,
            backup_uri,
            meta.row_count,
            meta.payload_bytes,
            cold_store,
        )
        .await?;

        let mut state = self.inner.lock().await;
        {
            let locked = state.partitions.get(&partition).ok_or_else(|| {
                StoreError::FactArchivePartitionNotFound {
                    partition_id: partition.partition_id.clone(),
                    partition_generation: partition.partition_generation,
                }
            })?;
            if locked.state == FactArchivePartitionState::Verified {
                return Ok(ReattachPartitionOutcome {
                    partition: locked.clone(),
                    restored_hot_rows: 0,
                    already_reattached: true,
                });
            }
            if locked.state != FactArchivePartitionState::Detached {
                return Err(StoreError::FactArchiveInvalidTransition {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    from: locked.state.as_str(),
                    to: FactArchivePartitionState::Verified.as_str(),
                }
                .into());
            }
            if locked.manifest_sha256 != Some(expected_sha)
                || locked.reattachable_backup_uri.as_deref() != Some(backup_uri)
            {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: "partition backup metadata changed during reattach".to_string(),
                }
                .into());
            }
            for fact in &records {
                let valid_index = state.index.get(&fact.record).is_some_and(|idx| {
                    idx.partition_id == partition.partition_id
                        && idx.partition_generation == partition.partition_generation
                        && idx.fact_digest == fact.fact_digest
                });
                if !valid_index {
                    let indexed_rows = state
                        .index
                        .values()
                        .filter(|idx| {
                            idx.partition_id == partition.partition_id
                                && idx.partition_generation == partition.partition_generation
                        })
                        .count() as u64;
                    return Err(StoreError::FactArchiveIndexMissing {
                        partition_id: partition.partition_id,
                        partition_generation: partition.partition_generation,
                        expected_rows: locked.row_count,
                        indexed_rows,
                    }
                    .into());
                }
            }
        }
        let mut restored_hot_rows = 0_u64;
        let mut hot_table_bytes = 0_u64;
        let mut hot_index_bytes = 0_u64;
        for fact in records {
            hot_table_bytes = hot_table_bytes.saturating_add(estimate_hot_row_bytes(&fact));
            hot_index_bytes = hot_index_bytes.saturating_add(estimate_hot_index_bytes(&fact));
            if state
                .hot_entries
                .insert((partition.clone(), fact.record.clone()), fact)
                .is_none()
            {
                restored_hot_rows += 1;
            }
        }
        for idx_entry in state.index.values_mut() {
            if idx_entry.partition_id == partition.partition_id
                && idx_entry.partition_generation == partition.partition_generation
            {
                idx_entry.storage_tier = FactStorageTier::Hot;
            }
        }
        let locked = state.partitions.get_mut(&partition).unwrap();
        locked.state = FactArchivePartitionState::Verified;
        locked.hot_table_bytes = hot_table_bytes;
        locked.hot_index_bytes = hot_index_bytes;
        Ok(ReattachPartitionOutcome {
            partition: locked.clone(),
            restored_hot_rows,
            already_reattached: false,
        })
    }

    pub async fn rebuild_archive_index_from_cold_and_hot(
        &self,
        cold_store: &dyn FactColdStore,
    ) -> Result<FactArchiveIndexRebuildReport, StorageError> {
        let manifest_uris = cold_store.list_primary_manifests().await?;
        let mut verified = Vec::with_capacity(manifest_uris.len());
        let mut seen_keys: HashMap<RecordKey, ArchivePartitionKey> = HashMap::new();
        for manifest_uri in manifest_uris {
            let raw = cold_store.read_manifest(&manifest_uri).await?;
            let manifest: FactArchiveManifest = serde_json::from_slice(&raw).map_err(|e| {
                StoreError::FactArchiveIntegrityError {
                    detail: format!("malformed manifest {manifest_uri}: {e}"),
                }
            })?;
            let manifest_sha = manifest.verify_self()?;
            let key =
                ArchivePartitionKey::new(&manifest.partition_id, manifest.partition_generation)?;
            let backup_uri = LocalFileColdStore::backup_manifest_uri(&key);
            let (_, records) = verify_cold_artifacts_independently(
                &key,
                manifest_sha,
                &manifest_uri,
                &backup_uri,
                manifest.row_count,
                manifest.payload_bytes,
                cold_store,
            )
            .await?;
            for fact in &records {
                if let Some(prev_part) = seen_keys.insert(fact.record.clone(), key.clone()) {
                    return Err(StoreError::FactArchiveIntegrityError {
                        detail: format!(
                            "duplicate cold archive key {}/{} across partitions {}#{} and {}#{}",
                            fact.record.namespace,
                            fact.record.key,
                            prev_part.partition_id,
                            prev_part.partition_generation,
                            key.partition_id,
                            key.partition_generation
                        ),
                    }
                    .into());
                }
            }
            let cold_copy_bytes = manifest.data_file_bytes.saturating_add(raw.len() as u64);
            verified.push((
                key,
                manifest,
                records,
                manifest_sha,
                manifest_uri,
                backup_uri,
                cold_copy_bytes,
            ));
        }

        let mut state = self.inner.lock().await;
        let mut report = FactArchiveIndexRebuildReport::default();
        let hot_snapshot: Vec<(ArchivePartitionKey, FactArchiveRecord)> = state
            .hot_entries
            .iter()
            .map(|((p, _), r)| (p.clone(), r.clone()))
            .collect();
        let mut hot_entries_map: HashMap<RecordKey, (ArchivePartitionKey, [u8; 32])> =
            HashMap::with_capacity(hot_snapshot.len());
        for (pkey, fact) in hot_snapshot {
            fact.verify_digest()?;
            hot_entries_map.insert(fact.record.clone(), (pkey.clone(), fact.fact_digest));
            state
                .operation_claims
                .entry(fact.operation_id.clone())
                .or_insert("multi");
            if let Some(existing) = state.index.get(&fact.record) {
                if existing.operation_id != fact.operation_id
                    || existing.fact_digest != fact.fact_digest
                    || existing.partition_id != pkey.partition_id
                    || existing.partition_generation != pkey.partition_generation
                {
                    return Err(StoreError::FactArchiveIntegrityError {
                        detail: format!(
                            "hot index conflict during rebuild for {}/{}",
                            fact.record.namespace, fact.record.key
                        ),
                    }
                    .into());
                }
            } else {
                state.index.insert(
                    fact.record.clone(),
                    FactArchiveIndexEntry {
                        record: fact.record.clone(),
                        operation_id: fact.operation_id.clone(),
                        fact_digest: fact.fact_digest,
                        partition_id: pkey.partition_id,
                        partition_generation: pkey.partition_generation,
                        storage_tier: FactStorageTier::Hot,
                        cold_uri: None,
                        cold_offset: None,
                        cold_bytes: None,
                        written_at_unix_ms: fact.written_at_unix_ms,
                        occurred_at_unix_ms: fact.occurred_at_unix_ms,
                    },
                );
                report.rebuilt_hot_entries += 1;
            }
        }

        for (key, manifest, records, manifest_sha, manifest_uri, backup_uri, cold_copy_bytes) in
            verified
        {
            let mut matched_hot_count = 0_u64;
            for fact in &records {
                if let Some((hot_part, hot_digest)) = hot_entries_map.get(&fact.record) {
                    if hot_part != &key || *hot_digest != fact.fact_digest {
                        return Err(StoreError::FactArchiveIntegrityError {
                            detail: format!(
                                "hot table row {}/{} conflicts with cold manifest {}#{}",
                                fact.record.namespace,
                                fact.record.key,
                                key.partition_id,
                                key.partition_generation
                            ),
                        }
                        .into());
                    }
                    matched_hot_count += 1;
                }
            }
            if matched_hot_count > 0 && matched_hot_count != manifest.row_count {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: format!(
                        "partial hot rows ({matched_hot_count}/{}) found for cold manifest {}#{}",
                        manifest.row_count, key.partition_id, key.partition_generation
                    ),
                }
                .into());
            }
            let (rebuilt_state, rebuilt_verified_flags, hot_table_bytes, hot_index_bytes) =
                if matched_hot_count == 0 {
                    (FactArchivePartitionState::Detached, true, 0_u64, 0_u64)
                } else {
                    let h_table = records.iter().fold(0_u64, |acc, r| {
                        acc.saturating_add(estimate_hot_row_bytes(r))
                    });
                    let h_index = records.iter().fold(0_u64, |acc, r| {
                        acc.saturating_add(estimate_hot_index_bytes(r))
                    });
                    (FactArchivePartitionState::Copied, false, h_table, h_index)
                };
            state
                .partitions
                .entry(key.clone())
                .or_insert_with(|| FactArchivePartitionMetadata {
                    partition_id: key.partition_id.clone(),
                    partition_generation: key.partition_generation,
                    state: rebuilt_state,
                    schema_version: manifest.schema_version,
                    min_written_at_unix_ms: manifest.min_written_at_unix_ms,
                    max_written_at_unix_ms: manifest.max_written_at_unix_ms,
                    row_count: manifest.row_count,
                    payload_bytes: manifest.payload_bytes,
                    manifest_sha256: Some(manifest_sha),
                    cold_manifest_uri: Some(manifest_uri),
                    reattachable_backup_uri: Some(backup_uri),
                    outbox_published_verified: rebuilt_verified_flags,
                    consumer_ack_verified: false,
                    reconciliation_verified: rebuilt_verified_flags,
                    recovery_drill_verified: rebuilt_verified_flags,
                    hot_table_bytes,
                    hot_index_bytes,
                    cold_copy_bytes,
                    sealed_at_unix_ms: manifest.max_written_at_unix_ms,
                });
            for entry in &manifest.entries {
                let rec_key = RecordKey::new(&entry.namespace, &entry.record_key)?;
                let digest = parse_digest_hex(&entry.fact_digest_hex)?;
                state
                    .operation_claims
                    .entry(entry.operation_id.clone())
                    .or_insert("multi");
                if let Some(existing) = state.index.get_mut(&rec_key) {
                    if existing.operation_id != entry.operation_id
                        || existing.fact_digest != digest
                        || existing.partition_id != key.partition_id
                        || existing.partition_generation != key.partition_generation
                    {
                        return Err(StoreError::FactArchiveIntegrityError {
                            detail: format!(
                                "cold index conflict during rebuild for {}/{}",
                                entry.namespace, entry.record_key
                            ),
                        }
                        .into());
                    }
                    existing.cold_uri = Some(manifest.data_file_uri.clone());
                    existing.cold_offset = Some(entry.cold_offset);
                    existing.cold_bytes = Some(entry.cold_bytes);
                } else {
                    let tier = if hot_entries_map.contains_key(&rec_key) {
                        FactStorageTier::Hot
                    } else {
                        FactStorageTier::Cold
                    };
                    state.index.insert(
                        rec_key.clone(),
                        FactArchiveIndexEntry {
                            record: rec_key,
                            operation_id: entry.operation_id.clone(),
                            fact_digest: digest,
                            partition_id: key.partition_id.clone(),
                            partition_generation: key.partition_generation,
                            storage_tier: tier,
                            cold_uri: Some(manifest.data_file_uri.clone()),
                            cold_offset: Some(entry.cold_offset),
                            cold_bytes: Some(entry.cold_bytes),
                            written_at_unix_ms: entry.written_at_unix_ms,
                            occurred_at_unix_ms: entry.occurred_at_unix_ms,
                        },
                    );
                    report.rebuilt_cold_entries += 1;
                }
            }
            report.verified_cold_partitions += 1;
        }
        Ok(report)
    }

    pub async fn partition_metadata(
        &self,
        partition: &ArchivePartitionKey,
    ) -> Option<FactArchivePartitionMetadata> {
        self.inner.lock().await.partitions.get(partition).cloned()
    }

    pub async fn hot_row_count(&self, partition: &ArchivePartitionKey) -> usize {
        self.inner
            .lock()
            .await
            .hot_entries
            .keys()
            .filter(|(p, _)| p == partition)
            .count()
    }

    pub async fn index_entry(&self, record: &RecordKey) -> Option<FactArchiveIndexEntry> {
        self.inner.lock().await.index.get(record).cloned()
    }

    pub async fn stats(&self) -> FactArchiveStats {
        let state = self.inner.lock().await;
        let mut stats = FactArchiveStats::default();
        for meta in state.partitions.values() {
            if matches!(
                meta.state,
                FactArchivePartitionState::Verified | FactArchivePartitionState::Detached
            ) {
                stats.verified_cold_partitions += 1;
            }
            if meta.state == FactArchivePartitionState::Detached {
                stats.detached_cold_partitions += 1;
            }
            stats.hot_table_bytes = stats.hot_table_bytes.saturating_add(meta.hot_table_bytes);
            stats.hot_index_bytes = stats.hot_index_bytes.saturating_add(meta.hot_index_bytes);
            if matches!(
                meta.state,
                FactArchivePartitionState::Copied
                    | FactArchivePartitionState::Verified
                    | FactArchivePartitionState::Detached
            ) {
                stats.cold_copy_bytes = stats.cold_copy_bytes.saturating_add(meta.cold_copy_bytes);
            }
        }
        for entry in state.index.values() {
            stats.hot_index_bytes = stats
                .hot_index_bytes
                .saturating_add(estimate_permanent_index_entry_bytes(entry));
        }
        stats
    }
}

fn insert_hot_fact_in_memory(
    state: &mut ArchiveInner,
    partition: &ArchivePartitionKey,
    fact: FactArchiveRecord,
) -> Result<AppendFactOutcome, StorageError> {
    fact.verify_digest()?;
    if let Some(existing) = state.index.get(&fact.record) {
        if existing.operation_id == fact.operation_id && existing.fact_digest == fact.fact_digest {
            return Ok(AppendFactOutcome::Duplicate);
        }
        return Err(StoreError::AppendRecordConflict {
            record: fact.record,
        }
        .into());
    }
    state
        .operation_claims
        .entry(fact.operation_id.clone())
        .or_insert("multi");
    let row_bytes = estimate_hot_row_bytes(&fact);
    let idx_bytes = estimate_hot_index_bytes(&fact);
    let payload_len = fact.payload.len() as u64;
    let written_at = fact.written_at_unix_ms;
    state.index.insert(
        fact.record.clone(),
        FactArchiveIndexEntry {
            record: fact.record.clone(),
            operation_id: fact.operation_id.clone(),
            fact_digest: fact.fact_digest,
            partition_id: partition.partition_id.clone(),
            partition_generation: partition.partition_generation,
            storage_tier: FactStorageTier::Hot,
            cold_uri: None,
            cold_offset: None,
            cold_bytes: None,
            written_at_unix_ms: fact.written_at_unix_ms,
            occurred_at_unix_ms: fact.occurred_at_unix_ms,
        },
    );
    state
        .hot_entries
        .insert((partition.clone(), fact.record.clone()), fact);
    let meta = state.partitions.get_mut(partition).unwrap();
    meta.row_count += 1;
    meta.payload_bytes = meta.payload_bytes.saturating_add(payload_len);
    meta.min_written_at_unix_ms = Some(
        meta.min_written_at_unix_ms
            .map_or(written_at, |m| m.min(written_at)),
    );
    meta.max_written_at_unix_ms = Some(
        meta.max_written_at_unix_ms
            .map_or(written_at, |m| m.max(written_at)),
    );
    meta.hot_table_bytes = meta.hot_table_bytes.saturating_add(row_bytes);
    meta.hot_index_bytes = meta.hot_index_bytes.saturating_add(idx_bytes);
    Ok(AppendFactOutcome::Applied)
}

fn count_unpublished_outbox_in_memory(
    state: &ArchiveInner,
    partition: &ArchivePartitionKey,
) -> u64 {
    let mut ops = HashSet::new();
    for entry in state.index.values() {
        if entry.partition_id == partition.partition_id
            && entry.partition_generation == partition.partition_generation
        {
            ops.insert(entry.operation_id.as_str());
        }
    }
    ops.into_iter()
        .map(|op| {
            state
                .unpublished_outbox_counts
                .get(op)
                .copied()
                .unwrap_or(0)
        })
        .sum()
}

fn verify_index_completeness_in_memory(
    state: &ArchiveInner,
    partition: &ArchivePartitionKey,
    expected_rows: u64,
) -> Result<(), StorageError> {
    let indexed_rows = state
        .index
        .values()
        .filter(|entry| {
            entry.partition_id == partition.partition_id
                && entry.partition_generation == partition.partition_generation
                && entry.cold_uri.is_some()
                && entry.cold_offset.is_some()
                && entry.cold_bytes.is_some()
        })
        .count() as u64;
    let missing_hot = state
        .hot_entries
        .iter()
        .filter(|((p, _), _)| p == partition)
        .any(|((_, key), fact)| {
            state.index.get(key).is_none_or(|idx| {
                idx.partition_id != partition.partition_id
                    || idx.partition_generation != partition.partition_generation
                    || idx.fact_digest != fact.fact_digest
                    || idx.cold_uri.is_none()
                    || idx.cold_offset.is_none()
                    || idx.cold_bytes.is_none()
            })
        });
    if indexed_rows != expected_rows || missing_hot {
        return Err(StoreError::FactArchiveIndexMissing {
            partition_id: partition.partition_id.clone(),
            partition_generation: partition.partition_generation,
            expected_rows,
            indexed_rows,
        }
        .into());
    }
    Ok(())
}
