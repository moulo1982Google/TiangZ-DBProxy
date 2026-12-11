//! 不可变追加事实的冷热分区存储引擎、本地确定性冷副本存储与 PostgreSQL 事务实现。
//! Immutable append-fact hot/cold archive storage engine, deterministic local cold store,
//! and PostgreSQL transactional implementation.

use std::{
    collections::HashMap,
    fs,
    io::{Read, Seek, SeekFrom, Write},
    path::{Component, Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use async_trait::async_trait;
use tiangz_dbproxy_core::{
    AppendFactOutcome, AppendRecord, ArchivePartitionKey, DetachPartitionOutcome,
    FACT_ARCHIVE_DIGEST_BYTES, FACT_ARCHIVE_MANIFEST_SCHEMA_VERSION, FactArchiveDetachPolicy,
    FactArchiveIndexEntry, FactArchiveIndexRebuildReport, FactArchiveManifest,
    FactArchiveManifestEntry, FactArchivePartitionMetadata, FactArchivePartitionState,
    FactArchiveRecord, FactArchiveStats, FactArchiveVerificationInput, FactStorageTier,
    LegacyBackfillReport, ReattachPartitionOutcome, RecordKey, SealPartitionOutcome, StoreError,
    VerifyColdPartitionOutcome, decode_cold_fact_frame, encode_cold_fact_frame, format_digest_hex,
    parse_digest_hex, sha256_hex, validate_archive_uri,
};
use tokio_postgres::Transaction;

use crate::{PostgresSnapshotStore, StorageError, claim_operation, latency::Stage};

/// 导出冷副本与可重新挂接备份后返回的定位信息。
/// Artifact URIs and total cold bytes returned by [`FactColdStore::write_partition_artifacts`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ColdArtifactLocations {
    pub data_file_uri: String,
    pub cold_manifest_uri: String,
    pub reattachable_backup_uri: String,
    pub cold_copy_bytes: u64,
}

/// 不可变事实冷副本读写抽象；支持本地文件系统、对象存储适配器及测试故障注入。
/// Pluggable cold artifact store abstraction for local filesystem, object storage, and fault tests.
#[async_trait]
pub trait FactColdStore: Send + Sync {
    /// 幂等写出冷副本数据文件、清单文件以及独立可重新挂接备份副本；失败时不得残留损坏目标。
    /// Atomically and idempotently writes cold data, manifest, and reattachable backup copies.
    async fn write_partition_artifacts(
        &self,
        partition: &ArchivePartitionKey,
        data_bytes: &[u8],
        manifest_json: &[u8],
    ) -> Result<ColdArtifactLocations, StorageError>;

    /// 独立读取清单原始字节。
    /// Independently reads raw manifest JSON bytes.
    async fn read_manifest(&self, manifest_uri: &str) -> Result<Vec<u8>, StorageError>;

    /// 按精确偏移与长度随机读取冷副本数据片段（用于透明冷读与抽样探针）。
    /// Reads an exact `(offset, len)` byte slice from a cold data file.
    async fn read_data_slice(
        &self,
        data_uri: &str,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>, StorageError>;

    /// 独立读取整个冷副本数据文件（用于全量校验与重新挂接）。
    /// Reads an entire cold data file for full integrity verification or reattach.
    async fn read_data_all(&self, data_uri: &str) -> Result<Vec<u8>, StorageError>;

    /// 枚举当前冷副本根目录下的全部主清单 URI（用于备份恢复后重建永久索引）。
    /// Lists all primary cold manifest URIs for backup-recovery index rebuilds.
    async fn list_primary_manifests(&self) -> Result<Vec<String>, StorageError>;
}

/// 基于本地文件系统的确定性冷副本存储：同时落盘 `cold/` 主冷副本与 `backup/` 可重新挂接副本，
/// 所有写入采用临时文件原子落盘并在失败时自动清理临时文件。
/// Deterministic local-disk cold store writing both `cold/` and `backup/` copies via atomic temp files.
#[derive(Debug)]
pub struct LocalFileColdStore {
    root: PathBuf,
    temp_seq: AtomicU64,
}

impl LocalFileColdStore {
    pub fn new(root: impl Into<PathBuf>) -> Result<Self, StorageError> {
        let root = root.into();
        fs::create_dir_all(root.join("cold")).map_err(cold_io_error)?;
        fs::create_dir_all(root.join("backup")).map_err(cold_io_error)?;
        Ok(Self {
            root,
            temp_seq: AtomicU64::new(1),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// 规范冷数据相对 URI（严格依赖校验过的 `ArchivePartitionKey`）。
    /// Canonical relative cold data URI derived from a validated [`ArchivePartitionKey`].
    pub fn cold_data_uri(partition: &ArchivePartitionKey) -> String {
        format!(
            "cold/{}__g{}.tzfa",
            partition.partition_id, partition.partition_generation
        )
    }

    pub fn cold_manifest_uri(partition: &ArchivePartitionKey) -> String {
        format!(
            "cold/{}__g{}.manifest.json",
            partition.partition_id, partition.partition_generation
        )
    }

    pub fn backup_data_uri(partition: &ArchivePartitionKey) -> String {
        format!(
            "backup/{}__g{}.tzfa",
            partition.partition_id, partition.partition_generation
        )
    }

    pub fn backup_manifest_uri(partition: &ArchivePartitionKey) -> String {
        format!(
            "backup/{}__g{}.manifest.json",
            partition.partition_id, partition.partition_generation
        )
    }

    /// 解析相对冷副本 URI 为根目录下安全路径，严格禁止绝对路径、盘符和 `..` 穿越。
    /// Resolves a relative cold URI beneath `self.root`, rejecting path traversal or escapes.
    pub fn resolve_uri(&self, uri: &str) -> Result<PathBuf, StorageError> {
        validate_archive_uri(uri, "cold artifact uri")?;
        let candidate = Path::new(uri);
        if candidate.is_absolute() {
            return Err(StoreError::InvalidField("cold artifact uri must be relative").into());
        }
        let mut clean = self.root.clone();
        let mut saw_normal = false;
        for component in candidate.components() {
            match component {
                Component::Normal(part) => {
                    clean.push(part);
                    saw_normal = true;
                }
                Component::CurDir => {}
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    return Err(StoreError::InvalidField(
                        "cold artifact uri contains forbidden path component",
                    )
                    .into());
                }
            }
        }
        if !saw_normal {
            return Err(StoreError::InvalidField("cold artifact uri is empty").into());
        }
        Ok(clean)
    }

    fn write_atomic_file(&self, target: &Path, bytes: &[u8]) -> Result<(), StorageError> {
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent).map_err(cold_io_error)?;
        }
        let seq = self.temp_seq.fetch_add(1, Ordering::Relaxed);
        let temp_name = format!(
            ".{}.{}.{}.tmp",
            target
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("artifact"),
            std::process::id(),
            seq
        );
        let temp_path = target.with_file_name(temp_name);
        let write_result = (|| -> std::io::Result<()> {
            let mut file = fs::File::create(&temp_path)?;
            file.write_all(bytes)?;
            file.sync_all()?;
            drop(file);
            if target.exists() {
                let existing = fs::read(target)?;
                if existing == bytes {
                    let _ = fs::remove_file(&temp_path);
                    return Ok(());
                }
                fs::remove_file(target)?;
            }
            fs::rename(&temp_path, target)?;
            Ok(())
        })();
        if let Err(error) = write_result {
            let _ = fs::remove_file(&temp_path);
            return Err(cold_io_error(error));
        }
        Ok(())
    }
}

fn cold_io_error(error: std::io::Error) -> StorageError {
    StorageError::PersistenceProtocol(format!("cold archive I/O failed: {error}"))
}

#[async_trait]
impl FactColdStore for LocalFileColdStore {
    async fn write_partition_artifacts(
        &self,
        partition: &ArchivePartitionKey,
        data_bytes: &[u8],
        manifest_json: &[u8],
    ) -> Result<ColdArtifactLocations, StorageError> {
        partition.validate_persisted()?;
        let data_uri = Self::cold_data_uri(partition);
        let manifest_uri = Self::cold_manifest_uri(partition);
        let backup_data_uri = Self::backup_data_uri(partition);
        let backup_manifest_uri = Self::backup_manifest_uri(partition);

        let data_path = self.resolve_uri(&data_uri)?;
        let manifest_path = self.resolve_uri(&manifest_uri)?;
        let backup_data_path = self.resolve_uri(&backup_data_uri)?;
        let backup_manifest_path = self.resolve_uri(&backup_manifest_uri)?;

        // 先落盘数据再落盘清单，同时落盘独立可重新挂接备份副本。
        self.write_atomic_file(&data_path, data_bytes)?;
        self.write_atomic_file(&manifest_path, manifest_json)?;
        self.write_atomic_file(&backup_data_path, data_bytes)?;
        self.write_atomic_file(&backup_manifest_path, manifest_json)?;

        let cold_copy_bytes = (data_bytes.len() as u64).saturating_add(manifest_json.len() as u64);
        Ok(ColdArtifactLocations {
            data_file_uri: data_uri,
            cold_manifest_uri: manifest_uri,
            reattachable_backup_uri: backup_manifest_uri,
            cold_copy_bytes,
        })
    }

    async fn read_manifest(&self, manifest_uri: &str) -> Result<Vec<u8>, StorageError> {
        let path = self.resolve_uri(manifest_uri)?;
        fs::read(&path).map_err(|error| {
            StoreError::FactArchiveIntegrityError {
                detail: format!("failed to read cold manifest {manifest_uri}: {error}"),
            }
            .into()
        })
    }

    async fn read_data_slice(
        &self,
        data_uri: &str,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>, StorageError> {
        let path = self.resolve_uri(data_uri)?;
        let len_usize =
            usize::try_from(len).map_err(|_| StoreError::FactArchiveIntegrityError {
                detail: "cold slice length exceeds usize".to_string(),
            })?;
        let mut file =
            fs::File::open(&path).map_err(|error| StoreError::FactArchiveIntegrityError {
                detail: format!("failed to open cold data {data_uri}: {error}"),
            })?;
        file.seek(SeekFrom::Start(offset)).map_err(|error| {
            StoreError::FactArchiveIntegrityError {
                detail: format!("failed to seek cold data {data_uri} at {offset}: {error}"),
            }
        })?;
        let mut buffer = vec![0_u8; len_usize];
        file.read_exact(&mut buffer)
            .map_err(|error| StoreError::FactArchiveIntegrityError {
                detail: format!("failed to read cold data slice {data_uri}: {error}"),
            })?;
        Ok(buffer)
    }

    async fn read_data_all(&self, data_uri: &str) -> Result<Vec<u8>, StorageError> {
        let path = self.resolve_uri(data_uri)?;
        fs::read(&path).map_err(|error| {
            StoreError::FactArchiveIntegrityError {
                detail: format!("failed to read cold data {data_uri}: {error}"),
            }
            .into()
        })
    }

    async fn list_primary_manifests(&self) -> Result<Vec<String>, StorageError> {
        let cold_dir = self.root.join("cold");
        let mut uris = Vec::new();
        for entry in fs::read_dir(&cold_dir).map_err(cold_io_error)? {
            let entry = entry.map_err(cold_io_error)?;
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if name_str.ends_with(".manifest.json") && !name_str.starts_with('.') {
                uris.push(format!("cold/{name_str}"));
            }
        }
        uris.sort();
        Ok(uris)
    }
}

pub(crate) struct BuiltColdArtifacts {
    pub data_bytes: Vec<u8>,
    pub manifest: FactArchiveManifest,
    pub manifest_sha256: [u8; FACT_ARCHIVE_DIGEST_BYTES],
    pub manifest_json: Vec<u8>,
}

/// 将已排序的分区热记录打包为确定性二进制冷数据文件与自校验清单。
/// Packs ordered partition records into a deterministic binary cold file and self-verifying manifest.
pub(crate) fn build_cold_partition_artifacts(
    partition: &ArchivePartitionKey,
    records: &[FactArchiveRecord],
    data_file_uri: String,
) -> Result<BuiltColdArtifacts, StorageError> {
    partition.validate_persisted()?;
    let mut ordered = records.to_vec();
    ordered.sort_by(|a, b| {
        a.record
            .namespace
            .cmp(&b.record.namespace)
            .then_with(|| a.record.key.cmp(&b.record.key))
    });
    for pair in ordered.windows(2) {
        if pair[0].record == pair[1].record {
            return Err(StoreError::DuplicateTransactionRecord {
                record: pair[0].record.clone(),
            }
            .into());
        }
    }

    let mut data_bytes = Vec::new();
    let mut entries = Vec::with_capacity(ordered.len());
    let mut min_written: Option<u64> = None;
    let mut max_written: Option<u64> = None;
    let mut payload_bytes = 0_u64;

    for record in &ordered {
        record.verify_digest()?;
        let frame = encode_cold_fact_frame(record)?;
        let cold_offset = data_bytes.len() as u64;
        let cold_bytes = frame.len() as u64;
        data_bytes.extend_from_slice(&frame);
        min_written = Some(min_written.map_or(record.written_at_unix_ms, |m| {
            m.min(record.written_at_unix_ms)
        }));
        max_written = Some(max_written.map_or(record.written_at_unix_ms, |m| {
            m.max(record.written_at_unix_ms)
        }));
        payload_bytes = payload_bytes.saturating_add(record.payload.len() as u64);
        entries.push(FactArchiveManifestEntry {
            namespace: record.record.namespace.clone(),
            record_key: record.record.key.clone(),
            operation_id: record.operation_id.clone(),
            schema_name: record.schema.clone(),
            schema_version: record.schema_version,
            occurred_at_unix_ms: record.occurred_at_unix_ms,
            written_at_unix_ms: record.written_at_unix_ms,
            fact_digest_hex: format_digest_hex(&record.fact_digest),
            cold_offset,
            cold_bytes,
        });
    }

    let mut manifest = FactArchiveManifest {
        schema_version: FACT_ARCHIVE_MANIFEST_SCHEMA_VERSION,
        partition_id: partition.partition_id.clone(),
        partition_generation: partition.partition_generation,
        min_written_at_unix_ms: min_written,
        max_written_at_unix_ms: max_written,
        row_count: entries.len() as u64,
        payload_bytes,
        data_file_uri,
        data_file_bytes: data_bytes.len() as u64,
        data_file_sha256_hex: sha256_hex(&data_bytes),
        entries,
        manifest_sha256_hex: String::new(),
    };
    let manifest_sha256 = manifest.compute_manifest_sha256()?;
    manifest.manifest_sha256_hex = format_digest_hex(&manifest_sha256);
    let manifest_json = serde_json::to_vec_pretty(&manifest)
        .map_err(|error| StorageError::PersistenceProtocol(error.to_string()))?;

    Ok(BuiltColdArtifacts {
        data_bytes,
        manifest,
        manifest_sha256,
        manifest_json,
    })
}

/// 独立重新打开冷副本清单、备份清单与冷数据文件，逐条重算摘要并核对校验和、条数与字节数。
/// Independently reads primary & backup manifests and cold data, verifying checksums, counts,
/// byte totals, and every record's canonical SHA-256 `fact_digest`.
pub(crate) async fn verify_cold_artifacts_independently(
    expected_partition: &ArchivePartitionKey,
    expected_manifest_sha256: [u8; FACT_ARCHIVE_DIGEST_BYTES],
    cold_manifest_uri: &str,
    reattachable_backup_uri: &str,
    expected_row_count: u64,
    expected_payload_bytes: u64,
    cold_store: &dyn FactColdStore,
) -> Result<(FactArchiveManifest, Vec<FactArchiveRecord>), StorageError> {
    let manifest_bytes = cold_store.read_manifest(cold_manifest_uri).await?;
    let manifest: FactArchiveManifest = serde_json::from_slice(&manifest_bytes).map_err(|e| {
        StoreError::FactArchiveIntegrityError {
            detail: format!("malformed cold manifest JSON: {e}"),
        }
    })?;
    let actual_manifest_sha = manifest.verify_self()?;
    if actual_manifest_sha != expected_manifest_sha256 {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "cold manifest SHA-256 does not match partition metadata".to_string(),
        }
        .into());
    }
    if manifest.partition_id != expected_partition.partition_id
        || manifest.partition_generation != expected_partition.partition_generation
    {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "cold manifest partition identity mismatch".to_string(),
        }
        .into());
    }
    if manifest.row_count != expected_row_count || manifest.payload_bytes != expected_payload_bytes
    {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: format!(
                "cold manifest counts mismatch (rows {}/{}, payload_bytes {}/{})",
                manifest.row_count,
                expected_row_count,
                manifest.payload_bytes,
                expected_payload_bytes
            ),
        }
        .into());
    }

    // 同时核对可重新挂接备份清单与备份冷数据文件与主清单一致，防止备份损坏后才摘除热副本。
    let backup_bytes = cold_store.read_manifest(reattachable_backup_uri).await?;
    let backup_manifest: FactArchiveManifest =
        serde_json::from_slice(&backup_bytes).map_err(|e| {
            StoreError::FactArchiveIntegrityError {
                detail: format!("malformed backup manifest JSON: {e}"),
            }
        })?;
    let backup_sha = backup_manifest.verify_self()?;
    if backup_sha != expected_manifest_sha256 {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "reattachable backup manifest SHA-256 mismatch".to_string(),
        }
        .into());
    }
    let backup_data_uri =
        backup_data_uri_from_manifest(reattachable_backup_uri, &manifest.data_file_uri);
    let backup_data_bytes = cold_store.read_data_all(&backup_data_uri).await?;
    if backup_data_bytes.len() as u64 != manifest.data_file_bytes
        || sha256_hex(&backup_data_bytes) != manifest.data_file_sha256_hex
    {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "reattachable backup data file checksum or size mismatch".to_string(),
        }
        .into());
    }

    let data_bytes = cold_store.read_data_all(&manifest.data_file_uri).await?;
    if data_bytes.len() as u64 != manifest.data_file_bytes {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: format!(
                "cold data byte size mismatch: actual {}, manifest {}",
                data_bytes.len(),
                manifest.data_file_bytes
            ),
        }
        .into());
    }
    if sha256_hex(&data_bytes) != manifest.data_file_sha256_hex {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "cold data file SHA-256 checksum mismatch".to_string(),
        }
        .into());
    }

    let mut records = Vec::with_capacity(manifest.entries.len());
    let mut total_payload = 0_u64;
    for entry in &manifest.entries {
        let start = usize::try_from(entry.cold_offset).map_err(|_| {
            StoreError::FactArchiveIntegrityError {
                detail: "cold_offset overflow".to_string(),
            }
        })?;
        let len = usize::try_from(entry.cold_bytes).map_err(|_| {
            StoreError::FactArchiveIntegrityError {
                detail: "cold_bytes overflow".to_string(),
            }
        })?;
        let end = start
            .checked_add(len)
            .ok_or_else(|| StoreError::FactArchiveIntegrityError {
                detail: "cold frame slice bounds overflow".to_string(),
            })?;
        if end > data_bytes.len() {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: "cold frame slice exceeds cold data file length".to_string(),
            }
            .into());
        }
        let decoded = decode_cold_fact_frame(&data_bytes[start..end])?;
        let expected_digest = parse_digest_hex(&entry.fact_digest_hex)?;
        if decoded.record.namespace != entry.namespace
            || decoded.record.key != entry.record_key
            || decoded.operation_id != entry.operation_id
            || decoded.schema != entry.schema_name
            || decoded.schema_version != entry.schema_version
            || decoded.occurred_at_unix_ms != entry.occurred_at_unix_ms
            || decoded.written_at_unix_ms != entry.written_at_unix_ms
            || decoded.fact_digest != expected_digest
        {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: format!(
                    "decoded cold fact mismatch for {}/{}",
                    entry.namespace, entry.record_key
                ),
            }
            .into());
        }
        total_payload = total_payload.saturating_add(decoded.payload.len() as u64);
        records.push(decoded);
    }
    if total_payload != expected_payload_bytes {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: format!(
                "decoded cold payload total {} does not match expected {}",
                total_payload, expected_payload_bytes
            ),
        }
        .into());
    }
    Ok((manifest, records))
}

/// 确定性抽样索引选择：均匀覆盖首、尾及中间条目，避免测试或巡检遗漏边界。
/// Deterministically selects evenly spaced sample indices including boundary entries.
pub(crate) fn select_sample_indices(total: usize, sample_size: usize) -> Vec<usize> {
    if total == 0 {
        return Vec::new();
    }
    let count = sample_size.max(1).min(total);
    if count == total {
        return (0..total).collect();
    }
    let mut indices = Vec::with_capacity(count);
    for i in 0..count {
        let pos = if count == 1 {
            0
        } else {
            i.saturating_mul(total - 1) / (count - 1)
        };
        if indices.last().copied() != Some(pos) {
            indices.push(pos);
        }
    }
    indices
}

pub(crate) fn estimate_hot_row_bytes(record: &FactArchiveRecord) -> u64 {
    64_u64
        .saturating_add(record.record.namespace.len() as u64)
        .saturating_add(record.record.key.len() as u64)
        .saturating_add(record.operation_id.len() as u64)
        .saturating_add(record.schema.len() as u64)
        .saturating_add(record.payload.len() as u64)
        .saturating_add(FACT_ARCHIVE_DIGEST_BYTES as u64)
}

pub(crate) fn estimate_hot_index_bytes(record: &FactArchiveRecord) -> u64 {
    48_u64
        .saturating_add(record.record.namespace.len() as u64)
        .saturating_add(record.record.key.len() as u64)
        .saturating_add(record.operation_id.len() as u64)
}

pub(crate) fn estimate_permanent_index_entry_bytes(entry: &FactArchiveIndexEntry) -> u64 {
    64_u64
        .saturating_add(entry.record.namespace.len() as u64)
        .saturating_add(entry.record.key.len() as u64)
        .saturating_add(entry.operation_id.len() as u64)
        .saturating_add(entry.partition_id.len() as u64)
        .saturating_add(FACT_ARCHIVE_DIGEST_BYTES as u64)
        .saturating_add(entry.cold_uri.as_deref().map_or(0, |s| s.len() as u64))
}

/// 独立读取并全量验签可重新挂接备份（即使主冷路径暂不可用，仍可仅凭独立备份完成恢复演练与重新挂接）。
/// Independently verifies and decodes records directly from the reattachable backup artifacts.
pub(crate) async fn verify_backup_artifacts_for_reattach(
    expected_partition: &ArchivePartitionKey,
    expected_manifest_sha256: [u8; FACT_ARCHIVE_DIGEST_BYTES],
    reattachable_backup_uri: &str,
    expected_row_count: u64,
    expected_payload_bytes: u64,
    cold_store: &dyn FactColdStore,
) -> Result<(FactArchiveManifest, Vec<FactArchiveRecord>), StorageError> {
    let backup_bytes = cold_store.read_manifest(reattachable_backup_uri).await?;
    let manifest: FactArchiveManifest = serde_json::from_slice(&backup_bytes).map_err(|e| {
        StoreError::FactArchiveIntegrityError {
            detail: format!("malformed backup manifest JSON: {e}"),
        }
    })?;
    let backup_sha = manifest.verify_self()?;
    if backup_sha != expected_manifest_sha256 {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "reattachable backup manifest SHA-256 mismatch".to_string(),
        }
        .into());
    }
    if manifest.partition_id != expected_partition.partition_id
        || manifest.partition_generation != expected_partition.partition_generation
    {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "backup manifest partition identity mismatch".to_string(),
        }
        .into());
    }
    if manifest.row_count != expected_row_count || manifest.payload_bytes != expected_payload_bytes
    {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "backup manifest counts mismatch".to_string(),
        }
        .into());
    }
    let backup_data_uri =
        backup_data_uri_from_manifest(reattachable_backup_uri, &manifest.data_file_uri);
    let data_bytes = cold_store.read_data_all(&backup_data_uri).await?;
    if data_bytes.len() as u64 != manifest.data_file_bytes
        || sha256_hex(&data_bytes) != manifest.data_file_sha256_hex
    {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "reattachable backup data file checksum or size mismatch".to_string(),
        }
        .into());
    }
    let mut records = Vec::with_capacity(manifest.entries.len());
    let mut total_payload = 0_u64;
    for entry in &manifest.entries {
        let start = usize::try_from(entry.cold_offset).map_err(|_| {
            StoreError::FactArchiveIntegrityError {
                detail: "backup cold_offset overflow".to_string(),
            }
        })?;
        let len = usize::try_from(entry.cold_bytes).map_err(|_| {
            StoreError::FactArchiveIntegrityError {
                detail: "backup cold_bytes overflow".to_string(),
            }
        })?;
        let end = start
            .checked_add(len)
            .ok_or_else(|| StoreError::FactArchiveIntegrityError {
                detail: "backup frame slice overflow".to_string(),
            })?;
        if end > data_bytes.len() {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: "backup frame slice exceeds backup data length".to_string(),
            }
            .into());
        }
        let decoded = decode_cold_fact_frame(&data_bytes[start..end])?;
        let expected_digest = parse_digest_hex(&entry.fact_digest_hex)?;
        if decoded.record.namespace != entry.namespace
            || decoded.record.key != entry.record_key
            || decoded.operation_id != entry.operation_id
            || decoded.schema != entry.schema_name
            || decoded.schema_version != entry.schema_version
            || decoded.occurred_at_unix_ms != entry.occurred_at_unix_ms
            || decoded.written_at_unix_ms != entry.written_at_unix_ms
            || decoded.fact_digest != expected_digest
        {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: format!(
                    "decoded backup fact mismatch for {}/{}",
                    entry.namespace, entry.record_key
                ),
            }
            .into());
        }
        total_payload = total_payload.saturating_add(decoded.payload.len() as u64);
        records.push(decoded);
    }
    if total_payload != expected_payload_bytes {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "decoded backup payload total mismatch".to_string(),
        }
        .into());
    }
    Ok((manifest, records))
}

/// 从备份清单 URI 推导备份数据文件 URI（保留与主冷数据文件同源校验）。
/// Derives the backup data file URI from a backup manifest URI and primary data URI.
pub(crate) fn backup_data_uri_from_manifest(
    backup_manifest_uri: &str,
    primary_data_uri: &str,
) -> String {
    if backup_manifest_uri.starts_with("backup/")
        && let Some(file_name) = primary_data_uri.strip_prefix("cold/")
    {
        return format!("backup/{file_name}");
    }
    primary_data_uri.to_string()
}

fn pg_i64(value: u64, field: &'static str) -> Result<i64, StorageError> {
    i64::try_from(value).map_err(|_| StoreError::InvalidField(field).into())
}

fn u64_from_pg(value: i64, field: &'static str) -> Result<u64, StorageError> {
    u64::try_from(value).map_err(|_| {
        StorageError::PersistenceProtocol(format!("negative persisted {field}: {value}"))
    })
}

fn opt_u64_from_pg(value: Option<i64>, field: &'static str) -> Result<Option<u64>, StorageError> {
    value.map(|v| u64_from_pg(v, field)).transpose()
}

fn digest_from_pg(bytes: Vec<u8>, field: &'static str) -> Result<[u8; 32], StorageError> {
    bytes.try_into().map_err(|_| {
        StorageError::PersistenceProtocol(format!("persisted {field} is not 32 bytes"))
    })
}

fn parse_partition_row(
    row: &tokio_postgres::Row,
) -> Result<FactArchivePartitionMetadata, StorageError> {
    let state_raw: String = row.get(2);
    let schema_version_i32: i32 = row.get(3);
    let schema_version = u32::try_from(schema_version_i32).map_err(|_| {
        StorageError::PersistenceProtocol(format!("negative schema_version: {schema_version_i32}"))
    })?;
    let manifest_sha256: Option<Vec<u8>> = row.get(8);
    Ok(FactArchivePartitionMetadata {
        partition_id: row.get(0),
        partition_generation: u64_from_pg(row.get(1), "partition_generation")?,
        state: FactArchivePartitionState::parse_str(&state_raw)?,
        schema_version,
        min_written_at_unix_ms: opt_u64_from_pg(row.get(4), "min_written_at_unix_ms")?,
        max_written_at_unix_ms: opt_u64_from_pg(row.get(5), "max_written_at_unix_ms")?,
        row_count: u64_from_pg(row.get(6), "row_count")?,
        payload_bytes: u64_from_pg(row.get(7), "payload_bytes")?,
        manifest_sha256: manifest_sha256
            .map(|b| digest_from_pg(b, "manifest_sha256"))
            .transpose()?,
        cold_manifest_uri: row.get(9),
        reattachable_backup_uri: row.get(10),
        outbox_published_verified: row.get(11),
        consumer_ack_verified: row.get(12),
        reconciliation_verified: row.get(13),
        recovery_drill_verified: row.get(14),
        hot_table_bytes: u64_from_pg(row.get(15), "hot_table_bytes")?,
        hot_index_bytes: u64_from_pg(row.get(16), "hot_index_bytes")?,
        cold_copy_bytes: u64_from_pg(row.get(17), "cold_copy_bytes")?,
        sealed_at_unix_ms: opt_u64_from_pg(row.get(18), "sealed_at_unix_ms")?,
    })
}

const PARTITION_SELECT_COLUMNS: &str = "partition_id, partition_generation, state, schema_version, \
    min_written_at_unix_ms, max_written_at_unix_ms, row_count, payload_bytes, manifest_sha256, \
    cold_manifest_uri, reattachable_backup_uri, outbox_published_verified, consumer_ack_verified, \
    reconciliation_verified, recovery_drill_verified, hot_table_bytes, hot_index_bytes, \
    cold_copy_bytes, sealed_at_unix_ms";

async fn lock_partition_for_update(
    tx: &Transaction<'_>,
    key: &ArchivePartitionKey,
) -> Result<FactArchivePartitionMetadata, StorageError> {
    let generation = pg_i64(key.partition_generation, "partition_generation")?;
    let query = format!(
        "SELECT {PARTITION_SELECT_COLUMNS} FROM dbproxy_fact_archive_partitions WHERE partition_id = $1 AND partition_generation = $2 FOR UPDATE"
    );
    let row = tx
        .query_opt(&query, &[&key.partition_id, &generation])
        .await?
        .ok_or_else(|| StoreError::FactArchivePartitionNotFound {
            partition_id: key.partition_id.clone(),
            partition_generation: key.partition_generation,
        })?;
    parse_partition_row(&row)
}

async fn insert_hot_fact_in_tx(
    tx: &Transaction<'_>,
    partition: &ArchivePartitionKey,
    fact: &FactArchiveRecord,
) -> Result<AppendFactOutcome, StorageError> {
    fact.verify_digest()?;
    let generation = pg_i64(partition.partition_generation, "partition_generation")?;
    let written_at = pg_i64(fact.written_at_unix_ms, "written_at_unix_ms")?;
    let occurred_at = pg_i64(fact.occurred_at_unix_ms, "occurred_at_unix_ms")?;
    let schema_ver = i64::from(fact.schema_version);
    let digest_slice: &[u8] = &fact.fact_digest;

    claim_operation(tx, &fact.operation_id, "multi").await?;
    // 先在同一事务占位永久跨冷热唯一索引，哪怕旧分区已 detached 也绝不复活覆盖。
    let inserted_index = tx
        .query_opt(
            r#"
INSERT INTO dbproxy_fact_archive_index (
    namespace, record_key, operation_id, fact_digest,
    partition_id, partition_generation, storage_tier,
    written_at_unix_ms, occurred_at_unix_ms
)
VALUES ($1, $2, $3, $4, $5, $6, 'hot', $7, $8)
ON CONFLICT (namespace, record_key) DO NOTHING
RETURNING record_key
"#,
            &[
                &fact.record.namespace,
                &fact.record.key,
                &fact.operation_id,
                &digest_slice,
                &partition.partition_id,
                &generation,
                &written_at,
                &occurred_at,
            ],
        )
        .await?;

    if inserted_index.is_none() {
        let existing = tx
            .query_one(
                "SELECT operation_id, fact_digest FROM dbproxy_fact_archive_index WHERE namespace = $1 AND record_key = $2",
                &[&fact.record.namespace, &fact.record.key],
            )
            .await?;
        let existing_op: String = existing.get(0);
        let existing_digest = digest_from_pg(existing.get(1), "fact_digest")?;
        if existing_op == fact.operation_id && existing_digest == fact.fact_digest {
            return Ok(AppendFactOutcome::Duplicate);
        }
        return Err(StoreError::AppendRecordConflict {
            record: fact.record.clone(),
        }
        .into());
    }

    tx.execute(
        r#"
INSERT INTO dbproxy_append_fact_hot_entries (
    partition_id, partition_generation, namespace, record_key, operation_id,
    schema_name, schema_version, payload, occurred_at_unix_ms, written_at_unix_ms, fact_digest
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
"#,
        &[
            &partition.partition_id,
            &generation,
            &fact.record.namespace,
            &fact.record.key,
            &fact.operation_id,
            &fact.schema,
            &schema_ver,
            &fact.payload,
            &occurred_at,
            &written_at,
            &digest_slice,
        ],
    )
    .await?;

    let payload_len = pg_i64(fact.payload.len() as u64, "payload_bytes")?;
    let row_bytes = pg_i64(estimate_hot_row_bytes(fact), "hot_table_bytes")?;
    let index_bytes = pg_i64(estimate_hot_index_bytes(fact), "hot_index_bytes")?;
    tx.execute(
        r#"
UPDATE dbproxy_fact_archive_partitions
SET row_count = row_count + 1,
    payload_bytes = payload_bytes + $3,
    min_written_at_unix_ms = LEAST(COALESCE(min_written_at_unix_ms, $4), $4),
    max_written_at_unix_ms = GREATEST(COALESCE(max_written_at_unix_ms, $4), $4),
    hot_table_bytes = hot_table_bytes + $5,
    hot_index_bytes = hot_index_bytes + $6,
    updated_at = clock_timestamp()
WHERE partition_id = $1 AND partition_generation = $2
"#,
        &[
            &partition.partition_id,
            &generation,
            &payload_len,
            &written_at,
            &row_bytes,
            &index_bytes,
        ],
    )
    .await?;
    Ok(AppendFactOutcome::Applied)
}

async fn count_unpublished_outbox_for_partition(
    tx: &Transaction<'_>,
    partition: &ArchivePartitionKey,
) -> Result<u64, StorageError> {
    let generation = pg_i64(partition.partition_generation, "partition_generation")?;
    let row = tx
        .query_one(
            r#"
SELECT COUNT(*)::BIGINT
FROM dbproxy_outbox AS o
WHERE o.published_at IS NULL
  AND EXISTS (
      SELECT 1
      FROM dbproxy_fact_archive_index AS idx
      WHERE idx.partition_id = $1
        AND idx.partition_generation = $2
        AND idx.operation_id = o.operation_id
  )
"#,
            &[&partition.partition_id, &generation],
        )
        .await?;
    u64_from_pg(row.get(0), "unpublished_outbox_count")
}

impl PostgresSnapshotStore {
    /// 打开（或幂等获取）一个 `open` 状态的归档热分区。
    /// Opens (or idempotently fetches) an `open` hot archive partition.
    pub async fn open_archive_partition(
        &self,
        partition: ArchivePartitionKey,
    ) -> Result<FactArchivePartitionMetadata, StorageError> {
        partition.validate_persisted()?;
        let mut client = self
            .request_client("open_archive_partition", Some(&partition.partition_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let tx = client.transaction().await?;
        let generation = pg_i64(partition.partition_generation, "partition_generation")?;
        let schema_ver = FACT_ARCHIVE_MANIFEST_SCHEMA_VERSION as i32;
        tx.execute(
            r#"
INSERT INTO dbproxy_fact_archive_partitions (
    partition_id, partition_generation, state, schema_version
)
VALUES ($1, $2, 'open', $3)
ON CONFLICT (partition_id, partition_generation) DO NOTHING
"#,
            &[&partition.partition_id, &generation, &schema_ver],
        )
        .await?;
        let meta = lock_partition_for_update(&tx, &partition).await?;
        if meta.state != FactArchivePartitionState::Open {
            return Err(StoreError::FactArchiveInvalidTransition {
                partition_id: partition.partition_id,
                partition_generation: partition.partition_generation,
                from: meta.state.as_str(),
                to: FactArchivePartitionState::Open.as_str(),
            }
            .into());
        }
        tx.commit().await?;
        Ok(meta)
    }

    /// 在目标 `open` 分区内以同一事务原子写入永久跨冷热索引与热事实条目；已冷归档同键必拒。
    /// Atomically inserts into the permanent cross-tier index and hot partition inside one tx.
    pub async fn append_hot_fact(
        &mut self,
        partition: ArchivePartitionKey,
        append: AppendRecord,
        operation_id: &str,
        written_at_unix_ms: u64,
    ) -> Result<AppendFactOutcome, StorageError> {
        partition.validate_persisted()?;
        let fact = FactArchiveRecord::from_append(append, operation_id, written_at_unix_ms)?;
        let mut client = self
            .request_client("append_hot_fact", Some(&fact.operation_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let tx = client.transaction().await?;
        let meta = lock_partition_for_update(&tx, &partition).await?;
        if meta.state != FactArchivePartitionState::Open {
            return Err(StoreError::FactArchivePartitionClosed {
                partition_id: partition.partition_id,
                partition_generation: partition.partition_generation,
                state: meta.state.as_str(),
            }
            .into());
        }
        let outcome = insert_hot_fact_in_tx(&tx, &partition, &fact).await?;
        tx.commit().await?;
        Ok(outcome)
    }

    /// 从既有不可变表 `dbproxy_append_records` 一致快照回填或增量追平未入目录的历史事实到指定 `open` 分区。
    /// Backfills (initial consistent snapshot or incremental delta) legacy `dbproxy_append_records`
    /// rows into the designated `open` backfill partition and permanent index.
    pub async fn backfill_legacy_append_records(
        &mut self,
        target_partition: ArchivePartitionKey,
        assigned_written_at_unix_ms: u64,
    ) -> Result<LegacyBackfillReport, StorageError> {
        target_partition.validate_persisted()?;
        let mut client = self
            .request_client(
                "backfill_legacy_append_records",
                Some(&target_partition.partition_id),
                1,
            )
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let tx = client.transaction().await?;
        let meta = lock_partition_for_update(&tx, &target_partition).await?;
        if meta.state != FactArchivePartitionState::Open {
            return Err(StoreError::FactArchivePartitionClosed {
                partition_id: target_partition.partition_id,
                partition_generation: target_partition.partition_generation,
                state: meta.state.as_str(),
            }
            .into());
        }
        // 在单一事务快照内按稳定字节序扫描尚未进入永久索引的旧事实行。
        let rows = tx
            .query(
                r#"
SELECT a.namespace, a.record_key, a.operation_id, a.schema_name,
       a.schema_version, a.payload, a.occurred_at_unix_ms
FROM dbproxy_append_records AS a
WHERE NOT EXISTS (
    SELECT 1 FROM dbproxy_fact_archive_index AS idx
    WHERE idx.namespace = a.namespace AND idx.record_key = a.record_key
)
ORDER BY a.namespace COLLATE "C", a.record_key COLLATE "C"
"#,
                &[],
            )
            .await?;
        let mut report = LegacyBackfillReport {
            scanned_rows: rows.len() as u64,
            ..Default::default()
        };
        for row in rows {
            let schema_ver_i64: i64 = row.get(4);
            let schema_version = u32::try_from(schema_ver_i64).map_err(|_| {
                StorageError::PersistenceProtocol(format!(
                    "legacy append schema_version out of range: {schema_ver_i64}"
                ))
            })?;
            let occurred_at_unix_ms = u64_from_pg(row.get(6), "occurred_at_unix_ms")?;
            let append = AppendRecord {
                record: RecordKey::new(row.get::<_, String>(0), row.get::<_, String>(1))?,
                schema: row.get(3),
                schema_version,
                payload: row.get(5),
                occurred_at_unix_ms,
            };
            let op_id: String = row.get(2);
            let fact = FactArchiveRecord::from_append(append, op_id, assigned_written_at_unix_ms)?;
            match insert_hot_fact_in_tx(&tx, &target_partition, &fact).await? {
                AppendFactOutcome::Applied => report.inserted_rows += 1,
                AppendFactOutcome::Duplicate => report.already_indexed_rows += 1,
            }
        }
        tx.commit().await?;
        Ok(report)
    }

    /// 阶段 1（`open → sealed`）：按固定切换点封住旧分区并原子打开下一个 `open` 分区。
    /// Stage 1 (`open -> sealed`): seals the current partition and atomically opens its successor.
    pub async fn seal_archive_partition(
        &mut self,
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
        let sealed_at = pg_i64(sealed_at_unix_ms, "sealed_at_unix_ms")?;
        let mut client = self
            .request_client("seal_archive_partition", Some(&current.partition_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let tx = client.transaction().await?;
        let next_gen = pg_i64(next_open.partition_generation, "partition_generation")?;
        let schema_ver = FACT_ARCHIVE_MANIFEST_SCHEMA_VERSION as i32;
        tx.execute(
            r#"
INSERT INTO dbproxy_fact_archive_partitions (
    partition_id, partition_generation, state, schema_version
)
VALUES ($1, $2, 'open', $3)
ON CONFLICT (partition_id, partition_generation) DO NOTHING
"#,
            &[&next_open.partition_id, &next_gen, &schema_ver],
        )
        .await?;
        // 按规范序锁定两个分区行，消除并发 seal 场景的锁序死锁。
        let (mut current_meta, next_meta) = if current < next_open {
            let cur = lock_partition_for_update(&tx, &current).await?;
            let nxt = lock_partition_for_update(&tx, &next_open).await?;
            (cur, nxt)
        } else {
            let nxt = lock_partition_for_update(&tx, &next_open).await?;
            let cur = lock_partition_for_update(&tx, &current).await?;
            (cur, nxt)
        };
        let already_sealed = match current_meta.state {
            FactArchivePartitionState::Open => {
                if next_meta.state != FactArchivePartitionState::Open {
                    return Err(StoreError::FactArchiveInvalidTransition {
                        partition_id: next_open.partition_id,
                        partition_generation: next_open.partition_generation,
                        from: next_meta.state.as_str(),
                        to: FactArchivePartitionState::Open.as_str(),
                    }
                    .into());
                }
                let generation = pg_i64(current.partition_generation, "partition_generation")?;
                tx.execute(
                    r#"
UPDATE dbproxy_fact_archive_partitions
SET state = 'sealed',
    sealed_at_unix_ms = $3,
    updated_at = clock_timestamp()
WHERE partition_id = $1 AND partition_generation = $2
"#,
                    &[&current.partition_id, &generation, &sealed_at],
                )
                .await?;
                current_meta.state = FactArchivePartitionState::Sealed;
                current_meta.sealed_at_unix_ms = Some(sealed_at_unix_ms);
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
        tx.commit().await?;
        Ok(SealPartitionOutcome {
            sealed: current_meta,
            next_open: next_meta,
            already_sealed,
        })
    }

    /// 阶段 2（`sealed → copied`）：导出确定性冷副本、清单与可重新挂接备份；中途失败不改库且保留可读热副本。
    /// Stage 2 (`sealed -> copied`): exports deterministic cold data, manifest, and reattachable backup.
    pub async fn export_archive_partition_to_cold(
        &mut self,
        partition: ArchivePartitionKey,
        cold_store: &dyn FactColdStore,
    ) -> Result<FactArchivePartitionMetadata, StorageError> {
        partition.validate_persisted()?;
        let generation = pg_i64(partition.partition_generation, "partition_generation")?;
        let (meta_snapshot, records) = {
            let mut client = self
                .request_client(
                    "export_archive_partition_read",
                    Some(&partition.partition_id),
                    1,
                )
                .await?;
            client.ensure_connected().await?;
            let tx = client.transaction().await?;
            let meta = lock_partition_for_update(&tx, &partition).await?;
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
            let rows = tx
                .query(
                    r#"
SELECT namespace, record_key, operation_id, schema_name, schema_version,
       payload, occurred_at_unix_ms, written_at_unix_ms, fact_digest
FROM dbproxy_append_fact_hot_entries
WHERE partition_id = $1 AND partition_generation = $2
ORDER BY namespace COLLATE "C", record_key COLLATE "C"
"#,
                    &[&partition.partition_id, &generation],
                )
                .await?;
            let mut records = Vec::with_capacity(rows.len());
            for row in rows {
                let schema_ver_i64: i64 = row.get(4);
                let schema_version = u32::try_from(schema_ver_i64).map_err(|_| {
                    StorageError::PersistenceProtocol(format!(
                        "hot fact schema_version out of range: {schema_ver_i64}"
                    ))
                })?;
                let record = FactArchiveRecord {
                    record: RecordKey::new(row.get::<_, String>(0), row.get::<_, String>(1))?,
                    operation_id: row.get(2),
                    schema: row.get(3),
                    schema_version,
                    payload: row.get(5),
                    occurred_at_unix_ms: u64_from_pg(row.get(6), "occurred_at_unix_ms")?,
                    written_at_unix_ms: u64_from_pg(row.get(7), "written_at_unix_ms")?,
                    fact_digest: digest_from_pg(row.get(8), "fact_digest")?,
                };
                record.verify_digest()?;
                records.push(record);
            }
            tx.commit().await?;
            (meta, records)
        };

        if records.len() as u64 != meta_snapshot.row_count {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: format!(
                    "hot row count {} differs from partition metadata {}",
                    records.len(),
                    meta_snapshot.row_count
                ),
            }
            .into());
        }

        let data_uri = LocalFileColdStore::cold_data_uri(&partition);
        let built = build_cold_partition_artifacts(&partition, &records, data_uri)?;
        let locations = cold_store
            .write_partition_artifacts(&partition, &built.data_bytes, &built.manifest_json)
            .await?;
        validate_archive_uri(&locations.data_file_uri, "cold.data_file_uri")?;
        validate_archive_uri(&locations.cold_manifest_uri, "cold.cold_manifest_uri")?;
        validate_archive_uri(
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

        let mut client = self
            .request_client(
                "export_archive_partition_commit",
                Some(&partition.partition_id),
                1,
            )
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let tx = client.transaction().await?;
        let meta = lock_partition_for_update(&tx, &partition).await?;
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
        let manifest_sha_slice: &[u8] = &built.manifest_sha256;
        let cold_bytes_pg = pg_i64(locations.cold_copy_bytes, "cold_copy_bytes")?;
        tx.execute(
            r#"
UPDATE dbproxy_fact_archive_partitions
SET state = 'copied',
    manifest_sha256 = $3,
    cold_manifest_uri = $4,
    reattachable_backup_uri = $5,
    cold_copy_bytes = $6,
    updated_at = clock_timestamp()
WHERE partition_id = $1 AND partition_generation = $2
"#,
            &[
                &partition.partition_id,
                &generation,
                &manifest_sha_slice,
                &locations.cold_manifest_uri,
                &locations.reattachable_backup_uri,
                &cold_bytes_pg,
            ],
        )
        .await?;

        for (updated_rows, entry) in built.manifest.entries.iter().enumerate() {
            let offset_pg = pg_i64(entry.cold_offset, "cold_offset")?;
            let bytes_pg = pg_i64(entry.cold_bytes, "cold_bytes")?;
            let digest = parse_digest_hex(&entry.fact_digest_hex)?;
            let digest_slice: &[u8] = &digest;
            let updated = tx
                .execute(
                    r#"
UPDATE dbproxy_fact_archive_index
SET cold_uri = $3,
    cold_offset = $4,
    cold_bytes = $5
WHERE namespace = $1 AND record_key = $2
  AND partition_id = $6 AND partition_generation = $7
  AND fact_digest = $8
"#,
                    &[
                        &entry.namespace,
                        &entry.record_key,
                        &locations.data_file_uri,
                        &offset_pg,
                        &bytes_pg,
                        &partition.partition_id,
                        &generation,
                        &digest_slice,
                    ],
                )
                .await?;
            if updated != 1 {
                return Err(StoreError::FactArchiveIndexMissing {
                    partition_id: partition.partition_id,
                    partition_generation: partition.partition_generation,
                    expected_rows: meta.row_count,
                    indexed_rows: updated_rows as u64,
                }
                .into());
            }
        }
        let updated_meta = lock_partition_for_update(&tx, &partition).await?;
        tx.commit().await?;
        Ok(updated_meta)
    }

    /// 阶段 3（`copied → verified`）：独立重新打开冷副本逐条验签、抽样随机冷读对账，
    /// 并分别核验 outbox 投递状态、业务消费回执与对账进度。
    /// Stage 3 (`copied -> verified`): independently verifies cold artifacts, sampled replay,
    /// and records outbox/consumer-ack/reconciliation verification flags separately.
    pub async fn verify_cold_archive_partition(
        &mut self,
        partition: ArchivePartitionKey,
        cold_store: &dyn FactColdStore,
        input: FactArchiveVerificationInput,
    ) -> Result<VerifyColdPartitionOutcome, StorageError> {
        partition.validate_persisted()?;
        let generation = pg_i64(partition.partition_generation, "partition_generation")?;
        let meta = {
            let mut client = self
                .read_client(
                    "verify_cold_archive_partition",
                    Some(&partition.partition_id),
                    1,
                )
                .await?;
            client.ensure_connected().await?;
            let query = format!(
                "SELECT {PARTITION_SELECT_COLUMNS} FROM dbproxy_fact_archive_partitions WHERE partition_id = $1 AND partition_generation = $2"
            );
            let row = client
                .query_opt(&query, &[&partition.partition_id, &generation])
                .await?
                .ok_or_else(|| StoreError::FactArchivePartitionNotFound {
                    partition_id: partition.partition_id.clone(),
                    partition_generation: partition.partition_generation,
                })?;
            parse_partition_row(&row)?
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
                detail: "partition is missing manifest checksum or cold URIs".to_string(),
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

        // 抽样随机冷读与热表/索引逐字节对账。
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
                    detail: "sampled cold slice does not match full cold file decode".to_string(),
                }
                .into());
            }
            sampled_records.push((decoded, entry.cold_offset, entry.cold_bytes));
        }

        let mut client = self
            .request_client(
                "verify_cold_archive_partition_commit",
                Some(&partition.partition_id),
                1,
            )
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let tx = client.transaction().await?;
        let locked = lock_partition_for_update(&tx, &partition).await?;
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
                detail: "partition manifest metadata changed during cold verification".to_string(),
            }
            .into());
        }

        for (sample, expected_offset, expected_bytes) in &sampled_records {
            let hot_row = tx
                .query_opt(
                    r#"
SELECT h.operation_id, h.schema_name, h.schema_version, h.payload,
       h.occurred_at_unix_ms, h.written_at_unix_ms, h.fact_digest,
       idx.operation_id, idx.fact_digest, idx.cold_uri, idx.cold_offset, idx.cold_bytes
FROM dbproxy_append_fact_hot_entries AS h
LEFT JOIN dbproxy_fact_archive_index AS idx
  ON idx.namespace = h.namespace
 AND idx.record_key = h.record_key
 AND idx.partition_id = h.partition_id
 AND idx.partition_generation = h.partition_generation
WHERE h.partition_id = $1 AND h.partition_generation = $2
  AND h.namespace = $3 AND h.record_key = $4
"#,
                    &[
                        &partition.partition_id,
                        &generation,
                        &sample.record.namespace,
                        &sample.record.key,
                    ],
                )
                .await?
                .ok_or_else(|| StoreError::FactArchiveIntegrityError {
                    detail: format!(
                        "sampled fact {}/{} missing from hot table during verify",
                        sample.record.namespace, sample.record.key
                    ),
                })?;
            let schema_ver_i64: i64 = hot_row.get(2);
            let schema_version = u32::try_from(schema_ver_i64).map_err(|_| {
                StorageError::PersistenceProtocol(format!(
                    "hot fact schema_version out of range: {schema_ver_i64}"
                ))
            })?;
            let hot_record = FactArchiveRecord {
                record: sample.record.clone(),
                operation_id: hot_row.get(0),
                schema: hot_row.get(1),
                schema_version,
                payload: hot_row.get(3),
                occurred_at_unix_ms: u64_from_pg(hot_row.get(4), "occurred_at_unix_ms")?,
                written_at_unix_ms: u64_from_pg(hot_row.get(5), "written_at_unix_ms")?,
                fact_digest: digest_from_pg(hot_row.get(6), "fact_digest")?,
            };
            if hot_record != *sample {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: format!(
                        "sampled cold fact {}/{} diverges from hot table",
                        sample.record.namespace, sample.record.key
                    ),
                }
                .into());
            }
            let Some(idx_op) = hot_row.get::<_, Option<String>>(7) else {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: format!(
                        "sampled fact {}/{} missing from permanent archive index during verify",
                        sample.record.namespace, sample.record.key
                    ),
                }
                .into());
            };
            let idx_digest = digest_from_pg(
                hot_row.get::<_, Option<Vec<u8>>>(8).unwrap_or_default(),
                "index.fact_digest",
            )?;
            let idx_uri: Option<String> = hot_row.get(9);
            let idx_offset = opt_u64_from_pg(hot_row.get(10), "index.cold_offset")?;
            let idx_bytes = opt_u64_from_pg(hot_row.get(11), "index.cold_bytes")?;
            if idx_op != sample.operation_id
                || idx_digest != sample.fact_digest
                || idx_uri.as_deref() != Some(manifest.data_file_uri.as_str())
                || idx_offset != Some(*expected_offset)
                || idx_bytes != Some(*expected_bytes)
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

        // 数据库层真实检查 dbproxy_outbox 是否仍存在未发布事件，与外部声明取逻辑与。
        let unpublished_outbox = count_unpublished_outbox_for_partition(&tx, &partition).await?;
        let actual_outbox_verified = input.outbox_published_verified && unpublished_outbox == 0;

        tx.execute(
            r#"
UPDATE dbproxy_fact_archive_partitions
SET state = 'verified',
    outbox_published_verified = $3,
    consumer_ack_verified = $4,
    reconciliation_verified = $5,
    updated_at = clock_timestamp()
WHERE partition_id = $1 AND partition_generation = $2
"#,
            &[
                &partition.partition_id,
                &generation,
                &actual_outbox_verified,
                &input.consumer_ack_verified,
                &input.reconciliation_verified,
            ],
        )
        .await?;
        let updated = lock_partition_for_update(&tx, &partition).await?;
        tx.commit().await?;
        Ok(VerifyColdPartitionOutcome {
            partition: updated,
            verified_rows: records.len() as u64,
            sampled_rows: sampled_records.len(),
        })
    }

    /// 执行可重新挂接备份的真实只读恢复演练，全量验签通过后记录 `recovery_drill_verified = true`。
    /// Runs a real read-only recovery drill against the reattachable backup copy before setting `recovery_drill_verified`.
    pub async fn run_archive_recovery_drill(
        &mut self,
        partition: ArchivePartitionKey,
        cold_store: &dyn FactColdStore,
    ) -> Result<FactArchivePartitionMetadata, StorageError> {
        partition.validate_persisted()?;
        let generation = pg_i64(partition.partition_generation, "partition_generation")?;
        let mut client = self
            .request_client(
                "run_archive_recovery_drill",
                Some(&partition.partition_id),
                1,
            )
            .await?;
        client.ensure_connected().await?;
        let meta = {
            let query = format!(
                "SELECT {PARTITION_SELECT_COLUMNS} FROM dbproxy_fact_archive_partitions WHERE partition_id = $1 AND partition_generation = $2"
            );
            let row = client
                .query_opt(&query, &[&partition.partition_id, &generation])
                .await?
                .ok_or_else(|| StoreError::FactArchivePartitionNotFound {
                    partition_id: partition.partition_id.clone(),
                    partition_generation: partition.partition_generation,
                })?;
            parse_partition_row(&row)?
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

        let tx = client.transaction().await?;
        let locked = lock_partition_for_update(&tx, &partition).await?;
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
        tx.execute(
            r#"
UPDATE dbproxy_fact_archive_partitions
SET recovery_drill_verified = TRUE,
    updated_at = clock_timestamp()
WHERE partition_id = $1 AND partition_generation = $2
"#,
            &[&partition.partition_id, &generation],
        )
        .await?;
        let updated = lock_partition_for_update(&tx, &partition).await?;
        tx.commit().await?;
        Ok(updated)
    }

    /// 阶段 4（`verified → detached`）：全部硬门禁齐备且摘除前冷读探针通过后，才在受控事务内摘除热副本。
    /// 任一门禁不满足或永久索引缺失均立即拒绝且完整保留热副本。
    /// Stage 4 (`verified -> detached`): releases hot rows only after every hard gate and live cold probe passes.
    pub async fn detach_verified_archive_partition(
        &mut self,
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
        let generation = pg_i64(partition.partition_generation, "partition_generation")?;
        // 1. 先在无写锁快照上做快速门禁预检并在 PG 事务外完成冷读探针，避免外部冷读 I/O 长期占用行锁。
        let (expected_sha, manifest_uri, backup_uri, snapshot_rows, snapshot_payload) = {
            let mut client = self
                .read_client(
                    "detach_verified_archive_partition_preflight",
                    Some(&partition.partition_id),
                    1,
                )
                .await?;
            client.ensure_connected().await?;
            let query = format!(
                "SELECT {PARTITION_SELECT_COLUMNS} FROM dbproxy_fact_archive_partitions WHERE partition_id = $1 AND partition_generation = $2"
            );
            let row = client
                .query_opt(&query, &[&partition.partition_id, &generation])
                .await?
                .ok_or_else(|| StoreError::FactArchivePartitionNotFound {
                    partition_id: partition.partition_id.clone(),
                    partition_generation: partition.partition_generation,
                })?;
            let meta = parse_partition_row(&row)?;
            if meta.state == FactArchivePartitionState::Detached {
                return Ok(DetachPartitionOutcome {
                    partition: meta,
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
            if !meta.outbox_published_verified {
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
            let (Some(sha), Some(m_uri), Some(b_uri)) = (
                meta.manifest_sha256,
                meta.cold_manifest_uri,
                meta.reattachable_backup_uri,
            ) else {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: "partition missing cold manifest metadata".to_string(),
                }
                .into());
            };
            (sha, m_uri, b_uri, meta.row_count, meta.payload_bytes)
        };

        // 摘除前在事务外实时执行冷读探针，确认冷副本及可重挂备份当前可用且未遭篡改。
        let (manifest, records) = verify_cold_artifacts_independently(
            &partition,
            expected_sha,
            &manifest_uri,
            &backup_uri,
            snapshot_rows,
            snapshot_payload,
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

        // 2. 在写事务内锁定分区并二次校验所有硬门禁、实时 outbox、manifest 一致性与永久索引完整性。
        let mut client = self
            .request_client(
                "detach_verified_archive_partition",
                Some(&partition.partition_id),
                1,
            )
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let tx = client.transaction().await?;
        let meta = lock_partition_for_update(&tx, &partition).await?;
        if meta.state == FactArchivePartitionState::Detached {
            tx.commit().await?;
            return Ok(DetachPartitionOutcome {
                partition: meta,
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
        let unpublished_outbox = count_unpublished_outbox_for_partition(&tx, &partition).await?;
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
        let reference_ts = meta.max_written_at_unix_ms.or(meta.sealed_at_unix_ms);
        let Some(reference_ts) = reference_ts else {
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

        // 核验跨冷热永久索引完整覆盖全部热行且具备合法冷定位，索引缺失立即停止摘除。
        let indexed_count_row = tx
            .query_one(
                r#"
SELECT COUNT(*)::BIGINT
FROM dbproxy_fact_archive_index
WHERE partition_id = $1 AND partition_generation = $2
  AND cold_uri IS NOT NULL AND cold_offset IS NOT NULL AND cold_bytes IS NOT NULL
"#,
                &[&partition.partition_id, &generation],
            )
            .await?;
        let indexed_rows = u64_from_pg(indexed_count_row.get(0), "indexed_rows")?;
        let missing_hot_index_row = tx
            .query_one(
                r#"
SELECT COUNT(*)::BIGINT
FROM dbproxy_append_fact_hot_entries AS h
WHERE h.partition_id = $1 AND h.partition_generation = $2
  AND NOT EXISTS (
      SELECT 1 FROM dbproxy_fact_archive_index AS idx
      WHERE idx.namespace = h.namespace
        AND idx.record_key = h.record_key
        AND idx.partition_id = h.partition_id
        AND idx.partition_generation = h.partition_generation
        AND idx.fact_digest = h.fact_digest
        AND idx.cold_uri IS NOT NULL
        AND idx.cold_offset IS NOT NULL
        AND idx.cold_bytes IS NOT NULL
  )
"#,
                &[&partition.partition_id, &generation],
            )
            .await?;
        let unindexed_hot = u64_from_pg(missing_hot_index_row.get(0), "unindexed_hot")?;
        if indexed_rows != meta.row_count || unindexed_hot > 0 {
            return Err(StoreError::FactArchiveIndexMissing {
                partition_id: partition.partition_id,
                partition_generation: partition.partition_generation,
                expected_rows: meta.row_count,
                indexed_rows,
            }
            .into());
        }

        // 事务内二次冷副本完整性复核：封堵事务外探针与事务内热行摘除之间的 TOCTOU 窗口；
        // 若冷副本或可重挂备份在此间隙被删除或篡改，立即拒绝并回滚，完整保留热副本。
        let (tx_manifest, tx_records) = verify_cold_artifacts_independently(
            &partition,
            expected_sha,
            &manifest_uri,
            &backup_uri,
            meta.row_count,
            meta.payload_bytes,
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
                    detail: "in-tx pre-detach cold read verification failed".to_string(),
                }
                .into());
            }
        }

        // 受控摘除：仅在本事务开启局部开关并由触发器二次校验分区状态与门禁后删除热行。
        tx.execute(
            "SELECT set_config('dbproxy.fact_archive_controlled_detach', 'on', true)",
            &[],
        )
        .await?;
        let removed_hot_rows = tx
            .execute(
                "DELETE FROM dbproxy_append_fact_hot_entries WHERE partition_id = $1 AND partition_generation = $2",
                &[&partition.partition_id, &generation],
            )
            .await?;
        tx.execute(
            "SELECT set_config('dbproxy.fact_archive_controlled_detach', 'off', true)",
            &[],
        )
        .await?;
        tx.execute(
            r#"
UPDATE dbproxy_fact_archive_index
SET storage_tier = 'cold'
WHERE partition_id = $1 AND partition_generation = $2
"#,
            &[&partition.partition_id, &generation],
        )
        .await?;
        tx.execute(
            r#"
UPDATE dbproxy_fact_archive_partitions
SET state = 'detached',
    hot_table_bytes = 0,
    hot_index_bytes = 0,
    updated_at = clock_timestamp()
WHERE partition_id = $1 AND partition_generation = $2
"#,
            &[&partition.partition_id, &generation],
        )
        .await?;
        let updated = lock_partition_for_update(&tx, &partition).await?;
        tx.commit().await?;
        Ok(DetachPartitionOutcome {
            partition: updated,
            removed_hot_rows,
            already_detached: false,
        })
    }

    /// 跨冷热透明读取单条不可变追加事实：按永久索引自动路由热表或已摘除冷副本，并逐条验签。
    /// Transparently reads a fact from hot storage or a detached cold copy, verifying `fact_digest`.
    pub async fn load_archived_fact(
        &self,
        record: &RecordKey,
        cold_store: &dyn FactColdStore,
    ) -> Result<Option<FactArchiveRecord>, StorageError> {
        record.validate()?;
        let index_entry = {
            let mut client = self
                .read_client("load_archived_fact", Some(&record.key), 1)
                .await?;
            let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
            let _kind_timer = self.metrics.latency.start(Stage::PostgresReadOperation);
            client.ensure_connected().await?;
            let row = client
                .query_opt(
                    r#"
SELECT idx.operation_id, idx.fact_digest, idx.partition_id, idx.partition_generation,
       idx.storage_tier, idx.cold_uri, idx.cold_offset, idx.cold_bytes,
       idx.written_at_unix_ms, idx.occurred_at_unix_ms,
       h.schema_name, h.schema_version, h.payload
FROM dbproxy_fact_archive_index AS idx
LEFT JOIN dbproxy_append_fact_hot_entries AS h
  ON h.partition_id = idx.partition_id
 AND h.partition_generation = idx.partition_generation
 AND h.namespace = idx.namespace
 AND h.record_key = idx.record_key
WHERE idx.namespace = $1 AND idx.record_key = $2
"#,
                    &[&record.namespace, &record.key],
                )
                .await?;
            let Some(row) = row else {
                return Ok(None);
            };
            let tier_raw: String = row.get(4);
            let storage_tier = FactStorageTier::parse_str(&tier_raw)?;
            let operation_id: String = row.get(0);
            let fact_digest = digest_from_pg(row.get(1), "fact_digest")?;
            let written_at_unix_ms = u64_from_pg(row.get(8), "written_at_unix_ms")?;
            let occurred_at_unix_ms = u64_from_pg(row.get(9), "occurred_at_unix_ms")?;
            if storage_tier == FactStorageTier::Hot {
                let Some(schema_name) = row.get::<_, Option<String>>(10) else {
                    return Err(StoreError::FactArchiveIntegrityError {
                        detail: format!(
                            "hot index entry {}/{} missing hot payload row",
                            record.namespace, record.key
                        ),
                    }
                    .into());
                };
                let schema_ver_i64: i64 = row.get::<_, Option<i64>>(11).unwrap_or(-1);
                let schema_version = u32::try_from(schema_ver_i64).map_err(|_| {
                    StorageError::PersistenceProtocol("invalid hot schema_version".into())
                })?;
                let payload: Vec<u8> = row.get::<_, Option<Vec<u8>>>(12).unwrap_or_default();
                let fact = FactArchiveRecord {
                    record: record.clone(),
                    operation_id,
                    schema: schema_name,
                    schema_version,
                    payload,
                    occurred_at_unix_ms,
                    written_at_unix_ms,
                    fact_digest,
                };
                fact.verify_digest()?;
                return Ok(Some(fact));
            }
            FactArchiveIndexEntry {
                record: record.clone(),
                operation_id,
                fact_digest,
                partition_id: row.get(2),
                partition_generation: u64_from_pg(row.get(3), "partition_generation")?,
                storage_tier,
                cold_uri: row.get(5),
                cold_offset: opt_u64_from_pg(row.get(6), "cold_offset")?,
                cold_bytes: opt_u64_from_pg(row.get(7), "cold_bytes")?,
                written_at_unix_ms,
                occurred_at_unix_ms,
            }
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
                    "cold fact {}/{} does not match permanent archive index",
                    record.namespace, record.key
                ),
            }
            .into());
        }
        Ok(Some(decoded))
    }

    /// 从保留的可重新挂接副本将已 `detached` 分区还原回热表并切回 `verified` 状态。
    /// Reattaches a `detached` partition back into hot storage from its reattachable backup copy.
    pub async fn reattach_archive_partition(
        &mut self,
        partition: ArchivePartitionKey,
        cold_store: &dyn FactColdStore,
    ) -> Result<ReattachPartitionOutcome, StorageError> {
        partition.validate_persisted()?;
        let generation = pg_i64(partition.partition_generation, "partition_generation")?;
        let meta = {
            let mut client = self
                .read_client(
                    "reattach_archive_partition_meta",
                    Some(&partition.partition_id),
                    1,
                )
                .await?;
            client.ensure_connected().await?;
            let query = format!(
                "SELECT {PARTITION_SELECT_COLUMNS} FROM dbproxy_fact_archive_partitions WHERE partition_id = $1 AND partition_generation = $2"
            );
            let row = client
                .query_opt(&query, &[&partition.partition_id, &generation])
                .await?
                .ok_or_else(|| StoreError::FactArchivePartitionNotFound {
                    partition_id: partition.partition_id.clone(),
                    partition_generation: partition.partition_generation,
                })?;
            parse_partition_row(&row)?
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
        let (_manifest, records) = verify_backup_artifacts_for_reattach(
            &partition,
            expected_sha,
            backup_uri,
            meta.row_count,
            meta.payload_bytes,
            cold_store,
        )
        .await?;

        let mut client = self
            .request_client(
                "reattach_archive_partition_commit",
                Some(&partition.partition_id),
                1,
            )
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let tx = client.transaction().await?;
        let locked = lock_partition_for_update(&tx, &partition).await?;
        if locked.state == FactArchivePartitionState::Verified {
            tx.commit().await?;
            return Ok(ReattachPartitionOutcome {
                partition: locked,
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

        let mut restored_hot_rows = 0_u64;
        let mut hot_table_bytes = 0_u64;
        let mut hot_index_bytes = 0_u64;
        for fact in &records {
            let schema_ver = i64::from(fact.schema_version);
            let occurred_at = pg_i64(fact.occurred_at_unix_ms, "occurred_at_unix_ms")?;
            let written_at = pg_i64(fact.written_at_unix_ms, "written_at_unix_ms")?;
            let digest_slice: &[u8] = &fact.fact_digest;
            let inserted = tx
                .execute(
                    r#"
INSERT INTO dbproxy_append_fact_hot_entries (
    partition_id, partition_generation, namespace, record_key, operation_id,
    schema_name, schema_version, payload, occurred_at_unix_ms, written_at_unix_ms, fact_digest
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT (partition_id, partition_generation, namespace, record_key) DO NOTHING
"#,
                    &[
                        &partition.partition_id,
                        &generation,
                        &fact.record.namespace,
                        &fact.record.key,
                        &fact.operation_id,
                        &fact.schema,
                        &schema_ver,
                        &fact.payload,
                        &occurred_at,
                        &written_at,
                        &digest_slice,
                    ],
                )
                .await?;
            restored_hot_rows += inserted;
            hot_table_bytes = hot_table_bytes.saturating_add(estimate_hot_row_bytes(fact));
            hot_index_bytes = hot_index_bytes.saturating_add(estimate_hot_index_bytes(fact));
        }
        tx.execute(
            r#"
UPDATE dbproxy_fact_archive_index
SET storage_tier = 'hot'
WHERE partition_id = $1 AND partition_generation = $2
"#,
            &[&partition.partition_id, &generation],
        )
        .await?;
        let hot_table_pg = pg_i64(hot_table_bytes, "hot_table_bytes")?;
        let hot_index_pg = pg_i64(hot_index_bytes, "hot_index_bytes")?;
        tx.execute(
            r#"
UPDATE dbproxy_fact_archive_partitions
SET state = 'verified',
    hot_table_bytes = $3,
    hot_index_bytes = $4,
    updated_at = clock_timestamp()
WHERE partition_id = $1 AND partition_generation = $2
"#,
            &[
                &partition.partition_id,
                &generation,
                &hot_table_pg,
                &hot_index_pg,
            ],
        )
        .await?;
        let updated = lock_partition_for_update(&tx, &partition).await?;
        tx.commit().await?;
        Ok(ReattachPartitionOutcome {
            partition: updated,
            restored_hot_rows,
            already_reattached: false,
        })
    }

    /// 备份恢复重建跨冷热永久唯一索引：从已验证冷副本清单与现存热表重建并核对唯一键目录。
    /// Rebuilds and verifies the permanent cross-tier unique index from cold manifests and live hot rows.
    pub async fn rebuild_archive_index_from_cold_and_hot(
        &mut self,
        cold_store: &dyn FactColdStore,
    ) -> Result<FactArchiveIndexRebuildReport, StorageError> {
        let manifest_uris = cold_store.list_primary_manifests().await?;
        let mut verified_manifests = Vec::with_capacity(manifest_uris.len());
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
            verified_manifests.push((
                key,
                manifest,
                records,
                manifest_sha,
                manifest_uri,
                backup_uri,
                cold_copy_bytes,
            ));
        }

        let mut client = self
            .request_client("rebuild_archive_index", None, 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let tx = client.transaction().await?;
        let mut report = FactArchiveIndexRebuildReport::default();

        // 1. 先重建所有热表中存在但索引缺失的条目。
        let hot_rows = tx
            .query(
                r#"
SELECT partition_id, partition_generation, namespace, record_key, operation_id,
       fact_digest, written_at_unix_ms, occurred_at_unix_ms
FROM dbproxy_append_fact_hot_entries
ORDER BY namespace COLLATE "C", record_key COLLATE "C"
"#,
                &[],
            )
            .await?;
        let mut hot_entries_map: HashMap<RecordKey, (ArchivePartitionKey, [u8; 32])> =
            HashMap::with_capacity(hot_rows.len());
        for row in hot_rows {
            let pid: String = row.get(0);
            let generation: i64 = row.get(1);
            let generation_u64 = u64_from_pg(generation, "partition_generation")?;
            let ns: String = row.get(2);
            let rk: String = row.get(3);
            let op_id: String = row.get(4);
            let digest = digest_from_pg(row.get(5), "fact_digest")?;
            let written_at: i64 = row.get(6);
            let occurred_at: i64 = row.get(7);
            let rec_key = RecordKey::new(ns.clone(), rk.clone())?;
            hot_entries_map.insert(
                rec_key,
                (ArchivePartitionKey::new(&pid, generation_u64)?, digest),
            );
            claim_operation(&tx, &op_id, "multi").await?;
            let digest_slice: &[u8] = &digest;
            let inserted = tx
                .execute(
                    r#"
INSERT INTO dbproxy_fact_archive_index (
    namespace, record_key, operation_id, fact_digest,
    partition_id, partition_generation, storage_tier,
    written_at_unix_ms, occurred_at_unix_ms
)
VALUES ($1, $2, $3, $4, $5, $6, 'hot', $7, $8)
ON CONFLICT (namespace, record_key) DO NOTHING
"#,
                    &[
                        &ns,
                        &rk,
                        &op_id,
                        &digest_slice,
                        &pid,
                        &generation,
                        &written_at,
                        &occurred_at,
                    ],
                )
                .await?;
            if inserted == 0 {
                let existing = tx
                    .query_one(
                        "SELECT operation_id, fact_digest, partition_id, partition_generation FROM dbproxy_fact_archive_index WHERE namespace = $1 AND record_key = $2",
                        &[&ns, &rk],
                    )
                    .await?;
                let existing_op: String = existing.get(0);
                let existing_digest = digest_from_pg(existing.get(1), "fact_digest")?;
                let existing_pid: String = existing.get(2);
                let existing_gen: i64 = existing.get(3);
                if existing_op != op_id
                    || existing_digest != digest
                    || existing_pid != pid
                    || existing_gen != generation
                {
                    return Err(StoreError::FactArchiveIntegrityError {
                        detail: format!("hot index conflict during rebuild for {ns}/{rk}"),
                    }
                    .into());
                }
            }
            report.rebuilt_hot_entries += inserted;
        }

        // 2. 再按已验证冷副本清单补齐分区元数据与冷索引条目。
        for (key, manifest, records, manifest_sha, manifest_uri, backup_uri, cold_copy_bytes) in
            verified_manifests
        {
            let generation = pg_i64(key.partition_generation, "partition_generation")?;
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

            let schema_ver = manifest.schema_version as i32;
            let min_w = manifest
                .min_written_at_unix_ms
                .map(|v| pg_i64(v, "min_written_at_unix_ms"))
                .transpose()?;
            let max_w = manifest
                .max_written_at_unix_ms
                .map(|v| pg_i64(v, "max_written_at_unix_ms"))
                .transpose()?;
            let row_count_pg = pg_i64(manifest.row_count, "row_count")?;
            let payload_pg = pg_i64(manifest.payload_bytes, "payload_bytes")?;
            let cold_pg = pg_i64(cold_copy_bytes, "cold_copy_bytes")?;
            let sha_slice: &[u8] = &manifest_sha;
            let (rebuilt_state, rebuilt_verified_flags, hot_table_pg, hot_index_pg) =
                if matched_hot_count == 0 {
                    // 冷副本无热行残留：补建为 detached，且不伪造 consumer_ack_verified。
                    ("detached", true, 0_i64, 0_i64)
                } else {
                    let h_table = records.iter().fold(0_u64, |acc, r| {
                        acc.saturating_add(estimate_hot_row_bytes(r))
                    });
                    let h_index = records.iter().fold(0_u64, |acc, r| {
                        acc.saturating_add(estimate_hot_index_bytes(r))
                    });
                    (
                        "copied",
                        false,
                        pg_i64(h_table, "hot_table_bytes")?,
                        pg_i64(h_index, "hot_index_bytes")?,
                    )
                };
            tx.execute(
                r#"
INSERT INTO dbproxy_fact_archive_partitions (
    partition_id, partition_generation, state, schema_version,
    min_written_at_unix_ms, max_written_at_unix_ms, row_count, payload_bytes,
    manifest_sha256, cold_manifest_uri, reattachable_backup_uri,
    outbox_published_verified, consumer_ack_verified, reconciliation_verified,
    recovery_drill_verified, hot_table_bytes, hot_index_bytes, cold_copy_bytes,
    sealed_at_unix_ms
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, FALSE, $12, $12, $13, $14, $15, $6)
ON CONFLICT (partition_id, partition_generation) DO NOTHING
"#,
                &[
                    &key.partition_id,
                    &generation,
                    &rebuilt_state,
                    &schema_ver,
                    &min_w,
                    &max_w,
                    &row_count_pg,
                    &payload_pg,
                    &sha_slice,
                    &manifest_uri,
                    &backup_uri,
                    &rebuilt_verified_flags,
                    &hot_table_pg,
                    &hot_index_pg,
                    &cold_pg,
                ],
            )
            .await?;

            for entry in &manifest.entries {
                let rec_key = RecordKey::new(&entry.namespace, &entry.record_key)?;
                let digest = parse_digest_hex(&entry.fact_digest_hex)?;
                let digest_slice: &[u8] = &digest;
                let offset_pg = pg_i64(entry.cold_offset, "cold_offset")?;
                let bytes_pg = pg_i64(entry.cold_bytes, "cold_bytes")?;
                let written_pg = pg_i64(entry.written_at_unix_ms, "written_at_unix_ms")?;
                let occurred_pg = pg_i64(entry.occurred_at_unix_ms, "occurred_at_unix_ms")?;
                let tier = if hot_entries_map.contains_key(&rec_key) {
                    "hot"
                } else {
                    "cold"
                };
                claim_operation(&tx, &entry.operation_id, "multi").await?;
                let inserted = tx
                    .execute(
                        r#"
INSERT INTO dbproxy_fact_archive_index (
    namespace, record_key, operation_id, fact_digest,
    partition_id, partition_generation, storage_tier,
    cold_uri, cold_offset, cold_bytes,
    written_at_unix_ms, occurred_at_unix_ms
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
ON CONFLICT (namespace, record_key) DO NOTHING
"#,
                        &[
                            &entry.namespace,
                            &entry.record_key,
                            &entry.operation_id,
                            &digest_slice,
                            &key.partition_id,
                            &generation,
                            &tier,
                            &manifest.data_file_uri,
                            &offset_pg,
                            &bytes_pg,
                            &written_pg,
                            &occurred_pg,
                        ],
                    )
                    .await?;
                if inserted == 0 {
                    let existing = tx
                        .query_one(
                            "SELECT operation_id, fact_digest, partition_id, partition_generation FROM dbproxy_fact_archive_index WHERE namespace = $1 AND record_key = $2",
                            &[&entry.namespace, &entry.record_key],
                        )
                        .await?;
                    let existing_op: String = existing.get(0);
                    let existing_digest = digest_from_pg(existing.get(1), "fact_digest")?;
                    let existing_pid: String = existing.get(2);
                    let existing_gen: i64 = existing.get(3);
                    if existing_op != entry.operation_id
                        || existing_digest != digest
                        || existing_pid != key.partition_id
                        || existing_gen != generation
                    {
                        return Err(StoreError::FactArchiveIntegrityError {
                            detail: format!(
                                "index conflict during rebuild for {}/{}",
                                entry.namespace, entry.record_key
                            ),
                        }
                        .into());
                    }
                    tx.execute(
                        r#"
UPDATE dbproxy_fact_archive_index
SET cold_uri = $3, cold_offset = $4, cold_bytes = $5
WHERE namespace = $1 AND record_key = $2
"#,
                        &[
                            &entry.namespace,
                            &entry.record_key,
                            &manifest.data_file_uri,
                            &offset_pg,
                            &bytes_pg,
                        ],
                    )
                    .await?;
                } else {
                    report.rebuilt_cold_entries += 1;
                }
            }
            report.verified_cold_partitions += 1;
        }
        tx.commit().await?;
        Ok(report)
    }

    /// 采集不可变事实归档的低基数聚合指标（实际热表字节、热索引字节、已验证冷副本数与冷副本字节）。
    /// Collects low-cardinality aggregate archive metrics using actual PG table/index byte sizes.
    pub async fn fact_archive_stats(&self) -> Result<FactArchiveStats, StorageError> {
        let mut client = self
            .client
            .lock_for("fact_archive_stats", None, 0, None)
            .await
            .expect("unbounded maintenance lock");
        client.ensure_connected().await?;
        let row = client
            .query_one(
                r#"
SELECT
    COUNT(*) FILTER (WHERE state IN ('verified', 'detached'))::BIGINT AS verified_cold_partitions,
    COUNT(*) FILTER (WHERE state = 'detached')::BIGINT AS detached_cold_partitions,
    pg_catalog.pg_table_size('dbproxy_append_fact_hot_entries'::regclass)::BIGINT AS hot_table_bytes,
    (pg_catalog.pg_indexes_size('dbproxy_append_fact_hot_entries'::regclass)
        + pg_catalog.pg_total_relation_size('dbproxy_fact_archive_index'::regclass))::BIGINT AS hot_index_bytes,
    COALESCE(SUM(cold_copy_bytes) FILTER (WHERE state IN ('copied', 'verified', 'detached')), 0)::BIGINT AS cold_copy_bytes
FROM dbproxy_fact_archive_partitions
"#,
                &[],
            )
            .await?;
        Ok(FactArchiveStats {
            verified_cold_partitions: u64_from_pg(row.get(0), "verified_cold_partitions")?,
            detached_cold_partitions: u64_from_pg(row.get(1), "detached_cold_partitions")?,
            hot_table_bytes: u64_from_pg(row.get(2), "hot_table_bytes")?,
            hot_index_bytes: u64_from_pg(row.get(3), "hot_index_bytes")?,
            cold_copy_bytes: u64_from_pg(row.get(4), "cold_copy_bytes")?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migration_019_enforces_schema_fks_and_immutability_guards() {
        let sql = include_str!("../migrations/019_immutable_fact_archive.sql");
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS dbproxy_fact_archive_partitions"));
        assert!(sql.contains("PRIMARY KEY (partition_id, partition_generation)"));
        assert!(
            sql.contains("CHECK (state IN ('open', 'sealed', 'copied', 'verified', 'detached'))")
        );
        assert!(sql.contains("outbox_published_verified"));
        assert!(sql.contains("consumer_ack_verified"));
        assert!(sql.contains("reconciliation_verified"));
        assert!(sql.contains("recovery_drill_verified"));
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS dbproxy_fact_archive_index"));
        assert!(sql.contains("PRIMARY KEY (namespace, record_key)"));
        assert!(sql.contains("REFERENCES dbproxy_operation_claims(operation_id)"));
        assert!(sql.contains("dbproxy_fact_archive_index_operation"));
        assert!(sql.contains("dbproxy_fact_archive_index_partition"));
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS dbproxy_append_fact_hot_entries"));
        assert!(sql.contains("dbproxy.fact_archive_controlled_detach"));
        assert!(sql.contains("dbproxy_append_fact_hot_immutable"));
        assert!(sql.contains("dbproxy_fact_archive_index_immutable"));
        // 仅检查有效 SQL 语句（去除注释行），确认绝不篡改既有不可变表触发器。
        let statements: String = sql
            .lines()
            .filter(|line| !line.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(!statements.contains("DROP TRIGGER"));
        assert!(!statements.contains("dbproxy_append_records"));
        assert!(!statements.contains("dbproxy_multi_transaction_effects"));
    }

    #[test]
    fn local_cold_store_rejects_path_traversal_uris() {
        let temp =
            std::env::temp_dir().join(format!("dbproxy-cold-uri-guard-{}", std::process::id()));
        let store = LocalFileColdStore::new(&temp).unwrap();
        for bad in [
            "../escape.tzfa",
            "cold/../secret",
            "/abs/path",
            "",
            "cold/a\0b",
        ] {
            assert!(store.resolve_uri(bad).is_err(), "{bad:?}");
        }
        assert!(store.resolve_uri("cold/p1__g1.tzfa").is_ok());
        let _ = fs::remove_dir_all(&temp);
    }
}
