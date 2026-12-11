//! 不可变追加事实的冷热分区、永久跨冷热索引、规范化摘要与冷副本清单契约。
//! Immutable append-fact hot/cold partitioning, permanent cross-tier index, canonical digest,
//! and verifiable cold archive manifest contract.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    AppendRecord, RecordKey, StoreError, format_digest_hex, parse_digest_hex,
    validate_persisted_i64, validate_persisted_text,
};

/// 冷副本清单与二进制帧的当前 schema 版本。
/// Current schema version for cold archive manifests and binary fact frames.
pub const FACT_ARCHIVE_MANIFEST_SCHEMA_VERSION: u32 = 1;

/// 规范化事实摘要与清单校验和的固定字节长度（SHA-256）。
/// Fixed SHA-256 byte length for canonical fact digests and manifest checksums.
pub const FACT_ARCHIVE_DIGEST_BYTES: usize = 32;

/// 分区标识最大 ASCII 字节数（仅允许 `[A-Za-z0-9._-]`，防止路径穿越）。
/// Maximum ASCII byte length for `partition_id` (`[A-Za-z0-9._-]` only, preventing path traversal).
pub const MAX_ARCHIVE_PARTITION_ID_BYTES: usize = 128;

/// 冷副本 URI 最大 UTF-8 字节数。
/// Maximum UTF-8 byte length for cold artifact URIs.
pub const MAX_ARCHIVE_URI_BYTES: usize = 1_024;

/// 默认热副本最小保留时长（30 天，按服务端 `written_at_unix_ms` 计算）。
/// Default minimum hot retention duration (30 days, measured on server-side `written_at_unix_ms`).
pub const DEFAULT_MIN_HOT_RETENTION_MS: u64 = 30 * 86_400 * 1_000;

/// 默认摘除前冷读探针抽样条数。
/// Default sample count for the pre-detach cold-read probe.
pub const DEFAULT_COLD_READ_PROBE_SAMPLES: usize = 8;

const FACT_DIGEST_DOMAIN_V1: &[u8] = b"tz.dbproxy.fact_archive_digest.v1\0";
const MANIFEST_DIGEST_DOMAIN_V1: &[u8] = b"tz.dbproxy.fact_archive_manifest.v1\0";
const COLD_FRAME_MAGIC: &[u8; 4] = b"TZFA";
const COLD_FRAME_VERSION_V1: u8 = 1;

/// 不可变追加事实分区的五阶段归档状态。
/// Five-stage archive lifecycle state for an immutable append-fact partition.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FactArchivePartitionState {
    Open,
    Sealed,
    Copied,
    Verified,
    Detached,
}

impl FactArchivePartitionState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Sealed => "sealed",
            Self::Copied => "copied",
            Self::Verified => "verified",
            Self::Detached => "detached",
        }
    }

    pub fn parse_str(value: &str) -> Result<Self, StoreError> {
        match value {
            "open" => Ok(Self::Open),
            "sealed" => Ok(Self::Sealed),
            "copied" => Ok(Self::Copied),
            "verified" => Ok(Self::Verified),
            "detached" => Ok(Self::Detached),
            _ => Err(StoreError::InvalidField(
                "invalid fact archive partition state",
            )),
        }
    }

    /// 校验正向单调状态推进（严禁跳级或非法回退）。
    /// Validates monotonic forward state transitions (no stage skipping or invalid regressions).
    pub const fn can_advance_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Open, Self::Sealed)
                | (Self::Sealed, Self::Copied)
                | (Self::Copied, Self::Verified)
                | (Self::Verified, Self::Detached)
        )
    }
}

/// 跨冷热永久索引记录的当前权威读取位置。
/// Current authoritative read tier recorded in `dbproxy_fact_archive_index`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FactStorageTier {
    Hot,
    Cold,
}

impl FactStorageTier {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hot => "hot",
            Self::Cold => "cold",
        }
    }

    pub fn parse_str(value: &str) -> Result<Self, StoreError> {
        match value {
            "hot" => Ok(Self::Hot),
            "cold" => Ok(Self::Cold),
            _ => Err(StoreError::InvalidField("invalid fact storage tier")),
        }
    }
}

/// 校验归档分区标识：仅允许非空 ASCII `[A-Za-z0-9._-]`（拒绝路径分隔符、空白和 NUL），
/// 同时拒绝 `.` 与 `..` 防止文件系统路径穿越。
/// Validates an archive partition identifier (ASCII `[A-Za-z0-9._-]`, rejecting `.`/`..`).
pub fn validate_archive_partition_id(partition_id: &str) -> Result<(), StoreError> {
    if partition_id.is_empty()
        || partition_id.len() > MAX_ARCHIVE_PARTITION_ID_BYTES
        || partition_id == "."
        || partition_id == ".."
        || partition_id.contains("..")
    {
        return Err(StoreError::InvalidField(
            "archive partition_id is empty, too long, or contains path traversal",
        ));
    }
    if !partition_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(StoreError::InvalidField(
            "archive partition_id must contain only ASCII [A-Za-z0-9._-]",
        ));
    }
    Ok(())
}

/// 校验冷副本或可重新挂接备份 URI（非空、无 NUL、有界长度）。
/// Validates a cold artifact or reattachable backup URI.
pub fn validate_archive_uri(uri: &str, field: &'static str) -> Result<(), StoreError> {
    validate_persisted_text(uri, StoreError::InvalidField(field), field)?;
    if uri.len() > MAX_ARCHIVE_URI_BYTES {
        return Err(StoreError::InvalidField(field));
    }
    Ok(())
}

/// 分区身份 `(partition_id, partition_generation)`，作为归档五阶段推进的幂等主键。
/// Partition identity `(partition_id, partition_generation)` used as the idempotency key.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct ArchivePartitionKey {
    pub partition_id: String,
    pub partition_generation: u64,
}

impl ArchivePartitionKey {
    pub fn new(
        partition_id: impl Into<String>,
        partition_generation: u64,
    ) -> Result<Self, StoreError> {
        let key = Self {
            partition_id: partition_id.into(),
            partition_generation,
        };
        key.validate_persisted()?;
        Ok(key)
    }

    pub fn validate_persisted(&self) -> Result<(), StoreError> {
        validate_archive_partition_id(&self.partition_id)?;
        crate::validate_positive_persisted_u64(
            self.partition_generation,
            "partition_generation must be in 1..=i64::MAX",
        )?;
        Ok(())
    }
}

/// 计算单条不可变追加事实的规范化 SHA-256 摘要（覆盖自然键、操作号、schema、业务时间、服务端写入时间与载荷）。
/// Computes the canonical SHA-256 digest of one immutable append fact.
pub fn compute_fact_archive_digest(
    record: &RecordKey,
    operation_id: &str,
    schema: &str,
    schema_version: u32,
    occurred_at_unix_ms: u64,
    written_at_unix_ms: u64,
    payload: &[u8],
) -> Result<[u8; FACT_ARCHIVE_DIGEST_BYTES], StoreError> {
    record.validate()?;
    validate_persisted_text(
        operation_id,
        StoreError::EmptyOperationId,
        "operation_id contains NUL",
    )?;
    validate_persisted_text(
        schema,
        StoreError::InvalidKey("append schema is empty"),
        "append schema contains NUL",
    )?;
    validate_persisted_i64(occurred_at_unix_ms, "occurred_at_unix_ms exceeds i64::MAX")?;
    validate_persisted_i64(written_at_unix_ms, "written_at_unix_ms exceeds i64::MAX")?;
    let mut hasher = Sha256::new();
    hasher.update(FACT_DIGEST_DOMAIN_V1);
    update_len_prefixed(&mut hasher, record.namespace.as_bytes())?;
    update_len_prefixed(&mut hasher, record.key.as_bytes())?;
    update_len_prefixed(&mut hasher, operation_id.as_bytes())?;
    update_len_prefixed(&mut hasher, schema.as_bytes())?;
    hasher.update(schema_version.to_be_bytes());
    hasher.update(occurred_at_unix_ms.to_be_bytes());
    hasher.update(written_at_unix_ms.to_be_bytes());
    update_len_prefixed(&mut hasher, payload)?;
    Ok(hasher.finalize().into())
}

/// 携带服务端写入时间与规范化 SHA-256 摘要的不可变追加事实记录。
/// Immutable append-fact record carrying server-side `written_at_unix_ms` and canonical SHA-256 digest.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FactArchiveRecord {
    pub record: RecordKey,
    pub operation_id: String,
    pub schema: String,
    pub schema_version: u32,
    pub payload: Vec<u8>,
    /// 业务发生时间，仅作查询与业务对账字段，不决定分区路由或保留期。
    /// Business occurrence timestamp; query-only, never controls partition routing or retention.
    pub occurred_at_unix_ms: u64,
    /// 服务端写入时间，决定分区路由与热副本保留期限。
    /// Server-side write timestamp controlling partition routing and hot retention.
    pub written_at_unix_ms: u64,
    pub fact_digest: [u8; FACT_ARCHIVE_DIGEST_BYTES],
}

impl FactArchiveRecord {
    /// 从业务 `AppendRecord`、操作号与服务端写入时间构造并计算规范化摘要。
    /// Constructs a canonical archived fact record and computes its SHA-256 `fact_digest`.
    pub fn from_append(
        append: AppendRecord,
        operation_id: impl Into<String>,
        written_at_unix_ms: u64,
    ) -> Result<Self, StoreError> {
        let operation_id = operation_id.into();
        let fact_digest = compute_fact_archive_digest(
            &append.record,
            &operation_id,
            &append.schema,
            append.schema_version,
            append.occurred_at_unix_ms,
            written_at_unix_ms,
            &append.payload,
        )?;
        Ok(Self {
            record: append.record,
            operation_id,
            schema: append.schema,
            schema_version: append.schema_version,
            payload: append.payload,
            occurred_at_unix_ms: append.occurred_at_unix_ms,
            written_at_unix_ms,
            fact_digest,
        })
    }

    /// 独立重算并核验本条记录的规范化摘要，任何篡改立即报错。
    /// Independently recomputes and verifies this record's canonical `fact_digest`.
    pub fn verify_digest(&self) -> Result<(), StoreError> {
        let expected = compute_fact_archive_digest(
            &self.record,
            &self.operation_id,
            &self.schema,
            self.schema_version,
            self.occurred_at_unix_ms,
            self.written_at_unix_ms,
            &self.payload,
        )?;
        if expected != self.fact_digest {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: format!(
                    "fact_digest mismatch for {}/{}",
                    self.record.namespace, self.record.key
                ),
            });
        }
        Ok(())
    }
}

/// 分区归档目录中的分区元数据快照。
/// Partition metadata snapshot from `dbproxy_fact_archive_partitions`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FactArchivePartitionMetadata {
    pub partition_id: String,
    pub partition_generation: u64,
    pub state: FactArchivePartitionState,
    pub schema_version: u32,
    pub min_written_at_unix_ms: Option<u64>,
    pub max_written_at_unix_ms: Option<u64>,
    pub row_count: u64,
    pub payload_bytes: u64,
    pub manifest_sha256: Option<[u8; FACT_ARCHIVE_DIGEST_BYTES]>,
    pub cold_manifest_uri: Option<String>,
    pub reattachable_backup_uri: Option<String>,
    pub outbox_published_verified: bool,
    pub consumer_ack_verified: bool,
    pub reconciliation_verified: bool,
    pub recovery_drill_verified: bool,
    pub hot_table_bytes: u64,
    pub hot_index_bytes: u64,
    pub cold_copy_bytes: u64,
    pub sealed_at_unix_ms: Option<u64>,
}

/// 跨冷热永久唯一索引条目（`dbproxy_fact_archive_index`）。
/// Permanent cross-tier unique index entry (`dbproxy_fact_archive_index`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FactArchiveIndexEntry {
    pub record: RecordKey,
    pub operation_id: String,
    pub fact_digest: [u8; FACT_ARCHIVE_DIGEST_BYTES],
    pub partition_id: String,
    pub partition_generation: u64,
    pub storage_tier: FactStorageTier,
    pub cold_uri: Option<String>,
    pub cold_offset: Option<u64>,
    pub cold_bytes: Option<u64>,
    pub written_at_unix_ms: u64,
    pub occurred_at_unix_ms: u64,
}

/// 冷副本清单中的单条事实定位与摘要项。
/// One fact locator and digest entry inside [`FactArchiveManifest`].
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FactArchiveManifestEntry {
    pub namespace: String,
    pub record_key: String,
    pub operation_id: String,
    pub schema_name: String,
    pub schema_version: u32,
    pub occurred_at_unix_ms: u64,
    pub written_at_unix_ms: u64,
    pub fact_digest_hex: String,
    pub cold_offset: u64,
    pub cold_bytes: u64,
}

/// 冷副本自校验清单：记录 schema 版本、分区身份、范围、条数、字节数、逐条偏移与整体 `manifest_sha256`。
/// Self-verifying cold copy manifest recording schema version, partition identity, bounds,
/// counts, byte sizes, per-entry offsets, and overall `manifest_sha256`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FactArchiveManifest {
    pub schema_version: u32,
    pub partition_id: String,
    pub partition_generation: u64,
    pub min_written_at_unix_ms: Option<u64>,
    pub max_written_at_unix_ms: Option<u64>,
    pub row_count: u64,
    pub payload_bytes: u64,
    pub data_file_uri: String,
    pub data_file_bytes: u64,
    pub data_file_sha256_hex: String,
    pub entries: Vec<FactArchiveManifestEntry>,
    pub manifest_sha256_hex: String,
}

impl FactArchiveManifest {
    /// 计算清单规范化 SHA-256（不依赖 JSON 空白或键顺序）。
    /// Computes canonical manifest SHA-256 independent of JSON formatting.
    pub fn compute_manifest_sha256(&self) -> Result<[u8; FACT_ARCHIVE_DIGEST_BYTES], StoreError> {
        validate_archive_partition_id(&self.partition_id)?;
        crate::validate_positive_persisted_u64(
            self.partition_generation,
            "partition_generation must be in 1..=i64::MAX",
        )?;
        validate_archive_uri(&self.data_file_uri, "manifest.data_file_uri")?;
        let data_sha = parse_digest_hex(&self.data_file_sha256_hex)?;
        let mut hasher = Sha256::new();
        hasher.update(MANIFEST_DIGEST_DOMAIN_V1);
        hasher.update(self.schema_version.to_be_bytes());
        update_len_prefixed(&mut hasher, self.partition_id.as_bytes())?;
        hasher.update(self.partition_generation.to_be_bytes());
        update_opt_u64(&mut hasher, self.min_written_at_unix_ms);
        update_opt_u64(&mut hasher, self.max_written_at_unix_ms);
        hasher.update(self.row_count.to_be_bytes());
        hasher.update(self.payload_bytes.to_be_bytes());
        update_len_prefixed(&mut hasher, self.data_file_uri.as_bytes())?;
        hasher.update(self.data_file_bytes.to_be_bytes());
        hasher.update(data_sha);
        let entry_count = u32::try_from(self.entries.len())
            .map_err(|_| StoreError::InvalidField("manifest entries count exceeds u32::MAX"))?;
        hasher.update(entry_count.to_be_bytes());
        for entry in &self.entries {
            let digest = parse_digest_hex(&entry.fact_digest_hex)?;
            update_len_prefixed(&mut hasher, entry.namespace.as_bytes())?;
            update_len_prefixed(&mut hasher, entry.record_key.as_bytes())?;
            update_len_prefixed(&mut hasher, entry.operation_id.as_bytes())?;
            update_len_prefixed(&mut hasher, entry.schema_name.as_bytes())?;
            hasher.update(entry.schema_version.to_be_bytes());
            hasher.update(entry.occurred_at_unix_ms.to_be_bytes());
            hasher.update(entry.written_at_unix_ms.to_be_bytes());
            hasher.update(digest);
            hasher.update(entry.cold_offset.to_be_bytes());
            hasher.update(entry.cold_bytes.to_be_bytes());
        }
        Ok(hasher.finalize().into())
    }

    /// 校验清单结构自洽、`entries` 严格按 `(namespace, record_key)` 升序无重复，且 `manifest_sha256_hex` 精确匹配。
    /// Verifies manifest structural consistency, strict entry ordering, and `manifest_sha256_hex`.
    pub fn verify_self(&self) -> Result<[u8; FACT_ARCHIVE_DIGEST_BYTES], StoreError> {
        if self.schema_version != FACT_ARCHIVE_MANIFEST_SCHEMA_VERSION {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: format!(
                    "unsupported fact archive manifest schema_version {}",
                    self.schema_version
                ),
            });
        }
        if self.entries.len() as u64 != self.row_count {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: format!(
                    "manifest row_count {} does not match entries len {}",
                    self.row_count,
                    self.entries.len()
                ),
            });
        }
        let mut computed_min: Option<u64> = None;
        let mut computed_max: Option<u64> = None;
        for entry in &self.entries {
            computed_min = Some(computed_min.map_or(entry.written_at_unix_ms, |m| {
                m.min(entry.written_at_unix_ms)
            }));
            computed_max = Some(computed_max.map_or(entry.written_at_unix_ms, |m| {
                m.max(entry.written_at_unix_ms)
            }));
        }
        if self.min_written_at_unix_ms != computed_min
            || self.max_written_at_unix_ms != computed_max
            || (self.row_count == 0 && self.payload_bytes != 0)
        {
            return Err(StoreError::FactArchiveIntegrityError {
                detail:
                    "manifest written_at bounds or empty payload_bytes inconsistent with entries"
                        .to_string(),
            });
        }
        for pair in self.entries.windows(2) {
            if (&pair[0].namespace, &pair[0].record_key)
                >= (&pair[1].namespace, &pair[1].record_key)
            {
                return Err(StoreError::FactArchiveIntegrityError {
                    detail: "manifest entries are not strictly ordered and unique".to_string(),
                });
            }
        }
        let expected = self.compute_manifest_sha256()?;
        let declared = parse_digest_hex(&self.manifest_sha256_hex).map_err(|_| {
            StoreError::FactArchiveIntegrityError {
                detail: "manifest_sha256_hex is malformed".to_string(),
            }
        })?;
        if expected != declared {
            return Err(StoreError::FactArchiveIntegrityError {
                detail: "manifest_sha256 checksum mismatch".to_string(),
            });
        }
        Ok(expected)
    }
}

/// 编码冷副本单条二进制事实帧，支持按 `(cold_offset, cold_bytes)` 独立随机冷读并自校验摘要。
/// Encodes one binary fact frame for cold storage supporting O(1) slice read and digest validation.
pub fn encode_cold_fact_frame(record: &FactArchiveRecord) -> Result<Vec<u8>, StoreError> {
    record.verify_digest()?;
    let mut out = Vec::with_capacity(128 + record.payload.len());
    out.extend_from_slice(COLD_FRAME_MAGIC);
    out.push(COLD_FRAME_VERSION_V1);
    write_bytes_field(&mut out, record.record.namespace.as_bytes())?;
    write_bytes_field(&mut out, record.record.key.as_bytes())?;
    write_bytes_field(&mut out, record.operation_id.as_bytes())?;
    write_bytes_field(&mut out, record.schema.as_bytes())?;
    out.extend_from_slice(&record.schema_version.to_be_bytes());
    out.extend_from_slice(&record.occurred_at_unix_ms.to_be_bytes());
    out.extend_from_slice(&record.written_at_unix_ms.to_be_bytes());
    write_bytes_field(&mut out, &record.payload)?;
    out.extend_from_slice(&record.fact_digest);
    Ok(out)
}

/// 解码并逐字节校验单条冷副本二进制事实帧；若字节截断或摘要不匹配则明确拒绝。
/// Decodes and digest-verifies one binary cold fact frame; rejects truncation or tampering.
pub fn decode_cold_fact_frame(bytes: &[u8]) -> Result<FactArchiveRecord, StoreError> {
    let mut cursor = bytes;
    if cursor.len() < 5 || &cursor[..4] != COLD_FRAME_MAGIC {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "invalid cold fact frame magic".to_string(),
        });
    }
    let version = cursor[4];
    cursor = &cursor[5..];
    if version != COLD_FRAME_VERSION_V1 {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: format!("unsupported cold fact frame version {version}"),
        });
    }
    let namespace = read_utf8_field(&mut cursor)?;
    let key = read_utf8_field(&mut cursor)?;
    let operation_id = read_utf8_field(&mut cursor)?;
    let schema = read_utf8_field(&mut cursor)?;
    let schema_version = read_u32(&mut cursor)?;
    let occurred_at_unix_ms = read_u64(&mut cursor)?;
    let written_at_unix_ms = read_u64(&mut cursor)?;
    let payload = read_bytes_field(&mut cursor)?.to_vec();
    if cursor.len() != FACT_ARCHIVE_DIGEST_BYTES {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "cold fact frame digest length or trailing bytes invalid".to_string(),
        });
    }
    let mut fact_digest = [0_u8; FACT_ARCHIVE_DIGEST_BYTES];
    fact_digest.copy_from_slice(cursor);
    let record = FactArchiveRecord {
        record: RecordKey::new(namespace, key)?,
        operation_id,
        schema,
        schema_version,
        payload,
        occurred_at_unix_ms,
        written_at_unix_ms,
        fact_digest,
    };
    record.verify_digest()?;
    Ok(record)
}

/// 独立冷校验输入参数：outbox 投递、业务消费回执与对账进度分别核验。
/// Input for `verify_cold_partition`, tracking outbox, consumer-ack, and reconciliation checks separately.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FactArchiveVerificationInput {
    pub outbox_published_verified: bool,
    pub consumer_ack_verified: bool,
    pub reconciliation_verified: bool,
    pub sample_size: usize,
}

impl Default for FactArchiveVerificationInput {
    fn default() -> Self {
        Self {
            outbox_published_verified: false,
            consumer_ack_verified: false,
            reconciliation_verified: false,
            sample_size: DEFAULT_COLD_READ_PROBE_SAMPLES,
        }
    }
}

/// 物理摘除（`verified → detached`）硬门禁策略；默认关闭物理摘除且要求业务消费回执。
/// Hard-gate policy for `detach_verified_partition`; physical detach is disabled by default.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FactArchiveDetachPolicy {
    pub allow_physical_detach: bool,
    pub require_consumer_ack: bool,
    pub min_hot_retention_ms: u64,
    pub now_unix_ms: u64,
    pub cold_read_probe_samples: usize,
}

impl Default for FactArchiveDetachPolicy {
    fn default() -> Self {
        Self {
            allow_physical_detach: false,
            require_consumer_ack: true,
            min_hot_retention_ms: DEFAULT_MIN_HOT_RETENTION_MS,
            now_unix_ms: 0,
            cold_read_probe_samples: DEFAULT_COLD_READ_PROBE_SAMPLES,
        }
    }
}

/// 热写入结果（首次写入或相同摘要幂等重放）。
/// Outcome of appending one fact into a hot archive partition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AppendFactOutcome {
    Applied,
    Duplicate,
}

/// 封存旧分区并打开新分区的结果。
/// Outcome of sealing an active partition and opening its successor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SealPartitionOutcome {
    pub sealed: FactArchivePartitionMetadata,
    pub next_open: FactArchivePartitionMetadata,
    pub already_sealed: bool,
}

/// 独立冷校验结果，明示抽样条数与三项独立核验结论。
/// Outcome of independent cold copy verification and sampled reconciliation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifyColdPartitionOutcome {
    pub partition: FactArchivePartitionMetadata,
    pub verified_rows: u64,
    pub sampled_rows: usize,
}

/// 物理摘除结果。
/// Outcome of detaching a verified hot partition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DetachPartitionOutcome {
    pub partition: FactArchivePartitionMetadata,
    pub removed_hot_rows: u64,
    pub already_detached: bool,
}

/// 从可重新挂接副本还原热分区的结果。
/// Outcome of reattaching a detached partition back into hot storage.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReattachPartitionOutcome {
    pub partition: FactArchivePartitionMetadata,
    pub restored_hot_rows: u64,
    pub already_reattached: bool,
}

/// 从冷副本清单与热表重建跨冷热永久唯一索引的结果统计。
/// Report produced by rebuilding the permanent cross-tier unique index from cold manifests and hot rows.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FactArchiveIndexRebuildReport {
    pub verified_cold_partitions: u64,
    pub rebuilt_cold_entries: u64,
    pub rebuilt_hot_entries: u64,
}

/// 旧表 `dbproxy_append_records` 一致快照回填与增量追平结果统计。
/// Report for legacy `dbproxy_append_records` snapshot backfill or delta catch-up.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LegacyBackfillReport {
    pub scanned_rows: u64,
    pub inserted_rows: u64,
    pub already_indexed_rows: u64,
}

/// 不可变事实归档低基数聚合可观测指标（不含任何分区 ID 或业务键标签）。
/// Low-cardinality aggregate observability metrics for immutable fact archiving.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FactArchiveStats {
    pub verified_cold_partitions: u64,
    pub detached_cold_partitions: u64,
    pub hot_table_bytes: u64,
    pub hot_index_bytes: u64,
    pub cold_copy_bytes: u64,
}

/// 计算字节切片的 SHA-256 小写十六进制字符串。
/// Computes the lowercase hex SHA-256 digest of a byte slice.
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest: [u8; FACT_ARCHIVE_DIGEST_BYTES] = Sha256::digest(bytes).into();
    format_digest_hex(&digest)
}

fn update_len_prefixed(hasher: &mut Sha256, bytes: &[u8]) -> Result<(), StoreError> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| StoreError::InvalidField("fact archive digest input exceeds u32::MAX"))?;
    hasher.update(len.to_be_bytes());
    hasher.update(bytes);
    Ok(())
}

fn update_opt_u64(hasher: &mut Sha256, value: Option<u64>) {
    match value {
        Some(v) => {
            hasher.update([1_u8]);
            hasher.update(v.to_be_bytes());
        }
        None => hasher.update([0_u8]),
    }
}

fn write_bytes_field(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), StoreError> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| StoreError::InvalidField("cold fact frame field exceeds u32::MAX"))?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

fn read_u32(cursor: &mut &[u8]) -> Result<u32, StoreError> {
    if cursor.len() < 4 {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "truncated cold fact frame u32".to_string(),
        });
    }
    let (head, rest) = cursor.split_at(4);
    *cursor = rest;
    Ok(u32::from_be_bytes([head[0], head[1], head[2], head[3]]))
}

fn read_u64(cursor: &mut &[u8]) -> Result<u64, StoreError> {
    if cursor.len() < 8 {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "truncated cold fact frame u64".to_string(),
        });
    }
    let (head, rest) = cursor.split_at(8);
    *cursor = rest;
    Ok(u64::from_be_bytes([
        head[0], head[1], head[2], head[3], head[4], head[5], head[6], head[7],
    ]))
}

fn read_bytes_field<'a>(cursor: &mut &'a [u8]) -> Result<&'a [u8], StoreError> {
    let len = read_u32(cursor)? as usize;
    if cursor.len() < len {
        return Err(StoreError::FactArchiveIntegrityError {
            detail: "truncated cold fact frame bytes".to_string(),
        });
    }
    let (head, rest) = cursor.split_at(len);
    *cursor = rest;
    Ok(head)
}

fn read_utf8_field(cursor: &mut &[u8]) -> Result<String, StoreError> {
    let bytes = read_bytes_field(cursor)?;
    std::str::from_utf8(bytes)
        .map(ToString::to_string)
        .map_err(|_| StoreError::FactArchiveIntegrityError {
            detail: "invalid UTF-8 in cold fact frame".to_string(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_fact() -> FactArchiveRecord {
        FactArchiveRecord::from_append(
            AppendRecord {
                record: RecordKey::new("audit", "evt-001").unwrap(),
                schema: "audit.v1".to_string(),
                schema_version: 2,
                payload: b"gold=100\0meta".to_vec(),
                occurred_at_unix_ms: 1_700_000_000_000,
            },
            "op-fact-001",
            1_700_000_001_500,
        )
        .unwrap()
    }

    #[test]
    fn partition_id_rejects_traversal_and_state_machine_enforces_order() {
        assert!(validate_archive_partition_id("hot-2026_12.p1").is_ok());
        for bad in ["", ".", "..", "../escape", "a/b", "a\\b", "a:b", "bad\0id"] {
            assert!(validate_archive_partition_id(bad).is_err(), "{bad:?}");
        }
        assert!(FactArchivePartitionState::Open.can_advance_to(FactArchivePartitionState::Sealed));
        assert!(
            FactArchivePartitionState::Sealed.can_advance_to(FactArchivePartitionState::Copied)
        );
        assert!(
            FactArchivePartitionState::Copied.can_advance_to(FactArchivePartitionState::Verified)
        );
        assert!(
            FactArchivePartitionState::Verified.can_advance_to(FactArchivePartitionState::Detached)
        );
        assert!(
            !FactArchivePartitionState::Open.can_advance_to(FactArchivePartitionState::Verified)
        );
        assert!(
            !FactArchivePartitionState::Sealed.can_advance_to(FactArchivePartitionState::Detached)
        );
        assert!(
            !FactArchivePartitionState::Detached.can_advance_to(FactArchivePartitionState::Open)
        );
    }

    #[test]
    fn cold_fact_frame_round_trips_and_detects_tampering() {
        let fact = sample_fact();
        let mut frame = encode_cold_fact_frame(&fact).unwrap();
        assert_eq!(decode_cold_fact_frame(&frame).unwrap(), fact);

        // 篡改载荷任一字节立即触发摘要校验失败。
        let payload_byte = frame.len() - FACT_ARCHIVE_DIGEST_BYTES - 1;
        frame[payload_byte] ^= 0x01;
        assert!(matches!(
            decode_cold_fact_frame(&frame),
            Err(StoreError::FactArchiveIntegrityError { .. })
        ));
    }

    #[test]
    fn manifest_checksum_validates_ordering_counts_and_tampering() {
        let fact = sample_fact();
        let frame = encode_cold_fact_frame(&fact).unwrap();
        let mut manifest = FactArchiveManifest {
            schema_version: FACT_ARCHIVE_MANIFEST_SCHEMA_VERSION,
            partition_id: "part-001".to_string(),
            partition_generation: 1,
            min_written_at_unix_ms: Some(fact.written_at_unix_ms),
            max_written_at_unix_ms: Some(fact.written_at_unix_ms),
            row_count: 1,
            payload_bytes: fact.payload.len() as u64,
            data_file_uri: "cold/part-001__g1.tzfa".to_string(),
            data_file_bytes: frame.len() as u64,
            data_file_sha256_hex: sha256_hex(&frame),
            entries: vec![FactArchiveManifestEntry {
                namespace: fact.record.namespace.clone(),
                record_key: fact.record.key.clone(),
                operation_id: fact.operation_id.clone(),
                schema_name: fact.schema.clone(),
                schema_version: fact.schema_version,
                occurred_at_unix_ms: fact.occurred_at_unix_ms,
                written_at_unix_ms: fact.written_at_unix_ms,
                fact_digest_hex: format_digest_hex(&fact.fact_digest),
                cold_offset: 0,
                cold_bytes: frame.len() as u64,
            }],
            manifest_sha256_hex: String::new(),
        };
        let digest = manifest.compute_manifest_sha256().unwrap();
        manifest.manifest_sha256_hex = format_digest_hex(&digest);
        assert_eq!(manifest.verify_self().unwrap(), digest);

        manifest.payload_bytes += 1;
        assert!(matches!(
            manifest.verify_self(),
            Err(StoreError::FactArchiveIntegrityError { .. })
        ));

        // 即使重算 manifest_sha256，篡改 written_at 范围使其与条目不一致仍必须被拒绝。
        manifest.payload_bytes -= 1;
        manifest.max_written_at_unix_ms = Some(1);
        let forged = manifest.compute_manifest_sha256().unwrap();
        manifest.manifest_sha256_hex = format_digest_hex(&forged);
        assert!(matches!(
            manifest.verify_self(),
            Err(StoreError::FactArchiveIntegrityError { .. })
        ));
    }
}
