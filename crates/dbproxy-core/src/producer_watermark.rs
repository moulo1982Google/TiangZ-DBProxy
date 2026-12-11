//! 生产者幂等回执水位线契约、保留命名空间与规范化请求摘要。
//! Producer idempotency watermark contract, reserved operation namespace, and canonical request digest.
//!
//! 租户由已认证连接绑定，不进入业务载荷；`(tenant_id, producer_id, epoch, seq)` 唯一确定一次逻辑写入。
//! Tenant identity is bound by the authenticated connection rather than request payloads;
//! `(tenant_id, producer_id, epoch, seq)` uniquely identifies one logical write.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    RecordKey, Revision, StoreError, TransactionRecordReceipt, TransactionalRecordWrite,
    validate_persisted_i64, validate_persisted_text,
};

/// 握手与协议元数据使用的水位线能力标识。
/// Capability identifier negotiated in handshake metadata for producer watermark streams.
pub const PRODUCER_WATERMARK_CAPABILITY: &str = "producer_watermark_v1";

/// 生产者流操作号的保留命名空间前缀；非水位线入口必须拒绝该前缀。
/// Reserved operation ID prefix for producer watermark streams; legacy entrypoints must reject it.
pub const PRODUCER_OPERATION_ID_PREFIX: &str = "tz:ps:v1:";

/// 单个 `producer_id` 最大 UTF-8 字节数。
/// Maximum UTF-8 byte length of one `producer_id`.
pub const MAX_PRODUCER_ID_BYTES: usize = 128;

/// 缺号占位撤销原因的最大 UTF-8 字节数。
/// Maximum UTF-8 byte length of a skip reason.
pub const MAX_PRODUCER_SKIP_REASON_BYTES: usize = 256;

/// 生产者流权威代次旋转原因的最大 UTF-8 字节数。
/// Maximum UTF-8 byte length of a producer stream era rotation reason.
pub const MAX_PRODUCER_ERA_ROTATION_REASON_BYTES: usize = 256;

/// 单一生产者默认的未确认窗口宽度上限。
/// Default maximum unacknowledged sequence window width per producer stream.
pub const DEFAULT_MAX_UNACKED_WINDOW: u64 = 1_024;

/// 单一生产者可配置的最大未确认窗口宽度上限。
/// Upper bound for a configured unacknowledged sequence window width.
pub const MAX_CONFIGURED_UNACKED_WINDOW: u64 = 65_536;

/// 多记录事务在水位线流中的规范操作种类名称。
/// Canonical operation kind name for watermarked multi-record transactions.
pub const PRODUCER_MULTI_TRANSACTION_OP_KIND: &str = "apply_multi_transaction";

/// 显式缺号占位撤销的规范操作种类名称。
/// Canonical operation kind name for explicit sequence skip tombstones.
pub const PRODUCER_SKIP_OP_KIND: &str = "skip";

/// SHA-256 规范化请求摘要的固定字节长度。
/// Fixed byte length of a SHA-256 canonical request digest.
pub const PRODUCER_DIGEST_BYTES: usize = 32;

const PRODUCER_DIGEST_DOMAIN_V1: &[u8] = b"tz.dbproxy.producer_digest.v1\0";
const PRODUCER_SKIP_DIGEST_DOMAIN_V1: &[u8] = b"tz.dbproxy.producer_skip.v1\0";
const OUTCOME_CODEC_VERSION_V1: u8 = 1;
const OUTCOME_TAG_APPLIED: u8 = 1;
const OUTCOME_TAG_SKIPPED: u8 = 2;

/// 判断操作号是否落入生产者水位线的保留命名空间。
/// Returns true if an operation ID falls into the reserved producer watermark namespace.
pub fn is_reserved_producer_operation_id(operation_id: &str) -> bool {
    operation_id.starts_with(PRODUCER_OPERATION_ID_PREFIX)
}

/// 在旧非水位线入口拒绝使用保留命名空间前缀的操作号，防止未升级客户端绕过水位线重执行。
/// Rejects reserved producer namespace operation IDs on legacy non-watermark entrypoints so
/// un-upgraded callers cannot bypass watermark enforcement and re-execute retired writes.
pub fn reject_reserved_producer_operation_id(operation_id: &str) -> Result<(), StoreError> {
    if is_reserved_producer_operation_id(operation_id) {
        return Err(StoreError::ReservedOperationIdNamespace {
            operation_id: operation_id.to_string(),
        });
    }
    Ok(())
}

/// 校验 `producer_id`：仅允许非空 ASCII `[A-Za-z0-9._-]`（不含 `:`、空白、NUL），确保操作号映射严格双射。
/// Validates `producer_id`: non-empty ASCII `[A-Za-z0-9._-]` (no `:`, whitespace, or NUL) so the
/// operation ID mapping is strictly bijective.
pub fn validate_producer_id(producer_id: &str) -> Result<(), StoreError> {
    if producer_id.is_empty() || producer_id.len() > MAX_PRODUCER_ID_BYTES {
        return Err(StoreError::InvalidField(
            "producer_id is empty or exceeds 128 bytes",
        ));
    }
    if !producer_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(StoreError::InvalidField(
            "producer_id must contain only ASCII [A-Za-z0-9._-]",
        ));
    }
    Ok(())
}

/// 校验正数且可持久化为 PostgreSQL `BIGINT` 的序号或代次（`1..=i64::MAX`）。
/// Validates a positive sequence or epoch representable as PostgreSQL `BIGINT` (`1..=i64::MAX`).
pub fn validate_positive_persisted_u64(value: u64, field: &'static str) -> Result<i64, StoreError> {
    if value == 0 {
        return Err(StoreError::InvalidField(field));
    }
    validate_persisted_i64(value, field)
}

/// 校验未确认窗口宽度配置在 `1..=MAX_CONFIGURED_UNACKED_WINDOW` 范围内。
/// Validates that `max_unacked_window` is within `1..=MAX_CONFIGURED_UNACKED_WINDOW`.
pub fn validate_max_unacked_window(window: u64) -> Result<u64, StoreError> {
    if !(1..=MAX_CONFIGURED_UNACKED_WINDOW).contains(&window) {
        return Err(StoreError::InvalidField(
            "max_unacked_window must be between 1 and 65536",
        ));
    }
    Ok(window)
}

/// 校验 `SkipProducerStreamSeq` 的撤销说明文本（非空、无 NUL、有界）。
/// Validates the skip reason text (non-empty, NUL-free, bounded length).
pub fn validate_producer_skip_reason(reason: &str) -> Result<(), StoreError> {
    validate_persisted_text(
        reason,
        StoreError::InvalidField("skip reason is empty"),
        "skip reason contains NUL",
    )?;
    if reason.len() > MAX_PRODUCER_SKIP_REASON_BYTES {
        return Err(StoreError::InvalidField(
            "skip reason exceeds 256 UTF-8 bytes",
        ));
    }
    Ok(())
}

/// 将 `(producer_id, epoch, seq)` 无歧义映射到保留命名空间操作号 `tz:ps:v1:<producer_id>:<epoch>:<seq>`。
/// Unambiguously maps `(producer_id, epoch, seq)` to the reserved operation ID
/// `tz:ps:v1:<producer_id>:<epoch>:<seq>`.
pub fn format_producer_operation_id(
    producer_id: &str,
    epoch: u64,
    seq: u64,
) -> Result<String, StoreError> {
    validate_producer_id(producer_id)?;
    validate_positive_persisted_u64(epoch, "producer epoch must be in 1..=i64::MAX")?;
    validate_positive_persisted_u64(seq, "producer seq must be in 1..=i64::MAX")?;
    Ok(format!(
        "{PRODUCER_OPERATION_ID_PREFIX}{producer_id}:{epoch}:{seq}"
    ))
}

/// 解析并校验保留命名空间操作号 `tz:ps:v1:<producer_id>:<epoch>:<seq>`（拒绝前导零等非规范形式）。
/// Parses and validates a canonical reserved operation ID `tz:ps:v1:<producer_id>:<epoch>:<seq>`
/// (rejecting non-canonical forms such as leading zeroes).
pub fn parse_producer_operation_id(operation_id: &str) -> Result<(String, u64, u64), StoreError> {
    let Some(rest) = operation_id.strip_prefix(PRODUCER_OPERATION_ID_PREFIX) else {
        return Err(StoreError::InvalidField(
            "operation_id does not start with reserved producer prefix",
        ));
    };
    let mut parts = rest.split(':');
    let (Some(producer_id), Some(epoch_str), Some(seq_str), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(StoreError::InvalidField(
            "malformed reserved producer operation_id",
        ));
    };
    validate_producer_id(producer_id)?;
    if epoch_str.starts_with('0') || seq_str.starts_with('0') {
        return Err(StoreError::InvalidField(
            "producer operation_id contains non-canonical leading zero",
        ));
    }
    let epoch = epoch_str
        .parse::<u64>()
        .map_err(|_| StoreError::InvalidField("invalid producer epoch in operation_id"))?;
    let seq = seq_str
        .parse::<u64>()
        .map_err(|_| StoreError::InvalidField("invalid producer seq in operation_id"))?;
    validate_positive_persisted_u64(epoch, "producer epoch must be in 1..=i64::MAX")?;
    validate_positive_persisted_u64(seq, "producer seq must be in 1..=i64::MAX")?;
    Ok((producer_id.to_string(), epoch, seq))
}

/// 校验并按 `(namespace, key)` UTF-8 字节序规范化多记录写入列表，同时拒绝重复记录键。
/// Validates and normalizes multi-record writes by UTF-8 byte order of `(namespace, key)`,
/// rejecting duplicate record keys.
pub fn normalize_producer_writes(
    writes: &[TransactionalRecordWrite],
) -> Result<Vec<TransactionalRecordWrite>, StoreError> {
    if writes.is_empty() {
        return Err(StoreError::EmptyTransactionRecords);
    }
    let mut normalized = Vec::with_capacity(writes.len());
    for write in writes {
        write.validate_persisted()?;
        normalized.push(write.clone());
    }
    normalized.sort_by(|left, right| {
        left.record
            .namespace
            .cmp(&right.record.namespace)
            .then_with(|| left.record.key.cmp(&right.record.key))
    });
    for pair in normalized.windows(2) {
        if pair[0].record == pair[1].record {
            return Err(StoreError::DuplicateTransactionRecord {
                record: pair[0].record.clone(),
            });
        }
    }
    Ok(normalized)
}

fn update_len_prefixed(hasher: &mut Sha256, bytes: &[u8]) -> Result<(), StoreError> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| StoreError::InvalidField("canonical digest input exceeds u32::MAX"))?;
    hasher.update(len.to_be_bytes());
    hasher.update(bytes);
    Ok(())
}

/// 计算多记录事务写入流的规范化 SHA-256 请求摘要。
/// 与 TypeScript SDK `ComputeProducerMultiTransactionDigest` 保持逐字节一致。
///
/// Computes the canonical SHA-256 request digest for a watermarked multi-record transaction.
/// Byte-for-byte identical to the TypeScript SDK `ComputeProducerMultiTransactionDigest`.
pub fn compute_producer_multi_transaction_digest(
    writes: &[TransactionalRecordWrite],
    result: &[u8],
) -> Result<[u8; PRODUCER_DIGEST_BYTES], StoreError> {
    let normalized = normalize_producer_writes(writes)?;
    let mut hasher = Sha256::new();
    hasher.update(PRODUCER_DIGEST_DOMAIN_V1);
    update_len_prefixed(&mut hasher, PRODUCER_MULTI_TRANSACTION_OP_KIND.as_bytes())?;
    let write_count = u32::try_from(normalized.len())
        .map_err(|_| StoreError::InvalidField("writes count exceeds u32::MAX"))?;
    hasher.update(write_count.to_be_bytes());
    for write in &normalized {
        update_len_prefixed(&mut hasher, write.record.namespace.as_bytes())?;
        update_len_prefixed(&mut hasher, write.record.key.as_bytes())?;
        update_len_prefixed(&mut hasher, write.schema.as_bytes())?;
        hasher.update(write.schema_version.to_be_bytes());
        hasher.update(write.expected_revision.0.to_be_bytes());
        update_len_prefixed(&mut hasher, &write.payload)?;
        hasher.update(write.updated_at_unix_ms.to_be_bytes());
    }
    update_len_prefixed(&mut hasher, result)?;
    Ok(hasher.finalize().into())
}

/// 计算显式缺号占位撤销（`Skip`）的规范化 SHA-256 摘要。
/// Computes the canonical SHA-256 digest for an explicit sequence skip tombstone.
pub fn compute_producer_skip_digest(
    reason: &str,
) -> Result<[u8; PRODUCER_DIGEST_BYTES], StoreError> {
    validate_producer_skip_reason(reason)?;
    let mut hasher = Sha256::new();
    hasher.update(PRODUCER_SKIP_DIGEST_DOMAIN_V1);
    update_len_prefixed(&mut hasher, PRODUCER_SKIP_OP_KIND.as_bytes())?;
    update_len_prefixed(&mut hasher, reason.as_bytes())?;
    Ok(hasher.finalize().into())
}

/// 将 32 字节摘要格式化为 64 位小写十六进制字符串。
/// Formats a 32-byte digest as a 64-character lowercase hexadecimal string.
pub fn format_digest_hex(digest: &[u8; PRODUCER_DIGEST_BYTES]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(PRODUCER_DIGEST_BYTES * 2);
    for &byte in digest {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

/// 解析 64 位十六进制摘要字符串为 32 字节数组。
/// Parses a 64-character hexadecimal digest string into a 32-byte array.
pub fn parse_digest_hex(hex: &str) -> Result<[u8; PRODUCER_DIGEST_BYTES], StoreError> {
    if hex.len() != PRODUCER_DIGEST_BYTES * 2 {
        return Err(StoreError::InvalidField(
            "request_digest hex must be 64 characters",
        ));
    }
    let bytes = hex.as_bytes();
    let mut out = [0_u8; PRODUCER_DIGEST_BYTES];
    for index in 0..PRODUCER_DIGEST_BYTES {
        let hi = decode_hex_nibble(bytes[index * 2])?;
        let lo = decode_hex_nibble(bytes[index * 2 + 1])?;
        out[index] = (hi << 4) | lo;
    }
    Ok(out)
}

fn decode_hex_nibble(byte: u8) -> Result<u8, StoreError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(StoreError::InvalidField(
            "request_digest contains non-hex characters",
        )),
    }
}

/// 生产者水位线执行模式：生产默认为 `Enforce`；灰度期可仅在尚未推进 `W > 0` 且未封代前使用 `ObserveOnly`。
/// Producer watermark enforcement mode: `Enforce` by default; `ObserveOnly` is permitted only
/// before any authoritative `W > 0` or `sealed_max_epoch > 0` has been committed.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum ProducerEnforcementMode {
    #[default]
    Enforce,
    ObserveOnly,
}

impl ProducerEnforcementMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Enforce => "enforce",
            Self::ObserveOnly => "observe_only",
        }
    }

    pub fn parse_str(value: &str) -> Result<Self, StoreError> {
        match value {
            "enforce" => Ok(Self::Enforce),
            "observe_only" => Ok(Self::ObserveOnly),
            _ => Err(StoreError::InvalidField(
                "invalid producer enforcement_mode",
            )),
        }
    }
}

/// 生产者流常驻元数据快照。
/// Persistent metadata snapshot for one producer stream.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ProducerStreamState {
    pub producer_id: String,
    pub owner_epoch: u64,
    pub active_epoch: u64,
    pub retired_through: u64,
    pub observed_retired_through: u64,
    pub sealed_max_epoch: u64,
    pub max_unacked_window: u64,
    pub enforcement_mode: ProducerEnforcementMode,
    pub highest_recorded_seq: u64,
    /// 服务端单调递增的流权威代次；数据库回退后通过 `rotate_producer_stream_era` 递增以隔离旧写入方。
    /// Server-side monotonic stream authority era incremented on DB rollback recovery to isolate stale writers.
    #[serde(default = "default_stream_era")]
    pub stream_era: u64,
}

const fn default_stream_era() -> u64 {
    1
}

/// 按代次持久保存的封代记录（`dbproxy_producer_sealed_epochs`）。
/// Per-epoch persistent seal record (`dbproxy_producer_sealed_epochs`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ProducerSealedEpochRecord {
    pub producer_id: String,
    pub epoch: u64,
    pub owner_epoch: u64,
    pub last_seq: u64,
    pub sealed_at_unix_ms: u64,
}

/// 旋转租户生产者流权威代次（`stream_era`）的恢复请求；用于数据库回退后隔离旧写入方。
/// Request to rotate the tenant producer stream authority era after database rollback recovery.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RotateProducerStreamEraRequest {
    pub reason: String,
}

impl RotateProducerStreamEraRequest {
    pub fn validate_persisted(&self) -> Result<(), StoreError> {
        validate_persisted_text(
            &self.reason,
            StoreError::InvalidField("producer stream era rotation reason is empty"),
            "producer stream era rotation reason contains NUL",
        )?;
        if self.reason.len() > MAX_PRODUCER_ERA_ROTATION_REASON_BYTES {
            return Err(StoreError::InvalidField(
                "producer stream era rotation reason exceeds 256 UTF-8 bytes",
            ));
        }
        Ok(())
    }
}

/// 旋转租户生产者流权威代次的执行结果。
/// Result of rotating the tenant producer stream authority era.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RotateProducerStreamEraOutcome {
    pub previous_stream_era: u64,
    pub new_stream_era: u64,
    pub isolated_streams: u64,
    pub rotated_at_unix_ms: u64,
}

/// 打开或接管生产者写入流请求。
/// Request to open or take over a producer write stream.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OpenProducerStreamRequest {
    pub producer_id: String,
    pub owner_epoch: u64,
    pub max_unacked_window: Option<u64>,
    pub enforcement_mode: Option<ProducerEnforcementMode>,
    /// 可选：调用方声明期望打开的 `stream_era`；省略时按 1 判定，权威代次旋转后（>= 2）省略或过期值均被拒绝。
    /// Optional caller-asserted `stream_era`; defaults to 1 when omitted, so rotated authorities (>= 2) reject omitted or stale values.
    #[serde(default)]
    pub stream_era: Option<u64>,
}

impl OpenProducerStreamRequest {
    pub fn with_stream_era(mut self, stream_era: u64) -> Self {
        self.stream_era = Some(stream_era);
        self
    }

    pub fn validate_persisted(&self) -> Result<(), StoreError> {
        validate_producer_id(&self.producer_id)?;
        validate_positive_persisted_u64(self.owner_epoch, "owner_epoch must be in 1..=i64::MAX")?;
        if let Some(window) = self.max_unacked_window {
            validate_max_unacked_window(window)?;
        }
        if let Some(era) = self.stream_era {
            validate_positive_persisted_u64(era, "stream_era must be in 1..=i64::MAX")?;
        }
        Ok(())
    }
}

/// 带水位线身份与规范化摘要的多记录原子事务写入请求。
/// Watermarked multi-record atomic transaction write request with canonical request digest.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ProducerMultiTransactionalWrite {
    pub producer_id: String,
    pub owner_epoch: u64,
    pub epoch: u64,
    pub seq: u64,
    pub request_digest: [u8; PRODUCER_DIGEST_BYTES],
    pub writes: Vec<TransactionalRecordWrite>,
    pub result: Vec<u8>,
    /// 可选：写入方持有的服务端 `stream_era`；省略时按 1 判定，流代次旋转后旧写入方将被隔离拒绝。
    /// Optional `stream_era` held by writer; defaults to 1 when omitted so rotated streams isolate stale writers.
    #[serde(default)]
    pub stream_era: Option<u64>,
}

impl ProducerMultiTransactionalWrite {
    /// 构造并自动计算规范化 `request_digest` 的水位线写入请求。
    /// Constructs a watermarked write request and computes its canonical `request_digest`.
    pub fn new(
        producer_id: impl Into<String>,
        owner_epoch: u64,
        epoch: u64,
        seq: u64,
        writes: Vec<TransactionalRecordWrite>,
        result: Vec<u8>,
    ) -> Result<Self, StoreError> {
        let producer_id = producer_id.into();
        let request_digest = compute_producer_multi_transaction_digest(&writes, &result)?;
        let write = Self {
            producer_id,
            owner_epoch,
            epoch,
            seq,
            request_digest,
            writes,
            result,
            stream_era: None,
        };
        write.validate_persisted()?;
        Ok(write)
    }

    pub fn with_stream_era(mut self, stream_era: u64) -> Self {
        self.stream_era = Some(stream_era);
        self
    }

    /// 推导该写入对应的保留命名空间操作号。
    /// Derives the reserved namespace operation ID for this write.
    pub fn operation_id(&self) -> Result<String, StoreError> {
        format_producer_operation_id(&self.producer_id, self.epoch, self.seq)
    }

    /// 校验全部字段满足持久化边界约束，并核验 `request_digest` 与规范化请求体一致。
    /// Validates all persisted field constraints and verifies `request_digest` matches the
    /// canonical request body.
    pub fn validate_persisted(&self) -> Result<Vec<TransactionalRecordWrite>, StoreError> {
        validate_producer_id(&self.producer_id)?;
        validate_positive_persisted_u64(self.owner_epoch, "owner_epoch must be in 1..=i64::MAX")?;
        validate_positive_persisted_u64(self.epoch, "epoch must be in 1..=i64::MAX")?;
        validate_positive_persisted_u64(self.seq, "seq must be in 1..=i64::MAX")?;
        if let Some(era) = self.stream_era {
            validate_positive_persisted_u64(era, "stream_era must be in 1..=i64::MAX")?;
        }
        let normalized = normalize_producer_writes(&self.writes)?;
        let expected = compute_producer_multi_transaction_digest(&normalized, &self.result)?;
        if expected != self.request_digest {
            return Err(StoreError::InvalidField(
                "request_digest does not match canonical request body",
            ));
        }
        Ok(normalized)
    }
}

/// 水位线多记录事务写入结果。
/// Outcome of one watermarked multi-record transaction write.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProducerMultiTransactionOutcome {
    Applied {
        operation_id: String,
        records: Vec<TransactionRecordReceipt>,
        result: Vec<u8>,
    },
    Duplicate {
        operation_id: String,
        records: Vec<TransactionRecordReceipt>,
        result: Vec<u8>,
    },
    /// 该序号已被 `SkipProducerStreamSeq` 先行占位撤销；原请求不会执行任何业务修改。
    /// The sequence was already skipped; the late write performed no business mutations.
    Skipped {
        operation_id: String,
        reason: String,
    },
}

/// 查询生产者流中某一 `(epoch, seq)` 的结果请求。
/// Request to query the recorded result of `(epoch, seq)` in a producer stream.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GetProducerStreamResultRequest {
    pub producer_id: String,
    pub epoch: u64,
    pub seq: u64,
    pub owner_epoch: Option<u64>,
    #[serde(default)]
    pub stream_era: Option<u64>,
}

impl GetProducerStreamResultRequest {
    pub fn with_stream_era(mut self, stream_era: u64) -> Self {
        self.stream_era = Some(stream_era);
        self
    }

    pub fn validate_persisted(&self) -> Result<(), StoreError> {
        validate_producer_id(&self.producer_id)?;
        validate_positive_persisted_u64(self.epoch, "epoch must be in 1..=i64::MAX")?;
        validate_positive_persisted_u64(self.seq, "seq must be in 1..=i64::MAX")?;
        if let Some(owner_epoch) = self.owner_epoch {
            validate_positive_persisted_u64(owner_epoch, "owner_epoch must be in 1..=i64::MAX")?;
        }
        if let Some(era) = self.stream_era {
            validate_positive_persisted_u64(era, "stream_era must be in 1..=i64::MAX")?;
        }
        Ok(())
    }
}

/// 窗口内某条序号已落盘的终态载荷。
/// Persisted terminal outcome for one sequence within a producer stream window.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProducerStreamResultOutcome {
    Applied {
        records: Vec<TransactionRecordReceipt>,
        result: Vec<u8>,
    },
    Skipped {
        reason: String,
    },
}

/// 查询返回的生产者流结果记录。
/// Recorded result returned by `GetProducerStreamResult`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProducerStreamResultRecord {
    pub operation_id: String,
    pub producer_id: String,
    pub epoch: u64,
    pub seq: u64,
    pub op_kind: String,
    pub request_digest: [u8; PRODUCER_DIGEST_BYTES],
    pub outcome: ProducerStreamResultOutcome,
}

/// 显式缺号占位撤销请求。
/// Request to explicitly skip (tombstone) an unapplied sequence number under stream lock.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SkipProducerStreamSeqRequest {
    pub producer_id: String,
    pub owner_epoch: u64,
    pub epoch: u64,
    pub seq: u64,
    pub reason: String,
    #[serde(default)]
    pub stream_era: Option<u64>,
}

impl SkipProducerStreamSeqRequest {
    pub fn with_stream_era(mut self, stream_era: u64) -> Self {
        self.stream_era = Some(stream_era);
        self
    }

    pub fn validate_persisted(&self) -> Result<(), StoreError> {
        validate_producer_id(&self.producer_id)?;
        validate_positive_persisted_u64(self.owner_epoch, "owner_epoch must be in 1..=i64::MAX")?;
        validate_positive_persisted_u64(self.epoch, "epoch must be in 1..=i64::MAX")?;
        validate_positive_persisted_u64(self.seq, "seq must be in 1..=i64::MAX")?;
        validate_producer_skip_reason(&self.reason)?;
        if let Some(era) = self.stream_era {
            validate_positive_persisted_u64(era, "stream_era must be in 1..=i64::MAX")?;
        }
        Ok(())
    }
}

/// 显式缺号占位撤销结果：若该序号已执行，必须返回原执行结果而不是覆盖。
/// Outcome of `SkipProducerStreamSeq`: if already applied, returns the original applied result.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SkipProducerSeqOutcome {
    Skipped {
        operation_id: String,
        reason: String,
    },
    AlreadySkipped {
        operation_id: String,
        reason: String,
    },
    AlreadyApplied {
        operation_id: String,
        request_digest: [u8; PRODUCER_DIGEST_BYTES],
        records: Vec<TransactionRecordReceipt>,
        result: Vec<u8>,
    },
}

/// 比较并交换推进水位线请求。
/// Compare-and-swap request to advance a producer stream watermark.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AdvanceProducerWatermarkRequest {
    pub producer_id: String,
    pub owner_epoch: u64,
    pub epoch: u64,
    pub expected_w: u64,
    pub new_w: u64,
    #[serde(default)]
    pub stream_era: Option<u64>,
}

impl AdvanceProducerWatermarkRequest {
    pub fn with_stream_era(mut self, stream_era: u64) -> Self {
        self.stream_era = Some(stream_era);
        self
    }

    pub fn validate_persisted(&self) -> Result<(), StoreError> {
        validate_producer_id(&self.producer_id)?;
        validate_positive_persisted_u64(self.owner_epoch, "owner_epoch must be in 1..=i64::MAX")?;
        validate_positive_persisted_u64(self.epoch, "epoch must be in 1..=i64::MAX")?;
        validate_persisted_i64(self.expected_w, "expected_w exceeds i64::MAX")?;
        validate_persisted_i64(self.new_w, "new_w exceeds i64::MAX")?;
        if self.new_w < self.expected_w {
            return Err(StoreError::InvalidField(
                "new_w must be greater than or equal to expected_w",
            ));
        }
        if let Some(era) = self.stream_era {
            validate_positive_persisted_u64(era, "stream_era must be in 1..=i64::MAX")?;
        }
        Ok(())
    }
}

/// 水位线推进结果。
/// Result of advancing a producer stream watermark.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProducerWatermarkAdvanceOutcome {
    pub retired_through: u64,
    pub observed_retired_through: u64,
    pub advanced: bool,
}

/// 封存当前代次请求。
/// Request to seal the active epoch of a producer stream after `1..=last_seq` are terminal.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SealProducerEpochRequest {
    pub producer_id: String,
    pub owner_epoch: u64,
    pub epoch: u64,
    pub last_seq: u64,
    #[serde(default)]
    pub stream_era: Option<u64>,
}

impl SealProducerEpochRequest {
    pub fn with_stream_era(mut self, stream_era: u64) -> Self {
        self.stream_era = Some(stream_era);
        self
    }

    pub fn validate_persisted(&self) -> Result<(), StoreError> {
        validate_producer_id(&self.producer_id)?;
        validate_positive_persisted_u64(self.owner_epoch, "owner_epoch must be in 1..=i64::MAX")?;
        validate_positive_persisted_u64(self.epoch, "epoch must be in 1..=i64::MAX")?;
        validate_persisted_i64(self.last_seq, "last_seq exceeds i64::MAX")?;
        if let Some(era) = self.stream_era {
            validate_positive_persisted_u64(era, "stream_era must be in 1..=i64::MAX")?;
        }
        Ok(())
    }
}

/// 代次封存结果。
/// Result of sealing a producer stream epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProducerEpochSealOutcome {
    pub sealed_max_epoch: u64,
    pub retired_through: u64,
    pub already_sealed: bool,
}

/// 低基数水位线聚合统计（不包含任何 `producer_id` 或 `operation_id` 标签）。
/// Low-cardinality aggregate watermark statistics (no `producer_id` or `operation_id` labels).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ProducerWatermarkStats {
    pub stream_count: u64,
    pub max_unacked_window_width: u64,
    pub total_unacked_results: u64,
    pub purgeable_results: u64,
    /// 所有存在活跃未确认结果的流中，最早未确认结果距今的最大停滞时长（毫秒）；无未确认结果时为 0。
    /// Maximum age in milliseconds of the oldest unacknowledged result across active streams; 0 when none.
    pub max_watermark_stall_ms: u64,
}

/// 将 `ProducerStreamResultOutcome` 编码为版本化、自校验的二进制载荷写入 `outcome_payload`。
/// Encodes `ProducerStreamResultOutcome` into a versioned binary blob for `outcome_payload`.
pub fn encode_producer_result_outcome(
    outcome: &ProducerStreamResultOutcome,
) -> Result<Vec<u8>, StoreError> {
    let mut out = Vec::new();
    out.push(OUTCOME_CODEC_VERSION_V1);
    match outcome {
        ProducerStreamResultOutcome::Applied { records, result } => {
            out.push(OUTCOME_TAG_APPLIED);
            let count = u32::try_from(records.len())
                .map_err(|_| StoreError::InvalidField("records count exceeds u32::MAX"))?;
            out.extend_from_slice(&count.to_be_bytes());
            for item in records {
                write_bytes_field(&mut out, item.record.namespace.as_bytes())?;
                write_bytes_field(&mut out, item.record.key.as_bytes())?;
                out.extend_from_slice(&item.new_revision.0.to_be_bytes());
            }
            write_bytes_field(&mut out, result)?;
        }
        ProducerStreamResultOutcome::Skipped { reason } => {
            out.push(OUTCOME_TAG_SKIPPED);
            write_bytes_field(&mut out, reason.as_bytes())?;
        }
    }
    Ok(out)
}

/// 从 `outcome_payload` 解码 `ProducerStreamResultOutcome`。
/// Decodes `ProducerStreamResultOutcome` from `outcome_payload`.
pub fn decode_producer_result_outcome(
    bytes: &[u8],
) -> Result<ProducerStreamResultOutcome, StoreError> {
    let mut cursor = bytes;
    let version = read_u8(&mut cursor)?;
    if version != OUTCOME_CODEC_VERSION_V1 {
        return Err(StoreError::InvalidField(
            "unsupported producer outcome_payload version",
        ));
    }
    let tag = read_u8(&mut cursor)?;
    let outcome = match tag {
        OUTCOME_TAG_APPLIED => {
            let count = read_u32(&mut cursor)? as usize;
            let mut records = Vec::with_capacity(count.min(256));
            for _ in 0..count {
                let namespace = read_utf8_field(&mut cursor)?;
                let key = read_utf8_field(&mut cursor)?;
                let new_revision = Revision(read_u64(&mut cursor)?);
                records.push(TransactionRecordReceipt {
                    record: RecordKey::new(namespace, key)?,
                    new_revision,
                });
            }
            let result = read_bytes_field(&mut cursor)?.to_vec();
            ProducerStreamResultOutcome::Applied { records, result }
        }
        OUTCOME_TAG_SKIPPED => {
            let reason = read_utf8_field(&mut cursor)?;
            validate_producer_skip_reason(&reason)?;
            ProducerStreamResultOutcome::Skipped { reason }
        }
        _ => {
            return Err(StoreError::InvalidField(
                "unknown producer outcome_payload tag",
            ));
        }
    };
    if !cursor.is_empty() {
        return Err(StoreError::InvalidField(
            "trailing bytes in producer outcome_payload",
        ));
    }
    Ok(outcome)
}

fn write_bytes_field(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), StoreError> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| StoreError::InvalidField("outcome_payload field exceeds u32::MAX"))?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

fn read_u8(cursor: &mut &[u8]) -> Result<u8, StoreError> {
    let (&first, rest) = cursor
        .split_first()
        .ok_or(StoreError::InvalidField("truncated outcome_payload"))?;
    *cursor = rest;
    Ok(first)
}

fn read_u32(cursor: &mut &[u8]) -> Result<u32, StoreError> {
    if cursor.len() < 4 {
        return Err(StoreError::InvalidField("truncated outcome_payload u32"));
    }
    let (head, rest) = cursor.split_at(4);
    *cursor = rest;
    Ok(u32::from_be_bytes([head[0], head[1], head[2], head[3]]))
}

fn read_u64(cursor: &mut &[u8]) -> Result<u64, StoreError> {
    if cursor.len() < 8 {
        return Err(StoreError::InvalidField("truncated outcome_payload u64"));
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
        return Err(StoreError::InvalidField("truncated outcome_payload bytes"));
    }
    let (head, rest) = cursor.split_at(len);
    *cursor = rest;
    Ok(head)
}

fn read_utf8_field(cursor: &mut &[u8]) -> Result<String, StoreError> {
    let bytes = read_bytes_field(cursor)?;
    std::str::from_utf8(bytes)
        .map(ToString::to_string)
        .map_err(|_| StoreError::InvalidField("invalid utf8 in outcome_payload"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_write(
        namespace: &str,
        key: &str,
        rev: u64,
        payload: &[u8],
    ) -> TransactionalRecordWrite {
        TransactionalRecordWrite {
            record: RecordKey::new(namespace, key).unwrap(),
            schema: "account.v1".to_string(),
            schema_version: 2,
            expected_revision: Revision(rev),
            payload: payload.to_vec(),
            updated_at_unix_ms: 1_700_000_000_001,
        }
    }

    #[test]
    fn formats_and_parses_canonical_reserved_operation_ids() {
        let op_id = format_producer_operation_id("trade-worker_01.zone", 3, 42).unwrap();
        assert_eq!(op_id, "tz:ps:v1:trade-worker_01.zone:3:42");
        assert!(is_reserved_producer_operation_id(&op_id));
        assert!(matches!(
            reject_reserved_producer_operation_id(&op_id),
            Err(StoreError::ReservedOperationIdNamespace { .. })
        ));
        assert_eq!(
            parse_producer_operation_id(&op_id).unwrap(),
            ("trade-worker_01.zone".to_string(), 3, 42)
        );
        assert!(format_producer_operation_id("bad:colon", 1, 1).is_err());
        assert!(format_producer_operation_id("bad\0nul", 1, 1).is_err());
        assert!(format_producer_operation_id("ok", 0, 1).is_err());
        assert!(format_producer_operation_id("ok", 1, 0).is_err());
        assert!(parse_producer_operation_id("tz:ps:v1:ok:01:2").is_err());
        assert!(parse_producer_operation_id("tz:ps:v1:ok:1:02").is_err());
        assert!(reject_reserved_producer_operation_id("legacy-op-1").is_ok());
    }

    #[test]
    fn canonical_digest_is_order_invariant_and_sensitive_to_every_field() {
        let a = sample_write("wallet", "p1", 1, b"gold=100\0");
        let b = sample_write("bag", "p2-\u{4e2d}\u{6587}", 0, b"sword=1");
        let d1 = compute_producer_multi_transaction_digest(&[a.clone(), b.clone()], b"ok").unwrap();
        let d2 = compute_producer_multi_transaction_digest(&[b.clone(), a.clone()], b"ok").unwrap();
        assert_eq!(d1, d2);
        let hex = format_digest_hex(&d1);
        assert_eq!(hex.len(), 64);
        assert_eq!(parse_digest_hex(&hex).unwrap(), d1);

        let d_result_diff =
            compute_producer_multi_transaction_digest(&[a.clone(), b.clone()], b"changed").unwrap();
        assert_ne!(d1, d_result_diff);

        let mut b_payload_diff = b.clone();
        b_payload_diff.payload = b"sword=2".to_vec();
        let d_payload_diff =
            compute_producer_multi_transaction_digest(&[a, b_payload_diff], b"ok").unwrap();
        assert_ne!(d1, d_payload_diff);
    }

    #[test]
    fn outcome_binary_codec_round_trips_applied_and_skipped() {
        let applied = ProducerStreamResultOutcome::Applied {
            records: vec![TransactionRecordReceipt {
                record: RecordKey::new("player", "1001").unwrap(),
                new_revision: Revision(7),
            }],
            result: vec![0, 1, 2, 255],
        };
        let encoded = encode_producer_result_outcome(&applied).unwrap();
        assert_eq!(decode_producer_result_outcome(&encoded).unwrap(), applied);

        let skipped = ProducerStreamResultOutcome::Skipped {
            reason: "business-cancelled".to_string(),
        };
        let encoded_skip = encode_producer_result_outcome(&skipped).unwrap();
        assert_eq!(
            decode_producer_result_outcome(&encoded_skip).unwrap(),
            skipped
        );
    }
}
