//! DBProxy 的稳定网络协议和有界帧编码。
//! Stable DBProxy wire protocol and bounded frame codec.
//!
//! 协议只描述通用持久化数据，不允许出现 TiangZ 的 Scene、Entity 或玩法类型。
//! The protocol only carries generic persistence data and must not reference TiangZ scenes,
//! entities, or gameplay types.

use std::{collections::HashSet, io};

use prost::Message;
use thiserror::Error;
use tiangz_dbproxy_core::{
    AcquireLeaseRequest as CoreAcquireLeaseRequest,
    ActivateLeaseRequest as CoreActivateLeaseRequest,
    AdvanceProducerWatermarkRequest as CoreAdvanceProducerWatermarkRequest,
    GetLeaseOutcome as CoreGetLeaseOutcome, GetLeaseRequest as CoreGetLeaseRequest,
    GetProducerStreamResultRequest as CoreGetProducerStreamResultRequest,
    LeaseFenceToken as CoreLeaseFenceToken, LeaseMutationOutcome as CoreLeaseMutationOutcome,
    LeaseRecord as CoreLeaseRecord, LeaseState as CoreLeaseState,
    LedgerPosting as CoreLedgerPosting, MAX_LEASE_FENCES,
    OpenProducerStreamRequest as CoreOpenProducerStreamRequest, OutboxEvent as CoreOutboxEvent,
    PRODUCER_DIGEST_BYTES, ProducerEnforcementMode as CoreProducerEnforcementMode,
    ProducerEpochSealOutcome as CoreProducerEpochSealOutcome,
    ProducerMultiTransactionOutcome as CoreProducerMultiTransactionOutcome,
    ProducerMultiTransactionalWrite as CoreProducerMultiTransactionalWrite,
    ProducerStreamResultOutcome as CoreProducerStreamResultOutcome,
    ProducerStreamResultRecord as CoreProducerStreamResultRecord,
    ProducerStreamState as CoreProducerStreamState,
    ProducerWatermarkAdvanceOutcome as CoreProducerWatermarkAdvanceOutcome,
    RecordKey as CoreRecordKey, ReleaseLeaseRequest as CoreReleaseLeaseRequest,
    RenewLeaseRequest as CoreRenewLeaseRequest, Revision,
    RotateLeaseAuthorityEraOutcome as CoreRotateLeaseAuthorityEraOutcome,
    RotateLeaseAuthorityEraRequest as CoreRotateLeaseAuthorityEraRequest,
    RotateProducerStreamEraOutcome as CoreRotateProducerStreamEraOutcome,
    RotateProducerStreamEraRequest as CoreRotateProducerStreamEraRequest,
    SealProducerEpochRequest as CoreSealProducerEpochRequest,
    SkipProducerSeqOutcome as CoreSkipProducerSeqOutcome,
    SkipProducerStreamSeqRequest as CoreSkipProducerStreamSeqRequest,
    SnapshotEnvelope as CoreSnapshotEnvelope, SnapshotWrite, StoreError,
    TradeEnvelope as CoreTradeEnvelope, TradeReceipt as CoreTradeReceipt,
    TradeState as CoreTradeState, TradeTransaction, TradeTransition as CoreTradeTransition,
    TransactionRecordReceipt, TransactionalRecordWrite, TransactionalWrite, normalize_lease_fences,
    validate_producer_skip_reason,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[cfg(test)]
#[path = "../fingerprint.rs"]
mod fingerprint;

pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/tiangz.dbproxy.v1.rs"));
}

include!(concat!(env!("OUT_DIR"), "/protocol_fingerprint.rs"));

/// 第一版公开网络协议。修改不兼容字段时必须提升版本，而不能只改实现。
/// First public wire version. Incompatible schema changes must increment this value.
pub const PROTOCOL_VERSION: u32 = 2;

/// Protocol v2 fingerprint produced before line endings were canonicalized. Servers accept this
/// exact alias during the rolling migration and echo it to legacy clients; other fingerprints
/// remain incompatible.
pub const LEGACY_PROTOCOL_FINGERPRINT_V2: &str =
    "d20f64198cedce3fd673708a08a9700c230d5a7aecc3d2ede47e4701143e4f1f";

/// Exact pre-CommitRecords schema; old clients retain their original RPC semantics.
pub const PRE_COMMIT_PROTOCOL_FINGERPRINT_V2: &str =
    "a5296d1ef9b288fcbd7f43ac9328c3a59187bf5e7ffdb31972d333a289509456";

pub const PRE_RELAY_PROTOCOL_FINGERPRINT_V2: &str =
    "63894bf08f30464ba807fbfe6507bbd74a0aa30de8da1913d7857904f52e3e17";

/// 默认权威读取之前的协议；旧客户端连接新版服务端时也得到权威读取。
/// Pre-authoritative-read clients receive authoritative reads on upgraded servers.
pub const PRE_AUTHORITATIVE_PROTOCOL_FINGERPRINT_V2: &str =
    "affd104ec61b48af713241daf11b2b7ba08577673054ee9aea0ef3653dab8c68";

/// 新增“回执已退休”错误码之前的协议。旧客户端收到未知错误码时按内部错误处理，也就是结果未知，
/// 不会被当成“没执行过”。
/// Pre-OperationExpired schema. Older clients decode the unknown code as Internal (outcome
/// unknown), never as "not executed", so they stay safe against retired receipts.
pub const PRE_OPERATION_EXPIRED_PROTOCOL_FINGERPRINT_V2: &str =
    "f02678836c752cdda8a083aed7cf9320797618c620e6a3b23247e6131604021a";

/// 新增生产者幂等回执水位线协议（v0.7.8）之前的精确协议指纹；旧客户端不声明能力时继续沿用既有 RPC。
/// Exact pre-producer-watermark schema (v0.7.8); legacy clients continue using existing RPCs without capabilities.
pub const PRE_PRODUCER_WATERMARK_PROTOCOL_FINGERPRINT_V2: &str =
    "73f6ef61aec053466d00b7acaa90ce37b172e2cd3c6e9c365e286093ebcfe607";

/// 新增跨机器租约控制面与写入凭证校验（`lease_fencing_v1`）之前的精确协议指纹（Wave 4A）；旧客户端保持完全兼容。
/// Exact pre-lease-fencing schema (Wave 4A); legacy clients without `lease_fencing_v1` stay compatible.
pub const PRE_LEASE_FENCING_PROTOCOL_FINGERPRINT_V2: &str =
    "ca849d7a856b9acd5d1283f085c21d5cd302386221124777ced1b98d5b71736f";

/// 新增生产者流 `stream_era` 回退隔离字段与 `RotateProducerStreamEra` RPC 之前的精确协议指纹（Wave 5A-1）；
/// 所有既有字段与 RPC 保持线缆级向后兼容。
/// Exact pre-producer-stream-era schema (Wave 5A-1); additive `stream_era` stays wire-compatible.
pub const PRE_PRODUCER_STREAM_ERA_PROTOCOL_FINGERPRINT_V2: &str =
    "6f4a018710d62ee71c79ae24a3ce2a5ad70e70041dcdf5b2105014fe5b19ffa9";

pub fn is_compatible_protocol_fingerprint(candidate: &str) -> bool {
    candidate == PROTOCOL_FINGERPRINT
        || candidate == PRE_PRODUCER_STREAM_ERA_PROTOCOL_FINGERPRINT_V2
        || candidate == PRE_LEASE_FENCING_PROTOCOL_FINGERPRINT_V2
        || candidate == PRE_PRODUCER_WATERMARK_PROTOCOL_FINGERPRINT_V2
        || candidate == PRE_OPERATION_EXPIRED_PROTOCOL_FINGERPRINT_V2
        || candidate == LEGACY_PROTOCOL_FINGERPRINT_V2
        || candidate == PRE_COMMIT_PROTOCOL_FINGERPRINT_V2
        || candidate == PRE_RELAY_PROTOCOL_FINGERPRINT_V2
        || candidate == PRE_AUTHORITATIVE_PROTOCOL_FINGERPRINT_V2
}

impl From<&tiangz_dbproxy_core::AppendRecord> for wire::AppendRecord {
    fn from(value: &tiangz_dbproxy_core::AppendRecord) -> Self {
        Self {
            record: Some((&value.record).into()),
            schema: value.schema.clone(),
            schema_version: value.schema_version,
            payload: value.payload.clone(),
            occurred_at_unix_ms: value.occurred_at_unix_ms,
        }
    }
}

impl TryFrom<wire::AppendRecord> for tiangz_dbproxy_core::AppendRecord {
    type Error = ProtocolError;
    fn try_from(value: wire::AppendRecord) -> Result<Self, Self::Error> {
        validate_text(&value.schema, "append.schema", MAX_SCHEMA_BYTES)?;
        validate_persisted_u64(value.occurred_at_unix_ms, "append.occurred_at_unix_ms")?;
        Ok(Self {
            record: value
                .record
                .ok_or(ProtocolError::MissingField("append.record"))?
                .try_into()?,
            schema: value.schema,
            schema_version: value.schema_version,
            payload: value.payload,
            occurred_at_unix_ms: value.occurred_at_unix_ms,
        })
    }
}

/// 默认单帧上限；业务快照超过该值应拆分领域记录，而不是无限放大网络缓冲。
/// Default frame limit; larger snapshots should be split by domain instead of growing buffers.
pub const DEFAULT_MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
/// Upper bound for configurable `maxFrameBytes` to prevent misconfigured multi-gigabyte allocations.
pub const MAX_CONFIGURED_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Unauthenticated `ClientHello` handshake frame cap; a valid hello is under 1 KiB.
pub const MAX_HANDSHAKE_FRAME_BYTES: usize = 4 * 1024;
/// Default application-level limit for one binary payload or transaction result.
/// This is deliberately lower than the frame limit so storage/WAL/cache amplification is bounded.
pub const DEFAULT_MAX_PAYLOAD_BYTES: usize = 1024 * 1024;
pub const MAX_AUTH_TOKEN_BYTES: usize = 512;
pub const MAX_CLIENT_NAME_BYTES: usize = 128;
pub const MAX_NAMESPACE_BYTES: usize = 128;
pub const MAX_RECORD_KEY_BYTES: usize = 512;
pub const MAX_SCHEMA_BYTES: usize = 256;
pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 256;
pub const MAX_TRANSACTION_RECORDS: usize = 256;
/// One batch is intentionally smaller than a transaction limit so a single read cannot monopolize a connection.
pub const MAX_BATCH_LOAD_RECORDS: usize = 64;
/// Ordinary snapshot batches are bounded independently from atomic multi-record transactions.
pub const MAX_BATCH_SNAPSHOT_WRITES: usize = 64;
pub const MAX_TRADE_ID_BYTES: usize = 256;
pub const MAX_LEDGER_POSTINGS: usize = 512;
pub const MAX_LEDGER_FIELD_BYTES: usize = 256;
pub const MAX_OUTBOX_EVENTS: usize = 64;
pub const MAX_OUTBOX_TOPIC_BYTES: usize = 128;
pub const MAX_OUTBOX_PARTITION_KEY_BYTES: usize = 512;
pub const MAX_HANDSHAKE_CAPABILITIES: usize = 16;
pub const MAX_CAPABILITY_NAME_BYTES: usize = 64;

/// 校验握手中的能力声明列表（数量上限、无 NUL、仅允许 ASCII `[A-Za-z0-9._-]`）。
/// Validates capability lists exchanged during handshake (bounded count, NUL-free ASCII identifiers).
pub fn validate_capability_list(
    capabilities: &[String],
    field: &'static str,
) -> Result<(), ProtocolError> {
    if capabilities.len() > MAX_HANDSHAKE_CAPABILITIES {
        return Err(ProtocolError::InvalidField(field));
    }
    for cap in capabilities {
        if cap.is_empty()
            || cap.len() > MAX_CAPABILITY_NAME_BYTES
            || !cap
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(ProtocolError::InvalidField(field));
        }
    }
    Ok(())
}

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("frame length {length} is outside 1..={maximum}")]
    InvalidFrameLength { length: usize, maximum: usize },
    #[error("protobuf decode error: {0}")]
    Decode(#[from] prost::DecodeError),
    #[error("missing protocol field: {0}")]
    MissingField(&'static str),
    #[error("invalid protocol field: {0}")]
    InvalidField(&'static str),
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// 读取一个大端四字节长度前缀帧；干净关闭返回 `None`，半帧或超限返回错误。
/// Read one big-endian u32 length-prefixed frame; clean EOF returns `None`.
pub async fn read_message<R, M>(reader: &mut R, maximum: usize) -> Result<Option<M>, ProtocolError>
where
    R: AsyncRead + Unpin,
    M: Message + Default,
{
    let mut length_bytes = [0_u8; 4];
    let read = reader.read(&mut length_bytes[..1]).await?;
    if read == 0 {
        return Ok(None);
    }
    reader.read_exact(&mut length_bytes[1..]).await?;
    let length = u32::from_be_bytes(length_bytes) as usize;
    if !(1..=maximum).contains(&length) {
        return Err(ProtocolError::InvalidFrameLength { length, maximum });
    }
    let mut payload = vec![0_u8; length];
    reader.read_exact(&mut payload).await?;
    Ok(Some(M::decode(payload.as_slice())?))
}

/// 返回消息编码后的字节长度，不分配缓冲区。 / Return the encoded protobuf length without allocating.
pub fn encoded_frame_len<M: Message>(message: &M) -> usize {
    message.encoded_len()
}

/// 写入一个有界长度前缀帧；编码前先检查长度，禁止在调用侧绕过上限或分配超大缓冲。
/// Write one bounded length-prefixed frame; checks encoded length before allocating.
pub async fn write_message<W, M>(
    writer: &mut W,
    message: &M,
    maximum: usize,
) -> Result<(), ProtocolError>
where
    W: AsyncWrite + Unpin,
    M: Message,
{
    let expected_len = message.encoded_len();
    if !(1..=maximum).contains(&expected_len) {
        return Err(ProtocolError::InvalidFrameLength {
            length: expected_len,
            maximum,
        });
    }
    let payload = message.encode_to_vec();
    if !(1..=maximum).contains(&payload.len()) {
        return Err(ProtocolError::InvalidFrameLength {
            length: payload.len(),
            maximum,
        });
    }
    let length = u32::try_from(payload.len()).map_err(|_| ProtocolError::InvalidFrameLength {
        length: payload.len(),
        maximum,
    })?;
    writer.write_all(&length.to_be_bytes()).await?;
    writer.write_all(&payload).await?;
    writer.flush().await?;
    Ok(())
}

impl From<&CoreRecordKey> for wire::RecordKey {
    fn from(value: &CoreRecordKey) -> Self {
        Self {
            namespace: value.namespace.clone(),
            key: value.key.clone(),
        }
    }
}

impl TryFrom<wire::RecordKey> for CoreRecordKey {
    type Error = ProtocolError;

    fn try_from(value: wire::RecordKey) -> Result<Self, Self::Error> {
        validate_text(&value.namespace, "record.namespace", MAX_NAMESPACE_BYTES)?;
        validate_text(&value.key, "record.key", MAX_RECORD_KEY_BYTES)?;
        Ok(CoreRecordKey::new(value.namespace, value.key)?)
    }
}

impl From<&CoreSnapshotEnvelope> for wire::SnapshotEnvelope {
    fn from(value: &CoreSnapshotEnvelope) -> Self {
        Self {
            record: Some((&value.record).into()),
            schema: value.schema.clone(),
            schema_version: value.schema_version,
            revision: value.revision.0,
            payload: value.payload.clone(),
            updated_at_unix_ms: value.updated_at_unix_ms,
        }
    }
}

impl TryFrom<wire::SnapshotEnvelope> for CoreSnapshotEnvelope {
    type Error = ProtocolError;

    fn try_from(value: wire::SnapshotEnvelope) -> Result<Self, Self::Error> {
        validate_text(&value.schema, "snapshot.schema", MAX_SCHEMA_BYTES)?;
        Ok(Self {
            record: value
                .record
                .ok_or(ProtocolError::MissingField("snapshot.record"))?
                .try_into()?,
            schema: value.schema,
            schema_version: value.schema_version,
            revision: Revision(value.revision),
            payload: value.payload,
            updated_at_unix_ms: value.updated_at_unix_ms,
        })
    }
}

impl From<&SnapshotWrite> for wire::SaveSnapshotRequest {
    fn from(value: &SnapshotWrite) -> Self {
        Self {
            request_id: value.request_id.clone(),
            record: Some((&value.record).into()),
            schema: value.schema.clone(),
            schema_version: value.schema_version,
            payload: value.payload.clone(),
            expected_revision: value.expected_revision.map(|revision| revision.0),
            updated_at_unix_ms: value.updated_at_unix_ms,
            lease_fences: Vec::new(),
        }
    }
}

impl TryFrom<wire::SaveSnapshotRequest> for SnapshotWrite {
    type Error = ProtocolError;

    fn try_from(value: wire::SaveSnapshotRequest) -> Result<Self, Self::Error> {
        validate_text(
            &value.request_id,
            "save_snapshot.request_id",
            MAX_IDEMPOTENCY_KEY_BYTES,
        )?;
        validate_text(&value.schema, "save_snapshot.schema", MAX_SCHEMA_BYTES)?;
        if let Some(expected_revision) = value.expected_revision {
            validate_persisted_u64(expected_revision, "save_snapshot.expected_revision")?;
        }
        validate_persisted_u64(value.updated_at_unix_ms, "save_snapshot.updated_at_unix_ms")?;
        Ok(Self {
            request_id: value.request_id,
            record: value
                .record
                .ok_or(ProtocolError::MissingField("save_snapshot.record"))?
                .try_into()?,
            schema: value.schema,
            schema_version: value.schema_version,
            payload: value.payload,
            expected_revision: value.expected_revision.map(Revision),
            updated_at_unix_ms: value.updated_at_unix_ms,
        })
    }
}

impl From<&TransactionalWrite> for wire::ApplyTransactionRequest {
    fn from(value: &TransactionalWrite) -> Self {
        Self {
            operation_id: value.operation_id.clone(),
            record: Some((&value.record).into()),
            schema: value.schema.clone(),
            schema_version: value.schema_version,
            expected_revision: value.expected_revision.0,
            payload: value.payload.clone(),
            result: value.result.clone(),
            updated_at_unix_ms: value.updated_at_unix_ms,
            lease_fences: Vec::new(),
        }
    }
}

impl TryFrom<wire::ApplyTransactionRequest> for TransactionalWrite {
    type Error = ProtocolError;

    fn try_from(value: wire::ApplyTransactionRequest) -> Result<Self, Self::Error> {
        validate_text(
            &value.operation_id,
            "apply_transaction.operation_id",
            MAX_IDEMPOTENCY_KEY_BYTES,
        )?;
        validate_text(&value.schema, "apply_transaction.schema", MAX_SCHEMA_BYTES)?;
        validate_persisted_u64(
            value.expected_revision,
            "apply_transaction.expected_revision",
        )?;
        validate_persisted_u64(
            value.updated_at_unix_ms,
            "apply_transaction.updated_at_unix_ms",
        )?;
        Ok(Self {
            operation_id: value.operation_id,
            record: value
                .record
                .ok_or(ProtocolError::MissingField("apply_transaction.record"))?
                .try_into()?,
            schema: value.schema,
            schema_version: value.schema_version,
            expected_revision: Revision(value.expected_revision),
            payload: value.payload,
            result: value.result,
            updated_at_unix_ms: value.updated_at_unix_ms,
        })
    }
}

impl From<&TransactionalRecordWrite> for wire::TransactionalRecordWrite {
    fn from(value: &TransactionalRecordWrite) -> Self {
        Self {
            record: Some((&value.record).into()),
            schema: value.schema.clone(),
            schema_version: value.schema_version,
            expected_revision: value.expected_revision.0,
            payload: value.payload.clone(),
            updated_at_unix_ms: value.updated_at_unix_ms,
        }
    }
}

impl TryFrom<wire::TransactionalRecordWrite> for TransactionalRecordWrite {
    type Error = ProtocolError;

    fn try_from(value: wire::TransactionalRecordWrite) -> Result<Self, Self::Error> {
        validate_text(
            &value.schema,
            "transactional_record.schema",
            MAX_SCHEMA_BYTES,
        )?;
        validate_persisted_u64(
            value.expected_revision,
            "transactional_record.expected_revision",
        )?;
        validate_persisted_u64(
            value.updated_at_unix_ms,
            "transactional_record.updated_at_unix_ms",
        )?;
        Ok(Self {
            record: value
                .record
                .ok_or(ProtocolError::MissingField("transactional_record.record"))?
                .try_into()?,
            schema: value.schema,
            schema_version: value.schema_version,
            expected_revision: Revision(value.expected_revision),
            payload: value.payload,
            updated_at_unix_ms: value.updated_at_unix_ms,
        })
    }
}

impl From<CoreTradeState> for wire::TradeState {
    fn from(value: CoreTradeState) -> Self {
        match value {
            CoreTradeState::Proposed => Self::Proposed,
            CoreTradeState::Escrowed => Self::Escrowed,
            CoreTradeState::Settled => Self::Settled,
            CoreTradeState::Cancelled => Self::Cancelled,
        }
    }
}

fn core_trade_state(value: i32) -> Result<CoreTradeState, ProtocolError> {
    match wire::TradeState::try_from(value).ok() {
        Some(wire::TradeState::Proposed) => Ok(CoreTradeState::Proposed),
        Some(wire::TradeState::Escrowed) => Ok(CoreTradeState::Escrowed),
        Some(wire::TradeState::Settled) => Ok(CoreTradeState::Settled),
        Some(wire::TradeState::Cancelled) => Ok(CoreTradeState::Cancelled),
        Some(wire::TradeState::Unspecified) | None => {
            Err(ProtocolError::InvalidField("trade.state"))
        }
    }
}

impl From<&CoreTradeEnvelope> for wire::TradeEnvelope {
    fn from(value: &CoreTradeEnvelope) -> Self {
        Self {
            trade_id: value.trade_id.clone(),
            version: value.version.0,
            state: wire::TradeState::from(value.state) as i32,
            payload: value.payload.clone(),
            updated_at_unix_ms: value.updated_at_unix_ms,
        }
    }
}

impl TryFrom<wire::TradeEnvelope> for CoreTradeEnvelope {
    type Error = ProtocolError;

    fn try_from(value: wire::TradeEnvelope) -> Result<Self, Self::Error> {
        validate_text(&value.trade_id, "trade.trade_id", MAX_TRADE_ID_BYTES)?;
        Ok(Self {
            trade_id: value.trade_id,
            version: Revision(value.version),
            state: core_trade_state(value.state)?,
            payload: value.payload,
            updated_at_unix_ms: value.updated_at_unix_ms,
        })
    }
}

impl From<&CoreTradeTransition> for wire::TradeTransition {
    fn from(value: &CoreTradeTransition) -> Self {
        Self {
            trade_id: value.trade_id.clone(),
            expected_version: value.expected_version.0,
            expected_state: value
                .expected_state
                .map(|state| wire::TradeState::from(state) as i32),
            next_state: wire::TradeState::from(value.next_state) as i32,
            payload: value.payload.clone(),
            updated_at_unix_ms: value.updated_at_unix_ms,
        }
    }
}

impl TryFrom<wire::TradeTransition> for CoreTradeTransition {
    type Error = ProtocolError;

    fn try_from(value: wire::TradeTransition) -> Result<Self, Self::Error> {
        validate_text(
            &value.trade_id,
            "trade_transition.trade_id",
            MAX_TRADE_ID_BYTES,
        )?;
        validate_persisted_u64(value.expected_version, "trade_transition.expected_version")?;
        validate_persisted_u64(
            value.updated_at_unix_ms,
            "trade_transition.updated_at_unix_ms",
        )?;
        Ok(Self {
            trade_id: value.trade_id,
            expected_version: Revision(value.expected_version),
            expected_state: value.expected_state.map(core_trade_state).transpose()?,
            next_state: core_trade_state(value.next_state)?,
            payload: value.payload,
            updated_at_unix_ms: value.updated_at_unix_ms,
        })
    }
}

impl From<&CoreLedgerPosting> for wire::LedgerPosting {
    fn from(value: &CoreLedgerPosting) -> Self {
        Self {
            posting_id: value.posting_id.clone(),
            account_id: value.account_id.clone(),
            asset: value.asset.clone(),
            amount: value.amount,
            metadata: value.metadata.clone(),
        }
    }
}

impl TryFrom<wire::LedgerPosting> for CoreLedgerPosting {
    type Error = ProtocolError;

    fn try_from(value: wire::LedgerPosting) -> Result<Self, Self::Error> {
        validate_text(
            &value.posting_id,
            "ledger_posting.posting_id",
            MAX_LEDGER_FIELD_BYTES,
        )?;
        validate_text(
            &value.account_id,
            "ledger_posting.account_id",
            MAX_LEDGER_FIELD_BYTES,
        )?;
        validate_text(&value.asset, "ledger_posting.asset", MAX_LEDGER_FIELD_BYTES)?;
        Ok(Self {
            posting_id: value.posting_id,
            account_id: value.account_id,
            asset: value.asset,
            amount: value.amount,
            metadata: value.metadata,
        })
    }
}

impl From<&CoreOutboxEvent> for wire::OutboxEvent {
    fn from(value: &CoreOutboxEvent) -> Self {
        Self {
            event_id: value.event_id.clone(),
            topic: value.topic.clone(),
            partition_key: value.partition_key.clone(),
            payload: value.payload.clone(),
            occurred_at_unix_ms: value.occurred_at_unix_ms,
        }
    }
}

impl TryFrom<wire::OutboxEvent> for CoreOutboxEvent {
    type Error = ProtocolError;

    fn try_from(value: wire::OutboxEvent) -> Result<Self, Self::Error> {
        validate_text(
            &value.event_id,
            "outbox_event.event_id",
            MAX_IDEMPOTENCY_KEY_BYTES,
        )?;
        validate_text(&value.topic, "outbox_event.topic", MAX_OUTBOX_TOPIC_BYTES)?;
        validate_text(
            &value.partition_key,
            "outbox_event.partition_key",
            MAX_OUTBOX_PARTITION_KEY_BYTES,
        )?;
        validate_persisted_u64(
            value.occurred_at_unix_ms,
            "outbox_event.occurred_at_unix_ms",
        )?;
        if !value
            .topic
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            return Err(ProtocolError::InvalidField("outbox_event.topic"));
        }
        Ok(Self {
            event_id: value.event_id,
            topic: value.topic,
            partition_key: value.partition_key,
            payload: value.payload,
            occurred_at_unix_ms: value.occurred_at_unix_ms,
        })
    }
}

impl From<&TradeTransaction> for wire::ApplyTradeTransactionRequest {
    fn from(value: &TradeTransaction) -> Self {
        Self {
            operation_id: value.operation_id.clone(),
            transition: Some((&value.transition).into()),
            writes: value.writes.iter().map(Into::into).collect(),
            ledger_postings: value.ledger_postings.iter().map(Into::into).collect(),
            outbox_events: value.outbox_events.iter().map(Into::into).collect(),
            result: value.result.clone(),
        }
    }
}

impl TryFrom<wire::ApplyTradeTransactionRequest> for TradeTransaction {
    type Error = ProtocolError;

    fn try_from(value: wire::ApplyTradeTransactionRequest) -> Result<Self, Self::Error> {
        validate_text(
            &value.operation_id,
            "apply_trade_transaction.operation_id",
            MAX_IDEMPOTENCY_KEY_BYTES,
        )?;
        if value.writes.len() > MAX_TRANSACTION_RECORDS {
            return Err(ProtocolError::InvalidField(
                "apply_trade_transaction.writes",
            ));
        }
        if value.ledger_postings.len() > MAX_LEDGER_POSTINGS {
            return Err(ProtocolError::InvalidField(
                "apply_trade_transaction.ledger_postings",
            ));
        }
        if value.outbox_events.len() > MAX_OUTBOX_EVENTS {
            return Err(ProtocolError::InvalidField(
                "apply_trade_transaction.outbox_events",
            ));
        }
        Ok(Self {
            operation_id: value.operation_id,
            transition: value
                .transition
                .ok_or(ProtocolError::MissingField(
                    "apply_trade_transaction.transition",
                ))?
                .try_into()?,
            writes: value
                .writes
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            ledger_postings: value
                .ledger_postings
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            outbox_events: value
                .outbox_events
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            result: value.result,
        })
    }
}

impl From<&CoreTradeReceipt> for wire::TradeReceipt {
    fn from(value: &CoreTradeReceipt) -> Self {
        Self {
            operation_id: value.operation_id.clone(),
            trade_id: value.trade_id.clone(),
            new_trade_version: value.new_trade_version.0,
            state: wire::TradeState::from(value.state) as i32,
            records: value
                .records
                .iter()
                .map(|record| wire::MultiTransactionRecordReceipt {
                    record: Some((&record.record).into()),
                    new_revision: record.new_revision.0,
                })
                .collect(),
            ledger_posting_ids: value.ledger_posting_ids.clone(),
            outbox_event_ids: value.outbox_event_ids.clone(),
            result: value.result.clone(),
        }
    }
}

impl TryFrom<wire::TradeReceipt> for CoreTradeReceipt {
    type Error = ProtocolError;

    fn try_from(value: wire::TradeReceipt) -> Result<Self, Self::Error> {
        validate_text(
            &value.operation_id,
            "trade_receipt.operation_id",
            MAX_IDEMPOTENCY_KEY_BYTES,
        )?;
        validate_text(
            &value.trade_id,
            "trade_receipt.trade_id",
            MAX_TRADE_ID_BYTES,
        )?;
        if value.new_trade_version == 0 {
            return Err(ProtocolError::InvalidField(
                "trade_receipt.new_trade_version",
            ));
        }
        if value.records.is_empty() || value.records.len() > MAX_TRANSACTION_RECORDS {
            return Err(ProtocolError::InvalidField("trade_receipt.records"));
        }
        if value.ledger_posting_ids.len() > MAX_LEDGER_POSTINGS {
            return Err(ProtocolError::InvalidField(
                "trade_receipt.ledger_posting_ids",
            ));
        }
        if value.outbox_event_ids.len() > MAX_OUTBOX_EVENTS {
            return Err(ProtocolError::InvalidField(
                "trade_receipt.outbox_event_ids",
            ));
        }
        for id in &value.ledger_posting_ids {
            validate_text(
                id,
                "trade_receipt.ledger_posting_id",
                MAX_LEDGER_FIELD_BYTES,
            )?;
        }
        for id in &value.outbox_event_ids {
            validate_text(
                id,
                "trade_receipt.outbox_event_id",
                MAX_IDEMPOTENCY_KEY_BYTES,
            )?;
        }
        if value
            .ledger_posting_ids
            .iter()
            .map(String::as_str)
            .collect::<HashSet<_>>()
            .len()
            != value.ledger_posting_ids.len()
            || value
                .outbox_event_ids
                .iter()
                .map(String::as_str)
                .collect::<HashSet<_>>()
                .len()
                != value.outbox_event_ids.len()
        {
            return Err(ProtocolError::InvalidField("trade_receipt.identifiers"));
        }
        let records = value
            .records
            .into_iter()
            .map(|record| {
                if record.new_revision == 0 {
                    return Err(ProtocolError::InvalidField(
                        "trade_receipt.record.new_revision",
                    ));
                }
                Ok(TransactionRecordReceipt {
                    record: record
                        .record
                        .ok_or(ProtocolError::MissingField("trade_receipt.record"))?
                        .try_into()?,
                    new_revision: Revision(record.new_revision),
                })
            })
            .collect::<Result<Vec<_>, ProtocolError>>()?;
        if records
            .iter()
            .map(|record| &record.record)
            .collect::<HashSet<_>>()
            .len()
            != records.len()
        {
            return Err(ProtocolError::InvalidField("trade_receipt.records"));
        }
        Ok(Self {
            operation_id: value.operation_id,
            trade_id: value.trade_id,
            new_trade_version: Revision(value.new_trade_version),
            state: core_trade_state(value.state)?,
            records,
            ledger_posting_ids: value.ledger_posting_ids,
            outbox_event_ids: value.outbox_event_ids,
            result: value.result,
        })
    }
}

fn validate_text(value: &str, field: &'static str, maximum: usize) -> Result<(), ProtocolError> {
    if value.trim().is_empty() || value.len() > maximum || value.contains('\0') {
        return Err(ProtocolError::InvalidField(field));
    }
    Ok(())
}

fn validate_persisted_u64(value: u64, field: &'static str) -> Result<u64, ProtocolError> {
    if i64::try_from(value).is_err() {
        return Err(ProtocolError::InvalidField(field));
    }
    Ok(value)
}

fn wire_digest(
    bytes: Vec<u8>,
    field: &'static str,
) -> Result<[u8; PRODUCER_DIGEST_BYTES], ProtocolError> {
    bytes
        .try_into()
        .map_err(|_| ProtocolError::InvalidField(field))
}

fn wire_record_receipts(
    records: Vec<wire::MultiTransactionRecordReceipt>,
    field: &'static str,
) -> Result<Vec<TransactionRecordReceipt>, ProtocolError> {
    if records.is_empty() || records.len() > MAX_TRANSACTION_RECORDS {
        return Err(ProtocolError::InvalidField(field));
    }
    let converted = records
        .into_iter()
        .map(|record| {
            if record.new_revision == 0 {
                return Err(ProtocolError::InvalidField(field));
            }
            Ok(TransactionRecordReceipt {
                record: record
                    .record
                    .ok_or(ProtocolError::MissingField(field))?
                    .try_into()?,
                new_revision: Revision(record.new_revision),
            })
        })
        .collect::<Result<Vec<_>, ProtocolError>>()?;
    if converted
        .iter()
        .map(|item| &item.record)
        .collect::<HashSet<_>>()
        .len()
        != converted.len()
    {
        return Err(ProtocolError::InvalidField(field));
    }
    Ok(converted)
}

fn to_wire_record_receipts(
    records: &[TransactionRecordReceipt],
) -> Vec<wire::MultiTransactionRecordReceipt> {
    records
        .iter()
        .map(|item| wire::MultiTransactionRecordReceipt {
            record: Some((&item.record).into()),
            new_revision: item.new_revision.0,
        })
        .collect()
}

impl From<CoreProducerEnforcementMode> for wire::ProducerEnforcementMode {
    fn from(value: CoreProducerEnforcementMode) -> Self {
        match value {
            CoreProducerEnforcementMode::Enforce => Self::Enforce,
            CoreProducerEnforcementMode::ObserveOnly => Self::ObserveOnly,
        }
    }
}

fn core_producer_enforcement_mode(
    value: i32,
) -> Result<CoreProducerEnforcementMode, ProtocolError> {
    match wire::ProducerEnforcementMode::try_from(value).ok() {
        Some(wire::ProducerEnforcementMode::Enforce) => Ok(CoreProducerEnforcementMode::Enforce),
        Some(wire::ProducerEnforcementMode::ObserveOnly) => {
            Ok(CoreProducerEnforcementMode::ObserveOnly)
        }
        Some(wire::ProducerEnforcementMode::Unspecified) | None => {
            Err(ProtocolError::InvalidField("producer.enforcement_mode"))
        }
    }
}

impl From<&CoreProducerStreamState> for wire::ProducerStreamState {
    fn from(value: &CoreProducerStreamState) -> Self {
        Self {
            producer_id: value.producer_id.clone(),
            owner_epoch: value.owner_epoch,
            active_epoch: value.active_epoch,
            retired_through: value.retired_through,
            observed_retired_through: value.observed_retired_through,
            sealed_max_epoch: value.sealed_max_epoch,
            max_unacked_window: value.max_unacked_window,
            enforcement_mode: wire::ProducerEnforcementMode::from(value.enforcement_mode) as i32,
            highest_recorded_seq: value.highest_recorded_seq,
            stream_era: value.stream_era,
        }
    }
}

impl TryFrom<wire::ProducerStreamState> for CoreProducerStreamState {
    type Error = ProtocolError;

    fn try_from(value: wire::ProducerStreamState) -> Result<Self, Self::Error> {
        tiangz_dbproxy_core::validate_producer_id(&value.producer_id)?;
        tiangz_dbproxy_core::validate_positive_persisted_u64(
            value.owner_epoch,
            "producer_stream.owner_epoch",
        )?;
        tiangz_dbproxy_core::validate_positive_persisted_u64(
            value.active_epoch,
            "producer_stream.active_epoch",
        )?;
        validate_persisted_u64(value.retired_through, "producer_stream.retired_through")?;
        validate_persisted_u64(
            value.observed_retired_through,
            "producer_stream.observed_retired_through",
        )?;
        validate_persisted_u64(value.sealed_max_epoch, "producer_stream.sealed_max_epoch")?;
        tiangz_dbproxy_core::validate_max_unacked_window(value.max_unacked_window)?;
        validate_persisted_u64(
            value.highest_recorded_seq,
            "producer_stream.highest_recorded_seq",
        )?;
        // 旧版服务端未写 stream_era（proto3 默认 0）时按 1 兼容解释。
        // Older servers omitting stream_era (proto3 default 0) decode compatibly as era 1.
        let stream_era = if value.stream_era == 0 {
            1
        } else {
            tiangz_dbproxy_core::validate_positive_persisted_u64(
                value.stream_era,
                "producer_stream.stream_era",
            )?;
            value.stream_era
        };
        Ok(Self {
            producer_id: value.producer_id,
            owner_epoch: value.owner_epoch,
            active_epoch: value.active_epoch,
            retired_through: value.retired_through,
            observed_retired_through: value.observed_retired_through,
            sealed_max_epoch: value.sealed_max_epoch,
            max_unacked_window: value.max_unacked_window,
            enforcement_mode: core_producer_enforcement_mode(value.enforcement_mode)?,
            highest_recorded_seq: value.highest_recorded_seq,
            stream_era,
        })
    }
}

impl From<&CoreOpenProducerStreamRequest> for wire::OpenProducerStreamRequest {
    fn from(value: &CoreOpenProducerStreamRequest) -> Self {
        Self {
            producer_id: value.producer_id.clone(),
            owner_epoch: value.owner_epoch,
            max_unacked_window: value.max_unacked_window,
            enforcement_mode: value
                .enforcement_mode
                .map(|mode| wire::ProducerEnforcementMode::from(mode) as i32),
            stream_era: value.stream_era,
        }
    }
}

impl TryFrom<wire::OpenProducerStreamRequest> for CoreOpenProducerStreamRequest {
    type Error = ProtocolError;

    fn try_from(value: wire::OpenProducerStreamRequest) -> Result<Self, Self::Error> {
        let request = Self {
            producer_id: value.producer_id,
            owner_epoch: value.owner_epoch,
            max_unacked_window: value.max_unacked_window,
            enforcement_mode: value
                .enforcement_mode
                .map(core_producer_enforcement_mode)
                .transpose()?,
            stream_era: value.stream_era,
        };
        request.validate_persisted()?;
        Ok(request)
    }
}

impl From<&CoreProducerMultiTransactionalWrite> for wire::WriteProducerMultiTransactionRequest {
    fn from(value: &CoreProducerMultiTransactionalWrite) -> Self {
        Self {
            producer_id: value.producer_id.clone(),
            owner_epoch: value.owner_epoch,
            epoch: value.epoch,
            seq: value.seq,
            request_digest: value.request_digest.to_vec(),
            writes: value.writes.iter().map(Into::into).collect(),
            result: value.result.clone(),
            lease_fences: Vec::new(),
            stream_era: value.stream_era,
        }
    }
}

impl TryFrom<wire::WriteProducerMultiTransactionRequest> for CoreProducerMultiTransactionalWrite {
    type Error = ProtocolError;

    fn try_from(value: wire::WriteProducerMultiTransactionRequest) -> Result<Self, Self::Error> {
        if value.writes.is_empty() || value.writes.len() > MAX_TRANSACTION_RECORDS {
            return Err(ProtocolError::InvalidField(
                "write_producer_multi_transaction.writes",
            ));
        }
        let writes = value
            .writes
            .into_iter()
            .map(TryInto::try_into)
            .collect::<Result<Vec<TransactionalRecordWrite>, _>>()?;
        let request = Self {
            producer_id: value.producer_id,
            owner_epoch: value.owner_epoch,
            epoch: value.epoch,
            seq: value.seq,
            request_digest: wire_digest(
                value.request_digest,
                "write_producer_multi_transaction.request_digest",
            )?,
            writes,
            result: value.result,
            stream_era: value.stream_era,
        };
        request.validate_persisted()?;
        Ok(request)
    }
}

impl From<&CoreProducerMultiTransactionOutcome> for wire::WriteProducerMultiTransactionResponse {
    fn from(value: &CoreProducerMultiTransactionOutcome) -> Self {
        match value {
            CoreProducerMultiTransactionOutcome::Applied {
                operation_id,
                records,
                result,
            } => Self {
                operation_id: operation_id.clone(),
                status: wire::ProducerResultStatus::Applied as i32,
                records: to_wire_record_receipts(records),
                result: result.clone(),
                skip_reason: String::new(),
            },
            CoreProducerMultiTransactionOutcome::Duplicate {
                operation_id,
                records,
                result,
            } => Self {
                operation_id: operation_id.clone(),
                status: wire::ProducerResultStatus::Duplicate as i32,
                records: to_wire_record_receipts(records),
                result: result.clone(),
                skip_reason: String::new(),
            },
            CoreProducerMultiTransactionOutcome::Skipped {
                operation_id,
                reason,
            } => Self {
                operation_id: operation_id.clone(),
                status: wire::ProducerResultStatus::Skipped as i32,
                records: Vec::new(),
                result: Vec::new(),
                skip_reason: reason.clone(),
            },
        }
    }
}

impl TryFrom<wire::WriteProducerMultiTransactionResponse> for CoreProducerMultiTransactionOutcome {
    type Error = ProtocolError;

    fn try_from(value: wire::WriteProducerMultiTransactionResponse) -> Result<Self, Self::Error> {
        validate_text(
            &value.operation_id,
            "write_producer_multi_transaction.operation_id",
            MAX_IDEMPOTENCY_KEY_BYTES,
        )?;
        match wire::ProducerResultStatus::try_from(value.status).ok() {
            Some(wire::ProducerResultStatus::Applied) => Ok(Self::Applied {
                operation_id: value.operation_id,
                records: wire_record_receipts(
                    value.records,
                    "write_producer_multi_transaction.records",
                )?,
                result: value.result,
            }),
            Some(wire::ProducerResultStatus::Duplicate) => Ok(Self::Duplicate {
                operation_id: value.operation_id,
                records: wire_record_receipts(
                    value.records,
                    "write_producer_multi_transaction.records",
                )?,
                result: value.result,
            }),
            Some(wire::ProducerResultStatus::Skipped) => {
                validate_producer_skip_reason(&value.skip_reason)?;
                Ok(Self::Skipped {
                    operation_id: value.operation_id,
                    reason: value.skip_reason,
                })
            }
            Some(wire::ProducerResultStatus::Unspecified) | None => Err(
                ProtocolError::InvalidField("write_producer_multi_transaction.status"),
            ),
        }
    }
}

impl From<&CoreGetProducerStreamResultRequest> for wire::GetProducerStreamResultRequest {
    fn from(value: &CoreGetProducerStreamResultRequest) -> Self {
        Self {
            producer_id: value.producer_id.clone(),
            epoch: value.epoch,
            seq: value.seq,
            owner_epoch: value.owner_epoch,
            stream_era: value.stream_era,
        }
    }
}

impl TryFrom<wire::GetProducerStreamResultRequest> for CoreGetProducerStreamResultRequest {
    type Error = ProtocolError;

    fn try_from(value: wire::GetProducerStreamResultRequest) -> Result<Self, Self::Error> {
        let request = Self {
            producer_id: value.producer_id,
            epoch: value.epoch,
            seq: value.seq,
            owner_epoch: value.owner_epoch,
            stream_era: value.stream_era,
        };
        request.validate_persisted()?;
        Ok(request)
    }
}

impl From<&CoreProducerStreamResultRecord> for wire::ProducerStreamResult {
    fn from(value: &CoreProducerStreamResultRecord) -> Self {
        match &value.outcome {
            CoreProducerStreamResultOutcome::Applied { records, result } => Self {
                operation_id: value.operation_id.clone(),
                producer_id: value.producer_id.clone(),
                epoch: value.epoch,
                seq: value.seq,
                op_kind: value.op_kind.clone(),
                request_digest: value.request_digest.to_vec(),
                status: wire::ProducerResultStatus::Applied as i32,
                records: to_wire_record_receipts(records),
                result: result.clone(),
                skip_reason: String::new(),
            },
            CoreProducerStreamResultOutcome::Skipped { reason } => Self {
                operation_id: value.operation_id.clone(),
                producer_id: value.producer_id.clone(),
                epoch: value.epoch,
                seq: value.seq,
                op_kind: value.op_kind.clone(),
                request_digest: value.request_digest.to_vec(),
                status: wire::ProducerResultStatus::Skipped as i32,
                records: Vec::new(),
                result: Vec::new(),
                skip_reason: reason.clone(),
            },
        }
    }
}

impl TryFrom<wire::ProducerStreamResult> for CoreProducerStreamResultRecord {
    type Error = ProtocolError;

    fn try_from(value: wire::ProducerStreamResult) -> Result<Self, Self::Error> {
        validate_text(
            &value.operation_id,
            "producer_stream_result.operation_id",
            MAX_IDEMPOTENCY_KEY_BYTES,
        )?;
        tiangz_dbproxy_core::validate_producer_id(&value.producer_id)?;
        tiangz_dbproxy_core::validate_positive_persisted_u64(
            value.epoch,
            "producer_stream_result.epoch",
        )?;
        tiangz_dbproxy_core::validate_positive_persisted_u64(
            value.seq,
            "producer_stream_result.seq",
        )?;
        validate_text(&value.op_kind, "producer_stream_result.op_kind", 64)?;
        let request_digest = wire_digest(
            value.request_digest,
            "producer_stream_result.request_digest",
        )?;
        let outcome = match wire::ProducerResultStatus::try_from(value.status).ok() {
            Some(wire::ProducerResultStatus::Applied) => CoreProducerStreamResultOutcome::Applied {
                records: wire_record_receipts(value.records, "producer_stream_result.records")?,
                result: value.result,
            },
            Some(wire::ProducerResultStatus::Skipped) => {
                validate_producer_skip_reason(&value.skip_reason)?;
                CoreProducerStreamResultOutcome::Skipped {
                    reason: value.skip_reason,
                }
            }
            _ => {
                return Err(ProtocolError::InvalidField("producer_stream_result.status"));
            }
        };
        Ok(Self {
            operation_id: value.operation_id,
            producer_id: value.producer_id,
            epoch: value.epoch,
            seq: value.seq,
            op_kind: value.op_kind,
            request_digest,
            outcome,
        })
    }
}

impl From<&CoreSkipProducerStreamSeqRequest> for wire::SkipProducerStreamSeqRequest {
    fn from(value: &CoreSkipProducerStreamSeqRequest) -> Self {
        Self {
            producer_id: value.producer_id.clone(),
            owner_epoch: value.owner_epoch,
            epoch: value.epoch,
            seq: value.seq,
            reason: value.reason.clone(),
            stream_era: value.stream_era,
        }
    }
}

impl TryFrom<wire::SkipProducerStreamSeqRequest> for CoreSkipProducerStreamSeqRequest {
    type Error = ProtocolError;

    fn try_from(value: wire::SkipProducerStreamSeqRequest) -> Result<Self, Self::Error> {
        let request = Self {
            producer_id: value.producer_id,
            owner_epoch: value.owner_epoch,
            epoch: value.epoch,
            seq: value.seq,
            reason: value.reason,
            stream_era: value.stream_era,
        };
        request.validate_persisted()?;
        Ok(request)
    }
}

impl From<&CoreSkipProducerSeqOutcome> for wire::SkipProducerStreamSeqResponse {
    fn from(value: &CoreSkipProducerSeqOutcome) -> Self {
        match value {
            CoreSkipProducerSeqOutcome::Skipped {
                operation_id,
                reason,
            } => Self {
                operation_id: operation_id.clone(),
                status: wire::ProducerResultStatus::Skipped as i32,
                request_digest: Vec::new(),
                records: Vec::new(),
                result: Vec::new(),
                skip_reason: reason.clone(),
            },
            CoreSkipProducerSeqOutcome::AlreadySkipped {
                operation_id,
                reason,
            } => Self {
                operation_id: operation_id.clone(),
                status: wire::ProducerResultStatus::Duplicate as i32,
                request_digest: Vec::new(),
                records: Vec::new(),
                result: Vec::new(),
                skip_reason: reason.clone(),
            },
            CoreSkipProducerSeqOutcome::AlreadyApplied {
                operation_id,
                request_digest,
                records,
                result,
            } => Self {
                operation_id: operation_id.clone(),
                status: wire::ProducerResultStatus::Applied as i32,
                request_digest: request_digest.to_vec(),
                records: to_wire_record_receipts(records),
                result: result.clone(),
                skip_reason: String::new(),
            },
        }
    }
}

impl TryFrom<wire::SkipProducerStreamSeqResponse> for CoreSkipProducerSeqOutcome {
    type Error = ProtocolError;

    fn try_from(value: wire::SkipProducerStreamSeqResponse) -> Result<Self, Self::Error> {
        validate_text(
            &value.operation_id,
            "skip_producer_stream_seq.operation_id",
            MAX_IDEMPOTENCY_KEY_BYTES,
        )?;
        match wire::ProducerResultStatus::try_from(value.status).ok() {
            Some(wire::ProducerResultStatus::Skipped) => {
                validate_producer_skip_reason(&value.skip_reason)?;
                Ok(Self::Skipped {
                    operation_id: value.operation_id,
                    reason: value.skip_reason,
                })
            }
            Some(wire::ProducerResultStatus::Duplicate) => {
                validate_producer_skip_reason(&value.skip_reason)?;
                Ok(Self::AlreadySkipped {
                    operation_id: value.operation_id,
                    reason: value.skip_reason,
                })
            }
            Some(wire::ProducerResultStatus::Applied) => Ok(Self::AlreadyApplied {
                operation_id: value.operation_id,
                request_digest: wire_digest(
                    value.request_digest,
                    "skip_producer_stream_seq.request_digest",
                )?,
                records: wire_record_receipts(value.records, "skip_producer_stream_seq.records")?,
                result: value.result,
            }),
            Some(wire::ProducerResultStatus::Unspecified) | None => Err(
                ProtocolError::InvalidField("skip_producer_stream_seq.status"),
            ),
        }
    }
}

impl From<&CoreAdvanceProducerWatermarkRequest> for wire::AdvanceProducerWatermarkRequest {
    fn from(value: &CoreAdvanceProducerWatermarkRequest) -> Self {
        Self {
            producer_id: value.producer_id.clone(),
            owner_epoch: value.owner_epoch,
            epoch: value.epoch,
            expected_w: value.expected_w,
            new_w: value.new_w,
            stream_era: value.stream_era,
        }
    }
}

impl TryFrom<wire::AdvanceProducerWatermarkRequest> for CoreAdvanceProducerWatermarkRequest {
    type Error = ProtocolError;

    fn try_from(value: wire::AdvanceProducerWatermarkRequest) -> Result<Self, Self::Error> {
        let request = Self {
            producer_id: value.producer_id,
            owner_epoch: value.owner_epoch,
            epoch: value.epoch,
            expected_w: value.expected_w,
            new_w: value.new_w,
            stream_era: value.stream_era,
        };
        request.validate_persisted()?;
        Ok(request)
    }
}

impl From<CoreProducerWatermarkAdvanceOutcome> for wire::AdvanceProducerWatermarkResponse {
    fn from(value: CoreProducerWatermarkAdvanceOutcome) -> Self {
        Self {
            retired_through: value.retired_through,
            observed_retired_through: value.observed_retired_through,
            advanced: value.advanced,
        }
    }
}

impl TryFrom<wire::AdvanceProducerWatermarkResponse> for CoreProducerWatermarkAdvanceOutcome {
    type Error = ProtocolError;

    fn try_from(value: wire::AdvanceProducerWatermarkResponse) -> Result<Self, Self::Error> {
        validate_persisted_u64(
            value.retired_through,
            "advance_producer_watermark.retired_through",
        )?;
        validate_persisted_u64(
            value.observed_retired_through,
            "advance_producer_watermark.observed_retired_through",
        )?;
        Ok(Self {
            retired_through: value.retired_through,
            observed_retired_through: value.observed_retired_through,
            advanced: value.advanced,
        })
    }
}

impl From<&CoreSealProducerEpochRequest> for wire::SealProducerEpochRequest {
    fn from(value: &CoreSealProducerEpochRequest) -> Self {
        Self {
            producer_id: value.producer_id.clone(),
            owner_epoch: value.owner_epoch,
            epoch: value.epoch,
            last_seq: value.last_seq,
            stream_era: value.stream_era,
        }
    }
}

impl TryFrom<wire::SealProducerEpochRequest> for CoreSealProducerEpochRequest {
    type Error = ProtocolError;

    fn try_from(value: wire::SealProducerEpochRequest) -> Result<Self, Self::Error> {
        let request = Self {
            producer_id: value.producer_id,
            owner_epoch: value.owner_epoch,
            epoch: value.epoch,
            last_seq: value.last_seq,
            stream_era: value.stream_era,
        };
        request.validate_persisted()?;
        Ok(request)
    }
}

impl From<CoreProducerEpochSealOutcome> for wire::SealProducerEpochResponse {
    fn from(value: CoreProducerEpochSealOutcome) -> Self {
        Self {
            sealed_max_epoch: value.sealed_max_epoch,
            retired_through: value.retired_through,
            already_sealed: value.already_sealed,
        }
    }
}

impl TryFrom<wire::SealProducerEpochResponse> for CoreProducerEpochSealOutcome {
    type Error = ProtocolError;

    fn try_from(value: wire::SealProducerEpochResponse) -> Result<Self, Self::Error> {
        tiangz_dbproxy_core::validate_positive_persisted_u64(
            value.sealed_max_epoch,
            "seal_producer_epoch.sealed_max_epoch",
        )?;
        validate_persisted_u64(value.retired_through, "seal_producer_epoch.retired_through")?;
        Ok(Self {
            sealed_max_epoch: value.sealed_max_epoch,
            retired_through: value.retired_through,
            already_sealed: value.already_sealed,
        })
    }
}

fn wire_lease_state(state: CoreLeaseState) -> i32 {
    match state {
        CoreLeaseState::Pending => wire::LeaseState::Pending as i32,
        CoreLeaseState::Active => wire::LeaseState::Active as i32,
        CoreLeaseState::Released => wire::LeaseState::Released as i32,
    }
}

fn core_lease_state(raw: i32, field: &'static str) -> Result<CoreLeaseState, ProtocolError> {
    match wire::LeaseState::try_from(raw).ok() {
        Some(wire::LeaseState::Pending) => Ok(CoreLeaseState::Pending),
        Some(wire::LeaseState::Active) => Ok(CoreLeaseState::Active),
        Some(wire::LeaseState::Released) => Ok(CoreLeaseState::Released),
        Some(wire::LeaseState::Unspecified) | None => Err(ProtocolError::InvalidField(field)),
    }
}

impl From<&CoreLeaseFenceToken> for wire::LeaseFenceToken {
    fn from(value: &CoreLeaseFenceToken) -> Self {
        Self {
            resource_type: value.resource_type.clone(),
            resource_id: value.resource_id.clone(),
            authority_era: value.authority_era,
            epoch: value.epoch,
            owner_instance: value.owner_instance.clone(),
        }
    }
}

impl TryFrom<wire::LeaseFenceToken> for CoreLeaseFenceToken {
    type Error = ProtocolError;

    fn try_from(value: wire::LeaseFenceToken) -> Result<Self, Self::Error> {
        let token = Self {
            resource_type: value.resource_type,
            resource_id: value.resource_id,
            authority_era: value.authority_era,
            epoch: value.epoch,
            owner_instance: value.owner_instance,
        };
        token.validate()?;
        Ok(token)
    }
}

/// 将线协议租约写入凭证列表解析并按稳定资源键顺序规范化（去重相同项、拒绝同资源矛盾凭证）。
/// Parses and normalizes wire lease fencing tokens in deterministic resource order.
pub fn parse_wire_lease_fences(
    fences: &[wire::LeaseFenceToken],
) -> Result<Vec<CoreLeaseFenceToken>, ProtocolError> {
    if fences.len() > MAX_LEASE_FENCES {
        return Err(ProtocolError::InvalidField("lease_fences"));
    }
    let parsed = fences
        .iter()
        .cloned()
        .map(CoreLeaseFenceToken::try_from)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(normalize_lease_fences(&parsed)?)
}

/// 将领域租约写入凭证列表编码为线协议格式。
/// Encodes core lease fencing tokens to wire protobuf messages.
pub fn to_wire_lease_fences(fences: &[CoreLeaseFenceToken]) -> Vec<wire::LeaseFenceToken> {
    fences.iter().map(Into::into).collect()
}

impl From<&CoreLeaseRecord> for wire::LeaseRecord {
    fn from(value: &CoreLeaseRecord) -> Self {
        Self {
            tenant_id: value.tenant_id.clone(),
            resource_type: value.resource_type.clone(),
            resource_id: value.resource_id.clone(),
            authority_era: value.authority_era,
            epoch: value.epoch,
            owner_instance: value.owner_instance.clone(),
            state: wire_lease_state(value.state),
            expires_at_unix_ms: value.expires_at_unix_ms,
            revision: value.revision,
            authority_now_unix_ms: value.authority_now_unix_ms,
        }
    }
}

impl TryFrom<wire::LeaseRecord> for CoreLeaseRecord {
    type Error = ProtocolError;

    fn try_from(value: wire::LeaseRecord) -> Result<Self, Self::Error> {
        validate_text(&value.tenant_id, "lease_record.tenant_id", 64)?;
        tiangz_dbproxy_core::validate_lease_resource_type(&value.resource_type)?;
        tiangz_dbproxy_core::validate_lease_resource_id(&value.resource_id)?;
        tiangz_dbproxy_core::validate_positive_lease_u64(
            value.authority_era,
            "lease_record.authority_era",
        )?;
        tiangz_dbproxy_core::validate_positive_lease_u64(value.epoch, "lease_record.epoch")?;
        tiangz_dbproxy_core::validate_lease_owner_instance(&value.owner_instance)?;
        let state = core_lease_state(value.state, "lease_record.state")?;
        validate_persisted_u64(value.expires_at_unix_ms, "lease_record.expires_at_unix_ms")?;
        tiangz_dbproxy_core::validate_positive_lease_u64(value.revision, "lease_record.revision")?;
        validate_persisted_u64(
            value.authority_now_unix_ms,
            "lease_record.authority_now_unix_ms",
        )?;
        Ok(Self {
            tenant_id: value.tenant_id,
            resource_type: value.resource_type,
            resource_id: value.resource_id,
            authority_era: value.authority_era,
            epoch: value.epoch,
            owner_instance: value.owner_instance,
            state,
            expires_at_unix_ms: value.expires_at_unix_ms,
            revision: value.revision,
            authority_now_unix_ms: value.authority_now_unix_ms,
        })
    }
}

impl From<&CoreAcquireLeaseRequest> for wire::AcquireLeaseRequest {
    fn from(value: &CoreAcquireLeaseRequest) -> Self {
        Self {
            resource_type: value.resource_type.clone(),
            resource_id: value.resource_id.clone(),
            owner_instance: value.owner_instance.clone(),
            ttl_ms: value.ttl_ms,
            pending_ttl_ms: value.pending_ttl_ms,
            request_id: value.request_id.clone(),
        }
    }
}

impl TryFrom<wire::AcquireLeaseRequest> for CoreAcquireLeaseRequest {
    type Error = ProtocolError;

    fn try_from(value: wire::AcquireLeaseRequest) -> Result<Self, Self::Error> {
        let request = Self {
            resource_type: value.resource_type,
            resource_id: value.resource_id,
            owner_instance: value.owner_instance,
            ttl_ms: value.ttl_ms,
            pending_ttl_ms: value.pending_ttl_ms,
            request_id: value.request_id,
        };
        request.validate()?;
        Ok(request)
    }
}

impl From<&CoreLeaseMutationOutcome> for wire::AcquireLeaseResponse {
    fn from(value: &CoreLeaseMutationOutcome) -> Self {
        Self {
            lease: Some((&value.lease).into()),
            idempotent_replay: value.idempotent_replay,
        }
    }
}

impl TryFrom<wire::AcquireLeaseResponse> for CoreLeaseMutationOutcome {
    type Error = ProtocolError;

    fn try_from(value: wire::AcquireLeaseResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            lease: value
                .lease
                .ok_or(ProtocolError::MissingField("acquire_lease.lease"))?
                .try_into()?,
            idempotent_replay: value.idempotent_replay,
            takeover_duration_ms: None,
        })
    }
}

impl From<&CoreActivateLeaseRequest> for wire::ActivateLeaseRequest {
    fn from(value: &CoreActivateLeaseRequest) -> Self {
        Self {
            resource_type: value.resource_type.clone(),
            resource_id: value.resource_id.clone(),
            authority_era: value.authority_era,
            epoch: value.epoch,
            owner_instance: value.owner_instance.clone(),
            request_id: value.request_id.clone(),
        }
    }
}

impl TryFrom<wire::ActivateLeaseRequest> for CoreActivateLeaseRequest {
    type Error = ProtocolError;

    fn try_from(value: wire::ActivateLeaseRequest) -> Result<Self, Self::Error> {
        let request = Self {
            resource_type: value.resource_type,
            resource_id: value.resource_id,
            authority_era: value.authority_era,
            epoch: value.epoch,
            owner_instance: value.owner_instance,
            request_id: value.request_id,
        };
        request.validate()?;
        Ok(request)
    }
}

impl From<&CoreLeaseMutationOutcome> for wire::ActivateLeaseResponse {
    fn from(value: &CoreLeaseMutationOutcome) -> Self {
        Self {
            lease: Some((&value.lease).into()),
            idempotent_replay: value.idempotent_replay,
        }
    }
}

impl TryFrom<wire::ActivateLeaseResponse> for CoreLeaseMutationOutcome {
    type Error = ProtocolError;

    fn try_from(value: wire::ActivateLeaseResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            lease: value
                .lease
                .ok_or(ProtocolError::MissingField("activate_lease.lease"))?
                .try_into()?,
            idempotent_replay: value.idempotent_replay,
            takeover_duration_ms: None,
        })
    }
}

impl From<&CoreRenewLeaseRequest> for wire::RenewLeaseRequest {
    fn from(value: &CoreRenewLeaseRequest) -> Self {
        Self {
            resource_type: value.resource_type.clone(),
            resource_id: value.resource_id.clone(),
            authority_era: value.authority_era,
            epoch: value.epoch,
            owner_instance: value.owner_instance.clone(),
            ttl_ms: value.ttl_ms,
            request_id: value.request_id.clone(),
        }
    }
}

impl TryFrom<wire::RenewLeaseRequest> for CoreRenewLeaseRequest {
    type Error = ProtocolError;

    fn try_from(value: wire::RenewLeaseRequest) -> Result<Self, Self::Error> {
        let request = Self {
            resource_type: value.resource_type,
            resource_id: value.resource_id,
            authority_era: value.authority_era,
            epoch: value.epoch,
            owner_instance: value.owner_instance,
            ttl_ms: value.ttl_ms,
            request_id: value.request_id,
        };
        request.validate()?;
        Ok(request)
    }
}

impl From<&CoreLeaseMutationOutcome> for wire::RenewLeaseResponse {
    fn from(value: &CoreLeaseMutationOutcome) -> Self {
        Self {
            lease: Some((&value.lease).into()),
            idempotent_replay: value.idempotent_replay,
        }
    }
}

impl TryFrom<wire::RenewLeaseResponse> for CoreLeaseMutationOutcome {
    type Error = ProtocolError;

    fn try_from(value: wire::RenewLeaseResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            lease: value
                .lease
                .ok_or(ProtocolError::MissingField("renew_lease.lease"))?
                .try_into()?,
            idempotent_replay: value.idempotent_replay,
            takeover_duration_ms: None,
        })
    }
}

impl From<&CoreReleaseLeaseRequest> for wire::ReleaseLeaseRequest {
    fn from(value: &CoreReleaseLeaseRequest) -> Self {
        Self {
            resource_type: value.resource_type.clone(),
            resource_id: value.resource_id.clone(),
            authority_era: value.authority_era,
            epoch: value.epoch,
            owner_instance: value.owner_instance.clone(),
            request_id: value.request_id.clone(),
        }
    }
}

impl TryFrom<wire::ReleaseLeaseRequest> for CoreReleaseLeaseRequest {
    type Error = ProtocolError;

    fn try_from(value: wire::ReleaseLeaseRequest) -> Result<Self, Self::Error> {
        let request = Self {
            resource_type: value.resource_type,
            resource_id: value.resource_id,
            authority_era: value.authority_era,
            epoch: value.epoch,
            owner_instance: value.owner_instance,
            request_id: value.request_id,
        };
        request.validate()?;
        Ok(request)
    }
}

impl From<&CoreLeaseMutationOutcome> for wire::ReleaseLeaseResponse {
    fn from(value: &CoreLeaseMutationOutcome) -> Self {
        Self {
            lease: Some((&value.lease).into()),
            idempotent_replay: value.idempotent_replay,
        }
    }
}

impl TryFrom<wire::ReleaseLeaseResponse> for CoreLeaseMutationOutcome {
    type Error = ProtocolError;

    fn try_from(value: wire::ReleaseLeaseResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            lease: value
                .lease
                .ok_or(ProtocolError::MissingField("release_lease.lease"))?
                .try_into()?,
            idempotent_replay: value.idempotent_replay,
            takeover_duration_ms: None,
        })
    }
}

impl From<&CoreGetLeaseRequest> for wire::GetLeaseRequest {
    fn from(value: &CoreGetLeaseRequest) -> Self {
        Self {
            resource_type: value.resource_type.clone(),
            resource_id: value.resource_id.clone(),
        }
    }
}

impl TryFrom<wire::GetLeaseRequest> for CoreGetLeaseRequest {
    type Error = ProtocolError;

    fn try_from(value: wire::GetLeaseRequest) -> Result<Self, Self::Error> {
        let request = Self {
            resource_type: value.resource_type,
            resource_id: value.resource_id,
        };
        request.validate()?;
        Ok(request)
    }
}

impl From<&CoreGetLeaseOutcome> for wire::GetLeaseResponse {
    fn from(value: &CoreGetLeaseOutcome) -> Self {
        Self {
            lease: value.lease.as_ref().map(Into::into),
            authority_era: value.authority_era,
            authority_writable: value.authority_writable,
            authority_now_unix_ms: value.authority_now_unix_ms,
        }
    }
}

impl TryFrom<wire::GetLeaseResponse> for CoreGetLeaseOutcome {
    type Error = ProtocolError;

    fn try_from(value: wire::GetLeaseResponse) -> Result<Self, Self::Error> {
        tiangz_dbproxy_core::validate_positive_lease_u64(
            value.authority_era,
            "get_lease.authority_era",
        )?;
        validate_persisted_u64(
            value.authority_now_unix_ms,
            "get_lease.authority_now_unix_ms",
        )?;
        Ok(Self {
            lease: value.lease.map(TryInto::try_into).transpose()?,
            authority_era: value.authority_era,
            authority_writable: value.authority_writable,
            authority_now_unix_ms: value.authority_now_unix_ms,
        })
    }
}

impl From<&CoreRotateLeaseAuthorityEraRequest> for wire::RotateLeaseAuthorityEraRequest {
    fn from(value: &CoreRotateLeaseAuthorityEraRequest) -> Self {
        Self {
            reason: value.reason.clone(),
        }
    }
}

impl TryFrom<wire::RotateLeaseAuthorityEraRequest> for CoreRotateLeaseAuthorityEraRequest {
    type Error = ProtocolError;

    fn try_from(value: wire::RotateLeaseAuthorityEraRequest) -> Result<Self, Self::Error> {
        let request = Self {
            reason: value.reason,
        };
        request.validate()?;
        Ok(request)
    }
}

impl From<CoreRotateLeaseAuthorityEraOutcome> for wire::RotateLeaseAuthorityEraResponse {
    fn from(value: CoreRotateLeaseAuthorityEraOutcome) -> Self {
        Self {
            previous_authority_era: value.previous_authority_era,
            new_authority_era: value.new_authority_era,
            invalidated_leases: value.invalidated_leases,
            rotated_at_unix_ms: value.rotated_at_unix_ms,
        }
    }
}

impl TryFrom<wire::RotateLeaseAuthorityEraResponse> for CoreRotateLeaseAuthorityEraOutcome {
    type Error = ProtocolError;

    fn try_from(value: wire::RotateLeaseAuthorityEraResponse) -> Result<Self, Self::Error> {
        tiangz_dbproxy_core::validate_positive_lease_u64(
            value.previous_authority_era,
            "rotate_lease_authority_era.previous_authority_era",
        )?;
        tiangz_dbproxy_core::validate_positive_lease_u64(
            value.new_authority_era,
            "rotate_lease_authority_era.new_authority_era",
        )?;
        validate_persisted_u64(
            value.rotated_at_unix_ms,
            "rotate_lease_authority_era.rotated_at_unix_ms",
        )?;
        Ok(Self {
            previous_authority_era: value.previous_authority_era,
            new_authority_era: value.new_authority_era,
            invalidated_leases: value.invalidated_leases,
            rotated_at_unix_ms: value.rotated_at_unix_ms,
        })
    }
}

impl From<&CoreRotateProducerStreamEraRequest> for wire::RotateProducerStreamEraRequest {
    fn from(value: &CoreRotateProducerStreamEraRequest) -> Self {
        Self {
            reason: value.reason.clone(),
        }
    }
}

impl TryFrom<wire::RotateProducerStreamEraRequest> for CoreRotateProducerStreamEraRequest {
    type Error = ProtocolError;

    fn try_from(value: wire::RotateProducerStreamEraRequest) -> Result<Self, Self::Error> {
        let request = Self {
            reason: value.reason,
        };
        request.validate_persisted()?;
        Ok(request)
    }
}

impl From<CoreRotateProducerStreamEraOutcome> for wire::RotateProducerStreamEraResponse {
    fn from(value: CoreRotateProducerStreamEraOutcome) -> Self {
        Self {
            previous_stream_era: value.previous_stream_era,
            new_stream_era: value.new_stream_era,
            isolated_streams: value.isolated_streams,
            rotated_at_unix_ms: value.rotated_at_unix_ms,
        }
    }
}

impl TryFrom<wire::RotateProducerStreamEraResponse> for CoreRotateProducerStreamEraOutcome {
    type Error = ProtocolError;

    fn try_from(value: wire::RotateProducerStreamEraResponse) -> Result<Self, Self::Error> {
        tiangz_dbproxy_core::validate_positive_persisted_u64(
            value.previous_stream_era,
            "rotate_producer_stream_era.previous_stream_era",
        )?;
        tiangz_dbproxy_core::validate_positive_persisted_u64(
            value.new_stream_era,
            "rotate_producer_stream_era.new_stream_era",
        )?;
        validate_persisted_u64(
            value.rotated_at_unix_ms,
            "rotate_producer_stream_era.rotated_at_unix_ms",
        )?;
        Ok(Self {
            previous_stream_era: value.previous_stream_era,
            new_stream_era: value.new_stream_era,
            isolated_streams: value.isolated_streams,
            rotated_at_unix_ms: value.rotated_at_unix_ms,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    #[tokio::test]
    async fn frame_round_trip_preserves_message() {
        let (mut writer, mut reader) = duplex(4096);
        let expected = wire::ClientFrame {
            body: Some(wire::client_frame::Body::Hello(wire::ClientHello {
                protocol_version: PROTOCOL_VERSION,
                protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                auth_token: "test-token".to_string(),
                client_name: "protocol-test".to_string(),
                capabilities: vec![tiangz_dbproxy_core::PRODUCER_WATERMARK_CAPABILITY.to_string()],
                required_capabilities: Vec::new(),
            })),
        };
        write_message(&mut writer, &expected, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap();
        let actual = read_message::<_, wire::ClientFrame>(&mut reader, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn oversized_frame_is_rejected_before_allocation() {
        let (mut writer, mut reader) = duplex(16);
        writer.write_all(&1024_u32.to_be_bytes()).await.unwrap();
        let error = read_message::<_, wire::ClientFrame>(&mut reader, 64)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            ProtocolError::InvalidFrameLength {
                length: 1024,
                maximum: 64
            }
        ));
    }

    #[test]
    fn protocol_fingerprint_compatibility_is_explicit_and_bounded() {
        assert!(is_compatible_protocol_fingerprint(PROTOCOL_FINGERPRINT));
        assert!(is_compatible_protocol_fingerprint(
            PRE_PRODUCER_STREAM_ERA_PROTOCOL_FINGERPRINT_V2
        ));
        assert!(is_compatible_protocol_fingerprint(
            PRE_LEASE_FENCING_PROTOCOL_FINGERPRINT_V2
        ));
        assert!(is_compatible_protocol_fingerprint(
            PRE_PRODUCER_WATERMARK_PROTOCOL_FINGERPRINT_V2
        ));
        assert!(is_compatible_protocol_fingerprint(
            LEGACY_PROTOCOL_FINGERPRINT_V2
        ));
        assert!(is_compatible_protocol_fingerprint(
            PRE_AUTHORITATIVE_PROTOCOL_FINGERPRINT_V2
        ));
        assert!(!is_compatible_protocol_fingerprint("unknown"));
    }

    #[test]
    fn oversized_record_key_is_rejected_during_conversion() {
        let error = CoreRecordKey::try_from(wire::RecordKey {
            namespace: "player".to_string(),
            key: "x".repeat(MAX_RECORD_KEY_BYTES + 1),
        })
        .unwrap_err();
        assert!(matches!(error, ProtocolError::InvalidField("record.key")));
    }

    #[test]
    fn trade_receipt_rejects_duplicate_untrusted_identifiers() {
        let receipt = wire::TradeReceipt {
            operation_id: "operation-1".to_string(),
            trade_id: "trade-1".to_string(),
            new_trade_version: 1,
            state: wire::TradeState::Escrowed as i32,
            records: vec![wire::MultiTransactionRecordReceipt {
                record: Some(wire::RecordKey {
                    namespace: "wallet".to_string(),
                    key: "buyer".to_string(),
                }),
                new_revision: 1,
            }],
            ledger_posting_ids: vec!["posting-1".to_string(), "posting-1".to_string()],
            outbox_event_ids: Vec::new(),
            result: Vec::new(),
        };
        assert!(matches!(
            CoreTradeReceipt::try_from(receipt),
            Err(ProtocolError::InvalidField("trade_receipt.identifiers"))
        ));
    }

    #[test]
    fn wire_conversion_rejects_nul_text_and_overflow_timestamps() {
        assert!(matches!(
            CoreRecordKey::try_from(wire::RecordKey {
                namespace: "player".to_string(),
                key: "1001\0bad".to_string(),
            }),
            Err(ProtocolError::InvalidField("record.key"))
        ));
        assert!(matches!(
            SnapshotWrite::try_from(wire::SaveSnapshotRequest {
                request_id: "req-1".to_string(),
                record: Some(wire::RecordKey {
                    namespace: "player".to_string(),
                    key: "1001".to_string(),
                }),
                schema: "player.snapshot".to_string(),
                schema_version: 1,
                payload: vec![0, 1, 2],
                expected_revision: None,
                updated_at_unix_ms: (i64::MAX as u64) + 1,
                lease_fences: Vec::new(),
            }),
            Err(ProtocolError::InvalidField(
                "save_snapshot.updated_at_unix_ms"
            ))
        ));
    }
}
