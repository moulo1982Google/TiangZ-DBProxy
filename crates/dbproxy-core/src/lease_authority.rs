//! 跨机器租约控制面（LeaseAuthority）与 DBProxy 通用写入凭证（LeaseFenceToken）稳定契约。
//! Stable domain contract for cross-machine LeaseAuthority and DBProxy generic write fencing tokens.
//!
//! 租户由已认证连接绑定；资源键为 `(tenant_id, resource_type, resource_id)`。
//! 租约代次 `epoch` 在资源内持久单调递增，释放与过期保留最后代次绝不归零；
//! 权威代次 `authority_era` 在备份恢复或权威重建时单调旋转，使旧权威一切凭证立即失效。
//! Tenant identity is bound by the authenticated connection; resource keys are
//! `(tenant_id, resource_type, resource_id)`. Resource `epoch` is strictly monotonic and never
//! reset on release/expiry; `authority_era` rotates monotonically on backup recovery to fence
//! all stale credentials from a prior authority instance.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{StoreError, validate_persisted_i64, validate_persisted_text};

/// 握手与协议能力协商标识：启用跨机器租约与同事务写入凭证校验。
/// Handshake capability identifier for cross-machine lease authority and same-transaction write fencing.
pub const LEASE_FENCING_CAPABILITY: &str = "lease_fencing_v1";

/// 单条受保护写最多携带的租约凭证数上限。
/// Maximum number of `LeaseFenceToken` entries allowed on one protected write.
pub const MAX_LEASE_FENCES: usize = 32;

/// `resource_type` 最大 UTF-8 字节数。 / Maximum UTF-8 byte length of `resource_type`.
pub const MAX_LEASE_RESOURCE_TYPE_BYTES: usize = 128;

/// `resource_id` 最大 UTF-8 字节数。 / Maximum UTF-8 byte length of `resource_id`.
pub const MAX_LEASE_RESOURCE_ID_BYTES: usize = 256;

/// `owner_instance` 最大 UTF-8 字节数。 / Maximum UTF-8 byte length of `owner_instance`.
pub const MAX_LEASE_OWNER_INSTANCE_BYTES: usize = 256;

/// 租约幂等请求号 `request_id` 最大 UTF-8 字节数。 / Maximum UTF-8 byte length of lease `request_id`.
pub const MAX_LEASE_REQUEST_ID_BYTES: usize = 256;

/// 权威代次旋转原因 `reason` 最大 UTF-8 字节数。 / Maximum UTF-8 byte length of authority era rotation `reason`.
pub const MAX_LEASE_ROTATION_REASON_BYTES: usize = 256;

/// 单次租约授权或续租允许的最大租期（毫秒，1 小时）。
/// Maximum permitted TTL for a lease acquisition or renewal in milliseconds (1 hour).
pub const MAX_LEASE_TTL_MS: u64 = 3_600_000;

/// 租约请求参数摘要固定字节数（SHA-256）。 / Fixed byte length of canonical lease request digests (SHA-256).
pub const LEASE_REQUEST_DIGEST_BYTES: usize = 32;

const LEASE_DIGEST_DOMAIN_V1: &[u8] = b"tz.dbproxy.lease_request_digest.v1\0";

/// 租约生命周期状态。 / Lifecycle state of an authoritative resource lease.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaseState {
    Pending,
    Active,
    Released,
}

impl LeaseState {
    /// 返回写入 PostgreSQL 的规范字符串。 / Returns the canonical PostgreSQL string value.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Active => "active",
            Self::Released => "released",
        }
    }

    /// 从持久化字符串解析状态。 / Parses a persisted lease state string.
    pub fn parse_str(raw: &str) -> Result<Self, StoreError> {
        match raw {
            "pending" => Ok(Self::Pending),
            "active" => Ok(Self::Active),
            "released" => Ok(Self::Released),
            _ => Err(StoreError::InvalidField("invalid lease state")),
        }
    }
}

/// 租约控制面幂等操作种类。 / Idempotent operation kind recorded in `dbproxy_lease_requests`.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaseRequestKind {
    Acquire,
    Activate,
    Renew,
    Release,
}

impl LeaseRequestKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Acquire => "acquire",
            Self::Activate => "activate",
            Self::Renew => "renew",
            Self::Release => "release",
        }
    }

    pub fn parse_str(raw: &str) -> Result<Self, StoreError> {
        match raw {
            "acquire" => Ok(Self::Acquire),
            "activate" => Ok(Self::Activate),
            "renew" => Ok(Self::Renew),
            "release" => Ok(Self::Release),
            _ => Err(StoreError::InvalidField("invalid lease request op_kind")),
        }
    }
}

/// 受保护写携带的通用租约写入凭证（不含业务领域类型）。
/// Generic write-fencing credential attached to protected DBProxy writes.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct LeaseFenceToken {
    pub resource_type: String,
    pub resource_id: String,
    pub authority_era: u64,
    pub epoch: u64,
    pub owner_instance: String,
}

impl LeaseFenceToken {
    /// 校验写入凭证所有持久化文本和正整数 `BIGINT` 上界约束。
    /// Validates text fields and positive `BIGINT` bounds for one write-fencing token.
    pub fn validate(&self) -> Result<(), StoreError> {
        validate_lease_resource_type(&self.resource_type)?;
        validate_lease_resource_id(&self.resource_id)?;
        validate_positive_lease_u64(self.authority_era, "lease_fence.authority_era")?;
        validate_positive_lease_u64(self.epoch, "lease_fence.epoch")?;
        validate_lease_owner_instance(&self.owner_instance)?;
        Ok(())
    }
}

/// 租约权威记录快照。 / Authoritative resource lease record returned by `LeaseAuthority`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LeaseRecord {
    pub tenant_id: String,
    pub resource_type: String,
    pub resource_id: String,
    pub authority_era: u64,
    pub epoch: u64,
    pub owner_instance: String,
    pub state: LeaseState,
    pub expires_at_unix_ms: u64,
    pub revision: u64,
    /// 权威端在执行该读取/变更事务时的服务器时钟（毫秒），调用方据此计算本地保守截止点。
    /// Authority clock timestamp (ms) observed during the transaction so callers avoid wall-clock skew.
    pub authority_now_unix_ms: u64,
}

impl LeaseRecord {
    /// 将当前权威租约转换为供 DBProxy 受保护写使用的 `LeaseFenceToken`。
    /// Converts this lease record into a [`LeaseFenceToken`] for DBProxy protected writes.
    pub fn fence_token(&self) -> LeaseFenceToken {
        LeaseFenceToken {
            resource_type: self.resource_type.clone(),
            resource_id: self.resource_id.clone(),
            authority_era: self.authority_era,
            epoch: self.epoch,
            owner_instance: self.owner_instance.clone(),
        }
    }
}

/// 租约变更原语（Acquire / Activate / Renew / Release）的返回结果。
/// Outcome of one mutating lease primitive (`Acquire`, `Activate`, `Renew`, `Release`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LeaseMutationOutcome {
    pub lease: LeaseRecord,
    pub idempotent_replay: bool,
    /// 接管激活耗时（仅当 `ActivateLease` 首次激活 `epoch > 1` 时由权威端计算并用于低基数指标观测）。
    /// Handover duration in milliseconds observed on fresh `ActivateLease` for `epoch > 1` (metrics only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub takeover_duration_ms: Option<u64>,
}

/// `GetLease` 查询返回结果，包含当前权威代次、可写状态与权威时钟。
/// Outcome of `GetLease`, including current authority era, writability, and authoritative clock.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GetLeaseOutcome {
    pub lease: Option<LeaseRecord>,
    pub authority_era: u64,
    pub authority_writable: bool,
    pub authority_now_unix_ms: u64,
}

/// 备份恢复独立旋转权威代次的结果。 / Result of rotating the tenant's `authority_era`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RotateLeaseAuthorityEraOutcome {
    pub previous_authority_era: u64,
    pub new_authority_era: u64,
    pub invalidated_leases: u64,
    pub rotated_at_unix_ms: u64,
}

/// `AcquireLease` 请求参数。 / Parameters for `AcquireLease`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AcquireLeaseRequest {
    pub resource_type: String,
    pub resource_id: String,
    pub owner_instance: String,
    pub ttl_ms: u64,
    pub pending_ttl_ms: u64,
    pub request_id: String,
}

impl AcquireLeaseRequest {
    pub fn validate(&self) -> Result<(), StoreError> {
        validate_lease_resource_type(&self.resource_type)?;
        validate_lease_resource_id(&self.resource_id)?;
        validate_lease_owner_instance(&self.owner_instance)?;
        validate_lease_ttl_ms(self.ttl_ms, "acquire_lease.ttl_ms")?;
        validate_lease_ttl_ms(self.pending_ttl_ms, "acquire_lease.pending_ttl_ms")?;
        validate_lease_request_id(&self.request_id)?;
        Ok(())
    }

    pub fn request_digest(&self, tenant_id: &str) -> [u8; LEASE_REQUEST_DIGEST_BYTES] {
        let mut hasher = Sha256::new();
        hasher.update(LEASE_DIGEST_DOMAIN_V1);
        update_len_prefixed(&mut hasher, LeaseRequestKind::Acquire.as_str());
        update_len_prefixed(&mut hasher, tenant_id);
        update_len_prefixed(&mut hasher, &self.resource_type);
        update_len_prefixed(&mut hasher, &self.resource_id);
        update_len_prefixed(&mut hasher, &self.owner_instance);
        hasher.update(self.ttl_ms.to_be_bytes());
        hasher.update(self.pending_ttl_ms.to_be_bytes());
        update_len_prefixed(&mut hasher, &self.request_id);
        hasher.finalize().into()
    }
}

/// `ActivateLease` 请求参数。 / Parameters for `ActivateLease`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ActivateLeaseRequest {
    pub resource_type: String,
    pub resource_id: String,
    pub authority_era: u64,
    pub epoch: u64,
    pub owner_instance: String,
    pub request_id: String,
}

impl ActivateLeaseRequest {
    pub fn validate(&self) -> Result<(), StoreError> {
        validate_lease_resource_type(&self.resource_type)?;
        validate_lease_resource_id(&self.resource_id)?;
        validate_positive_lease_u64(self.authority_era, "activate_lease.authority_era")?;
        validate_positive_lease_u64(self.epoch, "activate_lease.epoch")?;
        validate_lease_owner_instance(&self.owner_instance)?;
        validate_lease_request_id(&self.request_id)?;
        Ok(())
    }

    pub fn request_digest(&self, tenant_id: &str) -> [u8; LEASE_REQUEST_DIGEST_BYTES] {
        let mut hasher = Sha256::new();
        hasher.update(LEASE_DIGEST_DOMAIN_V1);
        update_len_prefixed(&mut hasher, LeaseRequestKind::Activate.as_str());
        update_len_prefixed(&mut hasher, tenant_id);
        update_len_prefixed(&mut hasher, &self.resource_type);
        update_len_prefixed(&mut hasher, &self.resource_id);
        hasher.update(self.authority_era.to_be_bytes());
        hasher.update(self.epoch.to_be_bytes());
        update_len_prefixed(&mut hasher, &self.owner_instance);
        update_len_prefixed(&mut hasher, &self.request_id);
        hasher.finalize().into()
    }
}

/// `RenewLease` 请求参数。 / Parameters for `RenewLease`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RenewLeaseRequest {
    pub resource_type: String,
    pub resource_id: String,
    pub authority_era: u64,
    pub epoch: u64,
    pub owner_instance: String,
    pub ttl_ms: u64,
    pub request_id: String,
}

impl RenewLeaseRequest {
    pub fn validate(&self) -> Result<(), StoreError> {
        validate_lease_resource_type(&self.resource_type)?;
        validate_lease_resource_id(&self.resource_id)?;
        validate_positive_lease_u64(self.authority_era, "renew_lease.authority_era")?;
        validate_positive_lease_u64(self.epoch, "renew_lease.epoch")?;
        validate_lease_owner_instance(&self.owner_instance)?;
        validate_lease_ttl_ms(self.ttl_ms, "renew_lease.ttl_ms")?;
        validate_lease_request_id(&self.request_id)?;
        Ok(())
    }

    pub fn request_digest(&self, tenant_id: &str) -> [u8; LEASE_REQUEST_DIGEST_BYTES] {
        let mut hasher = Sha256::new();
        hasher.update(LEASE_DIGEST_DOMAIN_V1);
        update_len_prefixed(&mut hasher, LeaseRequestKind::Renew.as_str());
        update_len_prefixed(&mut hasher, tenant_id);
        update_len_prefixed(&mut hasher, &self.resource_type);
        update_len_prefixed(&mut hasher, &self.resource_id);
        hasher.update(self.authority_era.to_be_bytes());
        hasher.update(self.epoch.to_be_bytes());
        update_len_prefixed(&mut hasher, &self.owner_instance);
        hasher.update(self.ttl_ms.to_be_bytes());
        update_len_prefixed(&mut hasher, &self.request_id);
        hasher.finalize().into()
    }
}

/// `ReleaseLease` 请求参数。 / Parameters for `ReleaseLease`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReleaseLeaseRequest {
    pub resource_type: String,
    pub resource_id: String,
    pub authority_era: u64,
    pub epoch: u64,
    pub owner_instance: String,
    pub request_id: String,
}

impl ReleaseLeaseRequest {
    pub fn validate(&self) -> Result<(), StoreError> {
        validate_lease_resource_type(&self.resource_type)?;
        validate_lease_resource_id(&self.resource_id)?;
        validate_positive_lease_u64(self.authority_era, "release_lease.authority_era")?;
        validate_positive_lease_u64(self.epoch, "release_lease.epoch")?;
        validate_lease_owner_instance(&self.owner_instance)?;
        validate_lease_request_id(&self.request_id)?;
        Ok(())
    }

    pub fn request_digest(&self, tenant_id: &str) -> [u8; LEASE_REQUEST_DIGEST_BYTES] {
        let mut hasher = Sha256::new();
        hasher.update(LEASE_DIGEST_DOMAIN_V1);
        update_len_prefixed(&mut hasher, LeaseRequestKind::Release.as_str());
        update_len_prefixed(&mut hasher, tenant_id);
        update_len_prefixed(&mut hasher, &self.resource_type);
        update_len_prefixed(&mut hasher, &self.resource_id);
        hasher.update(self.authority_era.to_be_bytes());
        hasher.update(self.epoch.to_be_bytes());
        update_len_prefixed(&mut hasher, &self.owner_instance);
        update_len_prefixed(&mut hasher, &self.request_id);
        hasher.finalize().into()
    }
}

/// `GetLease` 请求参数。 / Parameters for `GetLease`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GetLeaseRequest {
    pub resource_type: String,
    pub resource_id: String,
}

impl GetLeaseRequest {
    pub fn validate(&self) -> Result<(), StoreError> {
        validate_lease_resource_type(&self.resource_type)?;
        validate_lease_resource_id(&self.resource_id)?;
        Ok(())
    }
}

/// `RotateLeaseAuthorityEra` 请求参数。 / Parameters for `RotateLeaseAuthorityEra`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RotateLeaseAuthorityEraRequest {
    pub reason: String,
}

impl RotateLeaseAuthorityEraRequest {
    pub fn validate(&self) -> Result<(), StoreError> {
        validate_lease_rotation_reason(&self.reason)
    }
}

/// 校验并按稳定字典序 `(resource_type, resource_id)` 规范化写入凭证集合；
/// 完全相同的重复凭证自动去重，同一资源出现矛盾凭证立即返回 `InvalidField` 错误，确保多资源锁序确定且防死锁。
/// Validates and normalizes write-fencing tokens in deterministic `(resource_type, resource_id)`
/// byte order, deduplicating identical entries and rejecting conflicting tokens for the same resource.
pub fn normalize_lease_fences(
    fences: &[LeaseFenceToken],
) -> Result<Vec<LeaseFenceToken>, StoreError> {
    if fences.len() > MAX_LEASE_FENCES {
        return Err(StoreError::InvalidField(
            "lease_fences exceeds MAX_LEASE_FENCES",
        ));
    }
    let mut normalized = Vec::with_capacity(fences.len());
    for fence in fences {
        fence.validate()?;
        normalized.push(fence.clone());
    }
    normalized.sort_by(|left, right| {
        left.resource_type
            .cmp(&right.resource_type)
            .then_with(|| left.resource_id.cmp(&right.resource_id))
            .then_with(|| left.authority_era.cmp(&right.authority_era))
            .then_with(|| left.epoch.cmp(&right.epoch))
            .then_with(|| left.owner_instance.cmp(&right.owner_instance))
    });
    normalized.dedup();
    for pair in normalized.windows(2) {
        if pair[0].resource_type == pair[1].resource_type
            && pair[0].resource_id == pair[1].resource_id
        {
            return Err(StoreError::InvalidField(
                "lease_fences contains conflicting tokens for the same resource",
            ));
        }
    }
    Ok(normalized)
}

pub fn validate_lease_resource_type(value: &str) -> Result<(), StoreError> {
    validate_persisted_text(
        value,
        StoreError::InvalidField("lease resource_type is empty"),
        "lease resource_type contains NUL",
    )?;
    if value.len() > MAX_LEASE_RESOURCE_TYPE_BYTES {
        return Err(StoreError::InvalidField(
            "lease resource_type exceeds max length",
        ));
    }
    Ok(())
}

pub fn validate_lease_resource_id(value: &str) -> Result<(), StoreError> {
    validate_persisted_text(
        value,
        StoreError::InvalidField("lease resource_id is empty"),
        "lease resource_id contains NUL",
    )?;
    if value.len() > MAX_LEASE_RESOURCE_ID_BYTES {
        return Err(StoreError::InvalidField(
            "lease resource_id exceeds max length",
        ));
    }
    Ok(())
}

pub fn validate_lease_owner_instance(value: &str) -> Result<(), StoreError> {
    validate_persisted_text(
        value,
        StoreError::InvalidField("lease owner_instance is empty"),
        "lease owner_instance contains NUL",
    )?;
    if value.len() > MAX_LEASE_OWNER_INSTANCE_BYTES {
        return Err(StoreError::InvalidField(
            "lease owner_instance exceeds max length",
        ));
    }
    Ok(())
}

pub fn validate_lease_request_id(value: &str) -> Result<(), StoreError> {
    validate_persisted_text(
        value,
        StoreError::EmptyRequestId,
        "lease request_id contains NUL",
    )?;
    if value.len() > MAX_LEASE_REQUEST_ID_BYTES {
        return Err(StoreError::InvalidField(
            "lease request_id exceeds max length",
        ));
    }
    Ok(())
}

pub fn validate_lease_rotation_reason(value: &str) -> Result<(), StoreError> {
    validate_persisted_text(
        value,
        StoreError::InvalidField("lease authority rotation reason is empty"),
        "lease authority rotation reason contains NUL",
    )?;
    if value.len() > MAX_LEASE_ROTATION_REASON_BYTES {
        return Err(StoreError::InvalidField(
            "lease authority rotation reason exceeds max length",
        ));
    }
    Ok(())
}

pub fn validate_positive_lease_u64(value: u64, field: &'static str) -> Result<i64, StoreError> {
    if value == 0 {
        return Err(StoreError::InvalidField(field));
    }
    validate_persisted_i64(value, field)
}

pub fn validate_lease_ttl_ms(value: u64, field: &'static str) -> Result<i64, StoreError> {
    if value == 0 || value > MAX_LEASE_TTL_MS {
        return Err(StoreError::InvalidField(field));
    }
    validate_persisted_i64(value, field)
}

fn update_len_prefixed(hasher: &mut Sha256, value: &str) {
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_lease_fences_sorts_deduplicates_and_rejects_conflicts() {
        let token_b = LeaseFenceToken {
            resource_type: "map_instance".into(),
            resource_id: "map-2".into(),
            authority_era: 1,
            epoch: 3,
            owner_instance: "game-2#boot-1".into(),
        };
        let token_a = LeaseFenceToken {
            resource_type: "map_instance".into(),
            resource_id: "map-1".into(),
            authority_era: 1,
            epoch: 2,
            owner_instance: "game-1#boot-1".into(),
        };
        let normalized =
            normalize_lease_fences(&[token_b.clone(), token_a.clone(), token_b.clone()]).unwrap();
        assert_eq!(normalized, vec![token_a.clone(), token_b.clone()]);

        let conflicting = LeaseFenceToken {
            epoch: 9,
            ..token_a.clone()
        };
        assert!(normalize_lease_fences(&[token_a, conflicting]).is_err());
    }

    #[test]
    fn request_digests_distinguish_op_kinds_and_parameters() {
        let acq_a = AcquireLeaseRequest {
            resource_type: "map_instance".into(),
            resource_id: "zone-1".into(),
            owner_instance: "proc-a".into(),
            ttl_ms: 10_000,
            pending_ttl_ms: 2_000,
            request_id: "req-1".into(),
        };
        let acq_b = AcquireLeaseRequest {
            ttl_ms: 20_000,
            ..acq_a.clone()
        };
        assert_ne!(
            acq_a.request_digest("tenant-a"),
            acq_b.request_digest("tenant-a")
        );
        assert_ne!(
            acq_a.request_digest("tenant-a"),
            acq_a.request_digest("tenant-b")
        );
    }

    #[test]
    fn validation_rejects_nul_zero_and_oversized_fields() {
        assert!(validate_lease_resource_type("").is_err());
        assert!(validate_lease_resource_type("bad\0type").is_err());
        assert!(validate_lease_resource_id(&"a".repeat(MAX_LEASE_RESOURCE_ID_BYTES + 1)).is_err());
        assert!(validate_lease_ttl_ms(0, "ttl_ms").is_err());
        assert!(validate_lease_ttl_ms(MAX_LEASE_TTL_MS + 1, "ttl_ms").is_err());
        assert!(validate_positive_lease_u64(0, "epoch").is_err());
        assert!(validate_positive_lease_u64(i64::MAX as u64 + 1, "epoch").is_err());
    }
}
