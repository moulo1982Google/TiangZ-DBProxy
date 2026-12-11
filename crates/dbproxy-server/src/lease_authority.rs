//! 跨机器租约控制面（LeaseAuthority）的内存权威实现、纯 PostgreSQL 权威后端与独立服务入口。
//! In-memory authoritative lease store, PostgreSQL-only authority backend, and standalone `LeaseAuthorityService`.

use std::{
    collections::{HashMap, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use tiangz_dbproxy_core::{
    AcquireLeaseRequest, ActivateLeaseRequest, GetLeaseOutcome, GetLeaseRequest,
    LEASE_FENCING_CAPABILITY, LEASE_REQUEST_DIGEST_BYTES, LeaseFenceToken, LeaseMutationOutcome,
    LeaseRecord, LeaseRequestKind, LeaseState, RecordKey, ReleaseLeaseRequest, RenewLeaseRequest,
    RotateLeaseAuthorityEraOutcome, RotateLeaseAuthorityEraRequest, SnapshotEnvelope,
    SnapshotWrite, SnapshotWriteOutcome, StoreError, TransactionReceipt, TransactionalWrite,
    TransactionalWriteOutcome, normalize_lease_fences, validate_persisted_text,
};
use tiangz_dbproxy_storage::{
    DEFAULT_LEASE_REQUEST_PURGE_BATCH_SIZE, DEFAULT_LEASE_REQUEST_PURGE_INTERVAL_SECS,
    DEFAULT_LEASE_REQUEST_RETENTION_SECS, MAX_LEASE_REQUEST_PURGE_BATCH_SIZE,
    PostgresSnapshotStore, StorageError, validate_lease_request_purge_batch_size,
};
use tokio::{
    sync::{Mutex, MutexGuard, watch},
    time::sleep,
};

use crate::{
    BackendError, DbProxyBackend, DbProxyMetrics, DbProxyServer, ServerConfig, ServerError,
    TenantBackend,
};

/// DBProxy 服务运行模式：完整数据面+控制面，或仅暴露租约控制面（独立 LeaseAuthority 服务）。
/// DBProxy service mode: full data+control plane or dedicated lease-authority-only control plane.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum DbProxyServiceMode {
    /// 默认完整模式：同时提供数据面写入与租约控制面能力。
    /// Default full mode serving both data-plane persistence and lease control-plane RPCs.
    #[default]
    Full,
    /// 独立租约控制面模式：仅开放租约原语，显式拒绝一切数据面读写 RPC。
    /// Dedicated lease-authority mode serving only lease RPCs and rejecting data-plane RPCs.
    LeaseAuthorityOnly,
}

#[derive(Clone, Debug)]
struct MemoryTenantAuthority {
    authority_era: u64,
    writable: bool,
    last_rotation_reason: String,
    last_rotated_at_unix_ms: u64,
}

impl Default for MemoryTenantAuthority {
    fn default() -> Self {
        Self {
            authority_era: 1,
            writable: true,
            last_rotation_reason: "initial".to_string(),
            last_rotated_at_unix_ms: 0,
        }
    }
}

#[derive(Clone, Debug)]
struct MemoryLeaseRow {
    authority_era: u64,
    epoch: u64,
    owner_instance: String,
    state: LeaseState,
    ttl_ms: u64,
    expires_at_unix_ms: u64,
    acquired_at_unix_ms: u64,
    revision: u64,
}

impl MemoryLeaseRow {
    fn to_record(
        &self,
        tenant_id: &str,
        resource_type: &str,
        resource_id: &str,
        authority_now_unix_ms: u64,
    ) -> LeaseRecord {
        LeaseRecord {
            tenant_id: tenant_id.to_string(),
            resource_type: resource_type.to_string(),
            resource_id: resource_id.to_string(),
            authority_era: self.authority_era,
            epoch: self.epoch,
            owner_instance: self.owner_instance.clone(),
            state: self.state,
            expires_at_unix_ms: self.expires_at_unix_ms,
            revision: self.revision,
            authority_now_unix_ms,
        }
    }
}

#[derive(Clone, Debug)]
struct MemoryLeaseRequestReceipt {
    op_kind: LeaseRequestKind,
    request_digest: [u8; LEASE_REQUEST_DIGEST_BYTES],
    result_authority_era: u64,
    result_epoch: u64,
    result_owner_instance: String,
    result_expires_at_unix_ms: u64,
    result_revision: u64,
    created_at_unix_ms: u64,
}

/// 内存租约权威状态（供 `MemoryBackend` 与独立 `LeaseAuthorityService` 共享同一线性化临界区）。
/// Linearizable in-memory lease state shared between `MemoryBackend` and standalone `LeaseAuthorityService`.
#[derive(Clone, Debug, Default)]
pub struct MemoryLeaseState {
    authorities: HashMap<String, MemoryTenantAuthority>,
    leases: HashMap<(String, String, String), MemoryLeaseRow>,
    requests: HashMap<(String, String, String, String), MemoryLeaseRequestReceipt>,
}

impl MemoryLeaseState {
    /// 校验租约权威当前在全局及租户维度均处于可写主状态；不可写时立即失败闭环。
    /// Verifies both global and per-tenant authority writability, failing closed when non-writable.
    pub(crate) fn ensure_authority_writable(
        &self,
        tenant_id: &str,
        global_writable: bool,
    ) -> Result<(), StoreError> {
        if !global_writable {
            return Err(StoreError::LeaseAuthorityUnavailable {
                reason: "lease authority is marked read-only locally".to_string(),
            });
        }
        if let Some(auth) = self.authorities.get(tenant_id)
            && !auth.writable
        {
            return Err(StoreError::LeaseAuthorityUnavailable {
                reason: "tenant lease authority is marked non-writable".to_string(),
            });
        }
        Ok(())
    }

    /// 校验一组规范化写入凭证在当前权威快照下是否全部处于有效活跃未过期状态。
    /// Verifies that every normalized fence token matches an active, unexpired authoritative lease.
    pub(crate) fn verify_fences(
        &self,
        tenant_id: &str,
        normalized_fences: &[LeaseFenceToken],
        global_writable: bool,
        now_unix_ms: u64,
    ) -> Result<(), StoreError> {
        if normalized_fences.is_empty() {
            return Ok(());
        }
        self.ensure_authority_writable(tenant_id, global_writable)?;
        let current_era = self
            .authorities
            .get(tenant_id)
            .map_or(1, |auth| auth.authority_era);
        for token in normalized_fences {
            let key = (
                tenant_id.to_string(),
                token.resource_type.clone(),
                token.resource_id.clone(),
            );
            let Some(row) = self.leases.get(&key) else {
                return Err(StoreError::LeaseFenced {
                    resource_type: token.resource_type.clone(),
                    resource_id: token.resource_id.clone(),
                    reason: "lease does not exist".to_string(),
                });
            };
            if row.authority_era != current_era {
                return Err(StoreError::LeaseFenced {
                    resource_type: token.resource_type.clone(),
                    resource_id: token.resource_id.clone(),
                    reason: format!(
                        "lease authority_era {} is superseded by current authority_era {}",
                        row.authority_era, current_era
                    ),
                });
            }
            if token.authority_era != current_era {
                return Err(StoreError::LeaseFenced {
                    resource_type: token.resource_type.clone(),
                    resource_id: token.resource_id.clone(),
                    reason: format!(
                        "token authority_era {} does not match current authority_era {}",
                        token.authority_era, current_era
                    ),
                });
            }
            if row.epoch != token.epoch {
                return Err(StoreError::LeaseFenced {
                    resource_type: token.resource_type.clone(),
                    resource_id: token.resource_id.clone(),
                    reason: format!(
                        "token epoch {} is fenced by authoritative epoch {}",
                        token.epoch, row.epoch
                    ),
                });
            }
            if row.owner_instance != token.owner_instance {
                return Err(StoreError::LeaseFenced {
                    resource_type: token.resource_type.clone(),
                    resource_id: token.resource_id.clone(),
                    reason: "token owner_instance does not match authoritative lease owner"
                        .to_string(),
                });
            }
            if row.state != LeaseState::Active {
                return Err(StoreError::LeaseFenced {
                    resource_type: token.resource_type.clone(),
                    resource_id: token.resource_id.clone(),
                    reason: format!("lease is in {} state, not active", row.state.as_str()),
                });
            }
            if now_unix_ms >= row.expires_at_unix_ms {
                return Err(StoreError::LeaseFenced {
                    resource_type: token.resource_type.clone(),
                    resource_id: token.resource_id.clone(),
                    reason: format!(
                        "lease expired at {} (authority clock {})",
                        row.expires_at_unix_ms, now_unix_ms
                    ),
                });
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_replay(
        &self,
        existing: &MemoryLeaseRequestReceipt,
        expected_op_kind: LeaseRequestKind,
        expected_digest: &[u8; LEASE_REQUEST_DIGEST_BYTES],
        request_id: &str,
        tenant_id: &str,
        resource_type: &str,
        resource_id: &str,
        current_era: u64,
        now_unix_ms: u64,
    ) -> Result<LeaseMutationOutcome, StoreError> {
        if existing.op_kind != expected_op_kind || &existing.request_digest != expected_digest {
            return Err(StoreError::LeaseRequestConflict {
                request_id: request_id.to_string(),
            });
        }
        if current_era != existing.result_authority_era {
            return Err(StoreError::LeaseFenced {
                resource_type: resource_type.to_string(),
                resource_id: resource_id.to_string(),
                reason: format!(
                    "replayed request authority_era {} is superseded by current authority_era {}",
                    existing.result_authority_era, current_era
                ),
            });
        }
        let lease_key = (
            tenant_id.to_string(),
            resource_type.to_string(),
            resource_id.to_string(),
        );
        let current_row = self.leases.get(&lease_key);
        match expected_op_kind {
            LeaseRequestKind::Release => {
                let lease = match current_row {
                    Some(row)
                        if row.authority_era == existing.result_authority_era
                            && row.epoch == existing.result_epoch
                            && row.owner_instance == existing.result_owner_instance
                            && row.state == LeaseState::Released =>
                    {
                        row.to_record(tenant_id, resource_type, resource_id, now_unix_ms)
                    }
                    _ => LeaseRecord {
                        tenant_id: tenant_id.to_string(),
                        resource_type: resource_type.to_string(),
                        resource_id: resource_id.to_string(),
                        authority_era: existing.result_authority_era,
                        epoch: existing.result_epoch,
                        owner_instance: existing.result_owner_instance.clone(),
                        state: LeaseState::Released,
                        expires_at_unix_ms: existing.result_expires_at_unix_ms,
                        revision: existing.result_revision,
                        authority_now_unix_ms: now_unix_ms,
                    },
                };
                Ok(LeaseMutationOutcome {
                    lease,
                    idempotent_replay: true,
                    takeover_duration_ms: None,
                })
            }
            LeaseRequestKind::Acquire | LeaseRequestKind::Activate | LeaseRequestKind::Renew => {
                let Some(row) = current_row else {
                    return Err(StoreError::LeaseFenced {
                        resource_type: resource_type.to_string(),
                        resource_id: resource_id.to_string(),
                        reason: "replayed lease no longer exists".to_string(),
                    });
                };
                if row.authority_era != existing.result_authority_era
                    || row.epoch != existing.result_epoch
                    || row.owner_instance != existing.result_owner_instance
                {
                    return Err(StoreError::LeaseFenced {
                        resource_type: resource_type.to_string(),
                        resource_id: resource_id.to_string(),
                        reason: format!(
                            "replayed request epoch {} is superseded by authoritative epoch {}",
                            existing.result_epoch, row.epoch
                        ),
                    });
                }
                let state_still_valid = match expected_op_kind {
                    LeaseRequestKind::Acquire => {
                        matches!(row.state, LeaseState::Pending | LeaseState::Active)
                    }
                    LeaseRequestKind::Activate | LeaseRequestKind::Renew => {
                        row.state == LeaseState::Active
                    }
                    LeaseRequestKind::Release => unreachable!(),
                };
                if !state_still_valid || now_unix_ms >= row.expires_at_unix_ms {
                    return Err(StoreError::LeaseFenced {
                        resource_type: resource_type.to_string(),
                        resource_id: resource_id.to_string(),
                        reason: format!(
                            "replayed lease epoch {} is no longer active/unexpired (state {}, expires_at {}, now {})",
                            row.epoch,
                            row.state.as_str(),
                            row.expires_at_unix_ms,
                            now_unix_ms
                        ),
                    });
                }
                Ok(LeaseMutationOutcome {
                    lease: row.to_record(tenant_id, resource_type, resource_id, now_unix_ms),
                    idempotent_replay: true,
                    takeover_duration_ms: None,
                })
            }
        }
    }
}

/// 内存租约权威镜像，供模拟重启与恢复测试。
/// Durable snapshot of [`MemoryLeaseStore`] for restart-recovery tests.
#[derive(Clone, Debug)]
pub struct MemoryLeaseSnapshot {
    state: MemoryLeaseState,
    writable: bool,
    clock_advance_ms: u64,
}

/// 可在 `MemoryBackend` 与独立 `LeaseAuthorityService` 之间共享的内存权威租约存储。
/// Shareable in-memory authoritative lease store with controllable clock and writability.
pub struct MemoryLeaseStore {
    state: Mutex<MemoryLeaseState>,
    writable: AtomicBool,
    clock_advance_ms: AtomicU64,
}

impl Default for MemoryLeaseStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryLeaseStore {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(MemoryLeaseState::default()),
            writable: AtomicBool::new(true),
            clock_advance_ms: AtomicU64::new(0),
        }
    }

    /// 返回当前权威服务器毫秒时钟（系统墙钟 + 测试前推偏移，单调非负）。
    /// Returns the authoritative server clock in Unix milliseconds (system time + test advance offset).
    pub fn now_unix_ms(&self) -> u64 {
        let base = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(u128::from(i64::MAX as u64)) as u64;
        base.saturating_add(self.clock_advance_ms.load(Ordering::Acquire))
            .min(i64::MAX as u64)
    }

    /// 向前推进权威测试时钟，用于无睡眠、确定性验证租约到期与接管。
    /// Advances the authoritative test clock deterministically without sleeping.
    pub fn advance_clock(&self, delta: Duration) {
        let ms = delta.as_millis().min(u128::from(i64::MAX as u64)) as u64;
        self.clock_advance_ms.fetch_add(ms, Ordering::AcqRel);
    }

    /// 切换全局权威可写状态（模拟主库只读/失主/失去仲裁多数派）。
    /// Toggles global authority writability (simulating read-only replica or quorum loss).
    pub fn set_writable(&self, writable: bool) {
        self.writable.store(writable, Ordering::Release);
    }

    pub fn is_writable(&self) -> bool {
        self.writable.load(Ordering::Acquire)
    }

    /// 切换指定租户的权威可写状态。
    /// Toggles writability for one tenant's lease authority record.
    pub async fn set_tenant_writable(&self, tenant_id: &str, writable: bool) {
        let mut guard = self.state.lock().await;
        guard
            .authorities
            .entry(tenant_id.to_string())
            .or_default()
            .writable = writable;
    }

    pub(crate) async fn lock_state(&self) -> MutexGuard<'_, MemoryLeaseState> {
        self.state.lock().await
    }

    pub async fn snapshot(&self) -> MemoryLeaseSnapshot {
        let guard = self.state.lock().await;
        MemoryLeaseSnapshot {
            state: guard.clone(),
            writable: self.is_writable(),
            clock_advance_ms: self.clock_advance_ms.load(Ordering::Acquire),
        }
    }

    pub fn restore(snapshot: MemoryLeaseSnapshot) -> Self {
        Self {
            state: Mutex::new(snapshot.state),
            writable: AtomicBool::new(snapshot.writable),
            clock_advance_ms: AtomicU64::new(snapshot.clock_advance_ms),
        }
    }

    fn validate_tenant(tenant_id: &str) -> Result<(), StoreError> {
        validate_persisted_text(
            tenant_id,
            StoreError::InvalidField("tenant_id is empty"),
            "tenant_id contains NUL",
        )
    }

    fn ensure_writable<'a>(
        &self,
        state: &'a mut MemoryLeaseState,
        tenant_id: &str,
    ) -> Result<&'a mut MemoryTenantAuthority, StoreError> {
        if !self.is_writable() {
            return Err(StoreError::LeaseAuthorityUnavailable {
                reason: "lease authority is marked read-only locally".to_string(),
            });
        }
        let authority = state.authorities.entry(tenant_id.to_string()).or_default();
        if !authority.writable {
            return Err(StoreError::LeaseAuthorityUnavailable {
                reason: "tenant lease authority is marked non-writable".to_string(),
            });
        }
        Ok(authority)
    }

    pub async fn acquire_lease(
        &self,
        tenant_id: &str,
        request: AcquireLeaseRequest,
    ) -> Result<LeaseMutationOutcome, StoreError> {
        Self::validate_tenant(tenant_id)?;
        request.validate()?;
        let digest = request.request_digest(tenant_id);
        let mut state = self.state.lock().await;
        let now_unix_ms = self.now_unix_ms();
        let current_era = self.ensure_writable(&mut state, tenant_id)?.authority_era;

        let req_key = (
            tenant_id.to_string(),
            request.resource_type.clone(),
            request.resource_id.clone(),
            request.request_id.clone(),
        );
        if let Some(existing) = state.requests.get(&req_key) {
            return state.evaluate_replay(
                existing,
                LeaseRequestKind::Acquire,
                &digest,
                &request.request_id,
                tenant_id,
                &request.resource_type,
                &request.resource_id,
                current_era,
                now_unix_ms,
            );
        }

        let lease_key = (
            tenant_id.to_string(),
            request.resource_type.clone(),
            request.resource_id.clone(),
        );
        let (next_epoch, next_revision) = match state.leases.get(&lease_key) {
            None => (1_u64, 1_u64),
            Some(row) => {
                let can_takeover = row.authority_era < current_era
                    || row.state == LeaseState::Released
                    || now_unix_ms >= row.expires_at_unix_ms;
                if !can_takeover {
                    return Err(StoreError::LeaseHeldByOther {
                        resource_type: request.resource_type,
                        resource_id: request.resource_id,
                        holder_owner: row.owner_instance.clone(),
                        holder_epoch: row.epoch,
                    });
                }
                let next_epoch =
                    row.epoch
                        .checked_add(1)
                        .ok_or_else(|| StoreError::LeaseEpochExhausted {
                            resource_type: request.resource_type.clone(),
                            resource_id: request.resource_id.clone(),
                        })?;
                if i64::try_from(next_epoch).is_err() {
                    return Err(StoreError::LeaseEpochExhausted {
                        resource_type: request.resource_type.clone(),
                        resource_id: request.resource_id.clone(),
                    });
                }
                let next_revision = row.revision.checked_add(1).ok_or_else(|| {
                    StoreError::LeaseRevisionExhausted {
                        resource_type: request.resource_type.clone(),
                        resource_id: request.resource_id.clone(),
                    }
                })?;
                if i64::try_from(next_revision).is_err() {
                    return Err(StoreError::LeaseRevisionExhausted {
                        resource_type: request.resource_type.clone(),
                        resource_id: request.resource_id.clone(),
                    });
                }
                (next_epoch, next_revision)
            }
        };

        let expires_at_unix_ms = now_unix_ms
            .checked_add(request.pending_ttl_ms)
            .filter(|v| i64::try_from(*v).is_ok())
            .ok_or(StoreError::InvalidField("lease expires_at overflow"))?;
        let new_row = MemoryLeaseRow {
            authority_era: current_era,
            epoch: next_epoch,
            owner_instance: request.owner_instance.clone(),
            state: LeaseState::Pending,
            ttl_ms: request.ttl_ms,
            expires_at_unix_ms,
            acquired_at_unix_ms: now_unix_ms,
            revision: next_revision,
        };
        let record = new_row.to_record(
            tenant_id,
            &request.resource_type,
            &request.resource_id,
            now_unix_ms,
        );
        state.leases.insert(lease_key, new_row);
        state.requests.insert(
            req_key,
            MemoryLeaseRequestReceipt {
                op_kind: LeaseRequestKind::Acquire,
                request_digest: digest,
                result_authority_era: record.authority_era,
                result_epoch: record.epoch,
                result_owner_instance: record.owner_instance.clone(),
                result_expires_at_unix_ms: record.expires_at_unix_ms,
                result_revision: record.revision,
                created_at_unix_ms: now_unix_ms,
            },
        );
        Ok(LeaseMutationOutcome {
            lease: record,
            idempotent_replay: false,
            takeover_duration_ms: None,
        })
    }

    pub async fn activate_lease(
        &self,
        tenant_id: &str,
        request: ActivateLeaseRequest,
    ) -> Result<LeaseMutationOutcome, StoreError> {
        Self::validate_tenant(tenant_id)?;
        request.validate()?;
        let digest = request.request_digest(tenant_id);
        let mut state = self.state.lock().await;
        let now_unix_ms = self.now_unix_ms();
        let current_era = self.ensure_writable(&mut state, tenant_id)?.authority_era;

        let req_key = (
            tenant_id.to_string(),
            request.resource_type.clone(),
            request.resource_id.clone(),
            request.request_id.clone(),
        );
        if let Some(existing) = state.requests.get(&req_key) {
            return state.evaluate_replay(
                existing,
                LeaseRequestKind::Activate,
                &digest,
                &request.request_id,
                tenant_id,
                &request.resource_type,
                &request.resource_id,
                current_era,
                now_unix_ms,
            );
        }

        let lease_key = (
            tenant_id.to_string(),
            request.resource_type.clone(),
            request.resource_id.clone(),
        );
        let Some(row) = state.leases.get_mut(&lease_key) else {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "lease does not exist".to_string(),
            });
        };
        if current_era != request.authority_era
            || row.authority_era != current_era
            || row.epoch != request.epoch
            || row.owner_instance != request.owner_instance
        {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "activate request authority_era, epoch, or owner_instance does not match"
                    .to_string(),
            });
        }
        if row.state != LeaseState::Pending {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: format!(
                    "lease must be pending to activate, found {}",
                    row.state.as_str()
                ),
            });
        }
        if now_unix_ms >= row.expires_at_unix_ms {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "pending lease expired before activation".to_string(),
            });
        }
        let next_revision =
            row.revision
                .checked_add(1)
                .ok_or_else(|| StoreError::LeaseRevisionExhausted {
                    resource_type: request.resource_type.clone(),
                    resource_id: request.resource_id.clone(),
                })?;
        if i64::try_from(next_revision).is_err() {
            return Err(StoreError::LeaseRevisionExhausted {
                resource_type: request.resource_type.clone(),
                resource_id: request.resource_id.clone(),
            });
        }
        let expires_at_unix_ms = now_unix_ms
            .checked_add(row.ttl_ms)
            .filter(|v| i64::try_from(*v).is_ok())
            .ok_or(StoreError::InvalidField("lease expires_at overflow"))?;
        let takeover_duration_ms =
            (row.epoch > 1).then(|| now_unix_ms.saturating_sub(row.acquired_at_unix_ms));
        row.state = LeaseState::Active;
        row.expires_at_unix_ms = expires_at_unix_ms;
        row.revision = next_revision;
        let record = row.to_record(
            tenant_id,
            &request.resource_type,
            &request.resource_id,
            now_unix_ms,
        );
        state.requests.insert(
            req_key,
            MemoryLeaseRequestReceipt {
                op_kind: LeaseRequestKind::Activate,
                request_digest: digest,
                result_authority_era: record.authority_era,
                result_epoch: record.epoch,
                result_owner_instance: record.owner_instance.clone(),
                result_expires_at_unix_ms: record.expires_at_unix_ms,
                result_revision: record.revision,
                created_at_unix_ms: now_unix_ms,
            },
        );
        Ok(LeaseMutationOutcome {
            lease: record,
            idempotent_replay: false,
            takeover_duration_ms,
        })
    }

    pub async fn renew_lease(
        &self,
        tenant_id: &str,
        request: RenewLeaseRequest,
    ) -> Result<LeaseMutationOutcome, StoreError> {
        Self::validate_tenant(tenant_id)?;
        request.validate()?;
        let digest = request.request_digest(tenant_id);
        let mut state = self.state.lock().await;
        let now_unix_ms = self.now_unix_ms();
        let current_era = self.ensure_writable(&mut state, tenant_id)?.authority_era;

        let req_key = (
            tenant_id.to_string(),
            request.resource_type.clone(),
            request.resource_id.clone(),
            request.request_id.clone(),
        );
        if let Some(existing) = state.requests.get(&req_key) {
            return state.evaluate_replay(
                existing,
                LeaseRequestKind::Renew,
                &digest,
                &request.request_id,
                tenant_id,
                &request.resource_type,
                &request.resource_id,
                current_era,
                now_unix_ms,
            );
        }

        let lease_key = (
            tenant_id.to_string(),
            request.resource_type.clone(),
            request.resource_id.clone(),
        );
        let Some(row) = state.leases.get_mut(&lease_key) else {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "lease does not exist".to_string(),
            });
        };
        if current_era != request.authority_era
            || row.authority_era != current_era
            || row.epoch != request.epoch
            || row.owner_instance != request.owner_instance
        {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "renew request authority_era, epoch, or owner_instance does not match"
                    .to_string(),
            });
        }
        if row.state != LeaseState::Active {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: format!(
                    "lease must be active to renew, found {}",
                    row.state.as_str()
                ),
            });
        }
        if now_unix_ms >= row.expires_at_unix_ms {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "lease already expired before renew".to_string(),
            });
        }
        let next_revision =
            row.revision
                .checked_add(1)
                .ok_or_else(|| StoreError::LeaseRevisionExhausted {
                    resource_type: request.resource_type.clone(),
                    resource_id: request.resource_id.clone(),
                })?;
        if i64::try_from(next_revision).is_err() {
            return Err(StoreError::LeaseRevisionExhausted {
                resource_type: request.resource_type.clone(),
                resource_id: request.resource_id.clone(),
            });
        }
        let expires_at_unix_ms = now_unix_ms
            .checked_add(request.ttl_ms)
            .filter(|v| i64::try_from(*v).is_ok())
            .ok_or(StoreError::InvalidField("lease expires_at overflow"))?;
        row.ttl_ms = request.ttl_ms;
        row.expires_at_unix_ms = expires_at_unix_ms;
        row.revision = next_revision;
        let record = row.to_record(
            tenant_id,
            &request.resource_type,
            &request.resource_id,
            now_unix_ms,
        );
        state.requests.insert(
            req_key,
            MemoryLeaseRequestReceipt {
                op_kind: LeaseRequestKind::Renew,
                request_digest: digest,
                result_authority_era: record.authority_era,
                result_epoch: record.epoch,
                result_owner_instance: record.owner_instance.clone(),
                result_expires_at_unix_ms: record.expires_at_unix_ms,
                result_revision: record.revision,
                created_at_unix_ms: now_unix_ms,
            },
        );
        Ok(LeaseMutationOutcome {
            lease: record,
            idempotent_replay: false,
            takeover_duration_ms: None,
        })
    }

    pub async fn release_lease(
        &self,
        tenant_id: &str,
        request: ReleaseLeaseRequest,
    ) -> Result<LeaseMutationOutcome, StoreError> {
        Self::validate_tenant(tenant_id)?;
        request.validate()?;
        let digest = request.request_digest(tenant_id);
        let mut state = self.state.lock().await;
        let now_unix_ms = self.now_unix_ms();
        let current_era = self.ensure_writable(&mut state, tenant_id)?.authority_era;

        let req_key = (
            tenant_id.to_string(),
            request.resource_type.clone(),
            request.resource_id.clone(),
            request.request_id.clone(),
        );
        if let Some(existing) = state.requests.get(&req_key) {
            return state.evaluate_replay(
                existing,
                LeaseRequestKind::Release,
                &digest,
                &request.request_id,
                tenant_id,
                &request.resource_type,
                &request.resource_id,
                current_era,
                now_unix_ms,
            );
        }

        let lease_key = (
            tenant_id.to_string(),
            request.resource_type.clone(),
            request.resource_id.clone(),
        );
        let Some(row) = state.leases.get_mut(&lease_key) else {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "lease does not exist".to_string(),
            });
        };
        if current_era != request.authority_era
            || row.authority_era != current_era
            || row.epoch != request.epoch
            || row.owner_instance != request.owner_instance
        {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "release request authority_era, epoch, or owner_instance does not match"
                    .to_string(),
            });
        }
        if !matches!(row.state, LeaseState::Pending | LeaseState::Active) {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: format!("lease is already {}", row.state.as_str()),
            });
        }
        if now_unix_ms >= row.expires_at_unix_ms {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "lease already expired before release".to_string(),
            });
        }
        let next_revision =
            row.revision
                .checked_add(1)
                .ok_or_else(|| StoreError::LeaseRevisionExhausted {
                    resource_type: request.resource_type.clone(),
                    resource_id: request.resource_id.clone(),
                })?;
        if i64::try_from(next_revision).is_err() {
            return Err(StoreError::LeaseRevisionExhausted {
                resource_type: request.resource_type.clone(),
                resource_id: request.resource_id.clone(),
            });
        }
        row.state = LeaseState::Released;
        row.expires_at_unix_ms = row.expires_at_unix_ms.min(now_unix_ms);
        row.revision = next_revision;
        let record = row.to_record(
            tenant_id,
            &request.resource_type,
            &request.resource_id,
            now_unix_ms,
        );
        state.requests.insert(
            req_key,
            MemoryLeaseRequestReceipt {
                op_kind: LeaseRequestKind::Release,
                request_digest: digest,
                result_authority_era: record.authority_era,
                result_epoch: record.epoch,
                result_owner_instance: record.owner_instance.clone(),
                result_expires_at_unix_ms: record.expires_at_unix_ms,
                result_revision: record.revision,
                created_at_unix_ms: now_unix_ms,
            },
        );
        Ok(LeaseMutationOutcome {
            lease: record,
            idempotent_replay: false,
            takeover_duration_ms: None,
        })
    }

    pub async fn get_lease(
        &self,
        tenant_id: &str,
        request: GetLeaseRequest,
    ) -> Result<GetLeaseOutcome, StoreError> {
        Self::validate_tenant(tenant_id)?;
        request.validate()?;
        let state = self.state.lock().await;
        let now_unix_ms = self.now_unix_ms();
        let authority = state.authorities.get(tenant_id);
        let authority_era = authority.map_or(1, |auth| auth.authority_era);
        let tenant_writable = authority.is_none_or(|auth| auth.writable);
        let lease_key = (
            tenant_id.to_string(),
            request.resource_type.clone(),
            request.resource_id.clone(),
        );
        let lease = state.leases.get(&lease_key).map(|row| {
            row.to_record(
                tenant_id,
                &request.resource_type,
                &request.resource_id,
                now_unix_ms,
            )
        });
        Ok(GetLeaseOutcome {
            lease,
            authority_era,
            authority_writable: self.is_writable() && tenant_writable,
            authority_now_unix_ms: now_unix_ms,
        })
    }

    pub async fn rotate_lease_authority_era(
        &self,
        tenant_id: &str,
        request: RotateLeaseAuthorityEraRequest,
    ) -> Result<RotateLeaseAuthorityEraOutcome, StoreError> {
        Self::validate_tenant(tenant_id)?;
        request.validate()?;
        let mut state = self.state.lock().await;
        let now_unix_ms = self.now_unix_ms();
        let (previous_authority_era, new_authority_era) = {
            let authority = self.ensure_writable(&mut state, tenant_id)?;
            let previous = authority.authority_era;
            let next = previous
                .checked_add(1)
                .ok_or_else(|| StoreError::LeaseEraExhausted {
                    tenant_id: tenant_id.to_string(),
                })?;
            if i64::try_from(next).is_err() {
                return Err(StoreError::LeaseEraExhausted {
                    tenant_id: tenant_id.to_string(),
                });
            }
            authority.authority_era = next;
            authority.last_rotation_reason = request.reason;
            authority.last_rotated_at_unix_ms = now_unix_ms;
            (previous, next)
        };
        let mut invalidated_leases = 0_u64;
        for ((lease_tenant, _, _), row) in state.leases.iter_mut() {
            if lease_tenant == tenant_id
                && matches!(row.state, LeaseState::Pending | LeaseState::Active)
            {
                row.state = LeaseState::Released;
                row.expires_at_unix_ms = row.expires_at_unix_ms.min(now_unix_ms);
                row.revision = row.revision.saturating_add(1);
                invalidated_leases += 1;
            }
        }
        Ok(RotateLeaseAuthorityEraOutcome {
            previous_authority_era,
            new_authority_era,
            invalidated_leases,
            rotated_at_unix_ms: now_unix_ms,
        })
    }

    /// 有界分批清理严格早于 `cutoff_ms`（`created_at_unix_ms < cutoff_ms`）的过期租约幂等回执。
    /// Bounded batch purge of expired lease request receipts strictly older than `cutoff_ms`.
    pub async fn purge_expired_lease_requests(
        &self,
        cutoff_ms: u64,
        batch_size: u64,
    ) -> Result<u64, StorageError> {
        if i64::try_from(cutoff_ms).is_err() {
            return Err(StoreError::InvalidField("cutoff_ms").into());
        }
        let limit = validate_lease_request_purge_batch_size(batch_size)? as usize;
        let mut state = self.state.lock().await;
        let mut due: Vec<(u64, (String, String, String, String))> = state
            .requests
            .iter()
            .filter(|(_, receipt)| receipt.created_at_unix_ms < cutoff_ms)
            .map(|(key, receipt)| (receipt.created_at_unix_ms, key.clone()))
            .collect();
        due.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
        due.truncate(limit);
        let mut removed = 0_u64;
        for (_, key) in due {
            if state.requests.remove(&key).is_some() {
                removed += 1;
            }
        }
        Ok(removed)
    }

    /// 返回当前内存中保留的租约幂等回执总数（用于验收与回归核对）。
    /// Returns the number of currently retained lease request receipts in memory.
    pub async fn lease_request_count(&self) -> usize {
        self.state.lock().await.requests.len()
    }
}

/// 仅承载租约控制面的纯 PostgreSQL 后端（不依赖 Redis），供独立 `tiangz-lease-authority` 进程使用。
/// PostgreSQL-only lease authority backend (no Redis required) for standalone `tiangz-lease-authority`.
pub struct PostgresLeaseAuthorityBackend {
    shards: Vec<PostgresSnapshotStore>,
    maintenance: PostgresSnapshotStore,
    writable: Arc<AtomicBool>,
}

impl PostgresLeaseAuthorityBackend {
    /// 连接 PostgreSQL、执行包含 020 租约表在内的迁移并建立固定连接分片与独立维护连接。
    /// Connects to PostgreSQL, applies migrations (including 020), and builds fixed shards plus a maintenance connection.
    pub async fn connect(postgres_url: &str, shard_count: usize) -> Result<Self, BackendError> {
        if shard_count == 0 {
            return Err(BackendError::InvalidConfig(
                "lease authority shard count is zero",
            ));
        }
        let writable = Arc::new(AtomicBool::new(true));
        let mut shards = Vec::with_capacity(shard_count);
        for index in 0..shard_count {
            let store = if index == 0 {
                PostgresSnapshotStore::connect(postgres_url).await?
            } else {
                PostgresSnapshotStore::connect_existing(postgres_url).await?
            }
            .with_lease_authority_writable(Arc::clone(&writable));
            store.identify_connection(Some(index)).await?;
            shards.push(store);
        }
        let maintenance = PostgresSnapshotStore::connect_existing(postgres_url)
            .await?
            .with_lease_authority_writable(Arc::clone(&writable));
        maintenance.identify_connection(None).await?;
        Ok(Self {
            shards,
            maintenance,
            writable,
        })
    }

    /// 在独立维护连接上执行一批过期租约幂等回执清理。
    /// Runs one bounded batch purge of expired `dbproxy_lease_requests` rows on the maintenance connection.
    pub async fn purge_expired_lease_requests(
        &self,
        cutoff_ms: u64,
        batch_size: u64,
    ) -> Result<u64, BackendError> {
        Ok(self
            .maintenance
            .purge_expired_lease_requests(cutoff_ms, batch_size)
            .await?)
    }

    pub fn set_writable(&self, writable: bool) {
        self.writable.store(writable, Ordering::Release);
    }

    pub fn is_writable(&self) -> bool {
        self.writable.load(Ordering::Acquire)
    }

    fn shard_for_resource(&self, resource_type: &str, resource_id: &str) -> PostgresSnapshotStore {
        let mut hasher = DefaultHasher::new();
        resource_type.hash(&mut hasher);
        resource_id.hash(&mut hasher);
        self.shards[(hasher.finish() as usize) % self.shards.len()].clone()
    }
}

#[async_trait]
impl DbProxyBackend for PostgresLeaseAuthorityBackend {
    async fn load(&self, _record: &RecordKey) -> Result<Option<SnapshotEnvelope>, BackendError> {
        Err(BackendError::UnsupportedCapability("data_plane_snapshots"))
    }

    async fn save(&self, _request: SnapshotWrite) -> Result<SnapshotWriteOutcome, BackendError> {
        Err(BackendError::UnsupportedCapability("data_plane_snapshots"))
    }

    async fn enqueue_snapshot(&self, _request: SnapshotWrite) -> Result<(), BackendError> {
        Err(BackendError::UnsupportedCapability("data_plane_snapshots"))
    }

    async fn apply_transaction(
        &self,
        _request: TransactionalWrite,
    ) -> Result<TransactionalWriteOutcome, BackendError> {
        Err(BackendError::UnsupportedCapability(
            "data_plane_transactions",
        ))
    }

    async fn load_transaction(
        &self,
        _operation_id: &str,
        _record: &RecordKey,
    ) -> Result<Option<TransactionReceipt>, BackendError> {
        Err(BackendError::UnsupportedCapability(
            "data_plane_transactions",
        ))
    }

    fn supports_lease_fencing(&self) -> bool {
        true
    }

    async fn acquire_lease(
        &self,
        tenant_id: &str,
        request: AcquireLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        let store = self.shard_for_resource(&request.resource_type, &request.resource_id);
        Ok(store.acquire_lease(tenant_id, request).await?)
    }

    async fn activate_lease(
        &self,
        tenant_id: &str,
        request: ActivateLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        let store = self.shard_for_resource(&request.resource_type, &request.resource_id);
        Ok(store.activate_lease(tenant_id, request).await?)
    }

    async fn renew_lease(
        &self,
        tenant_id: &str,
        request: RenewLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        let store = self.shard_for_resource(&request.resource_type, &request.resource_id);
        Ok(store.renew_lease(tenant_id, request).await?)
    }

    async fn release_lease(
        &self,
        tenant_id: &str,
        request: ReleaseLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        let store = self.shard_for_resource(&request.resource_type, &request.resource_id);
        Ok(store.release_lease(tenant_id, request).await?)
    }

    async fn get_lease(
        &self,
        tenant_id: &str,
        request: GetLeaseRequest,
    ) -> Result<GetLeaseOutcome, BackendError> {
        let store = self.shard_for_resource(&request.resource_type, &request.resource_id);
        Ok(store.get_lease(tenant_id, request).await?)
    }

    async fn rotate_lease_authority_era(
        &self,
        tenant_id: &str,
        request: RotateLeaseAuthorityEraRequest,
    ) -> Result<RotateLeaseAuthorityEraOutcome, BackendError> {
        Ok(self.shards[0]
            .rotate_lease_authority_era(tenant_id, request)
            .await?)
    }
}

/// 仅承载租约控制面的内存后端，可与数据面 `MemoryBackend` 共享同一 [`MemoryLeaseStore`]。
/// Lease-authority-only in-memory backend shareable with a separate data-plane [`crate::MemoryBackend`].
pub struct MemoryLeaseAuthorityBackend {
    store: Arc<MemoryLeaseStore>,
}

impl MemoryLeaseAuthorityBackend {
    pub fn new(store: Arc<MemoryLeaseStore>) -> Self {
        Self { store }
    }

    pub fn store(&self) -> &Arc<MemoryLeaseStore> {
        &self.store
    }

    pub async fn purge_expired_lease_requests(
        &self,
        cutoff_ms: u64,
        batch_size: u64,
    ) -> Result<u64, BackendError> {
        Ok(self
            .store
            .purge_expired_lease_requests(cutoff_ms, batch_size)
            .await?)
    }
}

#[async_trait]
impl DbProxyBackend for MemoryLeaseAuthorityBackend {
    async fn load(&self, _record: &RecordKey) -> Result<Option<SnapshotEnvelope>, BackendError> {
        Err(BackendError::UnsupportedCapability("data_plane_snapshots"))
    }

    async fn save(&self, _request: SnapshotWrite) -> Result<SnapshotWriteOutcome, BackendError> {
        Err(BackendError::UnsupportedCapability("data_plane_snapshots"))
    }

    async fn enqueue_snapshot(&self, _request: SnapshotWrite) -> Result<(), BackendError> {
        Err(BackendError::UnsupportedCapability("data_plane_snapshots"))
    }

    async fn apply_transaction(
        &self,
        _request: TransactionalWrite,
    ) -> Result<TransactionalWriteOutcome, BackendError> {
        Err(BackendError::UnsupportedCapability(
            "data_plane_transactions",
        ))
    }

    async fn load_transaction(
        &self,
        _operation_id: &str,
        _record: &RecordKey,
    ) -> Result<Option<TransactionReceipt>, BackendError> {
        Err(BackendError::UnsupportedCapability(
            "data_plane_transactions",
        ))
    }

    fn supports_lease_fencing(&self) -> bool {
        true
    }

    async fn acquire_lease(
        &self,
        tenant_id: &str,
        request: AcquireLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        Ok(self.store.acquire_lease(tenant_id, request).await?)
    }

    async fn activate_lease(
        &self,
        tenant_id: &str,
        request: ActivateLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        Ok(self.store.activate_lease(tenant_id, request).await?)
    }

    async fn renew_lease(
        &self,
        tenant_id: &str,
        request: RenewLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        Ok(self.store.renew_lease(tenant_id, request).await?)
    }

    async fn release_lease(
        &self,
        tenant_id: &str,
        request: ReleaseLeaseRequest,
    ) -> Result<LeaseMutationOutcome, BackendError> {
        Ok(self.store.release_lease(tenant_id, request).await?)
    }

    async fn get_lease(
        &self,
        tenant_id: &str,
        request: GetLeaseRequest,
    ) -> Result<GetLeaseOutcome, BackendError> {
        Ok(self.store.get_lease(tenant_id, request).await?)
    }

    async fn rotate_lease_authority_era(
        &self,
        tenant_id: &str,
        request: RotateLeaseAuthorityEraRequest,
    ) -> Result<RotateLeaseAuthorityEraOutcome, BackendError> {
        Ok(self
            .store
            .rotate_lease_authority_era(tenant_id, request)
            .await?)
    }
}

/// 独立租约控制面服务入口（与 DBProxy 数据面分离部署；仅开放租约原语，拒绝数据面读写）。
/// Standalone LeaseAuthority TCP service decoupled from DBProxy data-plane RPCs.
pub struct LeaseAuthorityService {
    server: DbProxyServer,
}

impl LeaseAuthorityService {
    /// 绑定独立 `LeaseAuthority` 监听端口；要求后端显式支持 `lease_fencing_v1`。
    /// Binds a standalone `LeaseAuthority` listener; requires a backend supporting `lease_fencing_v1`.
    pub async fn bind(
        mut config: ServerConfig,
        backend: Arc<dyn DbProxyBackend>,
    ) -> Result<Self, ServerError> {
        if !backend.supports_lease_fencing() {
            return Err(ServerError::InvalidConfig(
                "lease authority service requires a backend supporting lease_fencing_v1",
            ));
        }
        config.service_mode = DbProxyServiceMode::LeaseAuthorityOnly;
        let server = DbProxyServer::bind(config, backend).await?;
        Ok(Self { server })
    }

    /// 绑定多租户独立 `LeaseAuthority` 监听端口；要求全部租户后端均支持 `lease_fencing_v1`。
    /// Binds a multi-tenant standalone `LeaseAuthority` listener.
    pub async fn bind_tenants(
        mut config: ServerConfig,
        tenants: Vec<TenantBackend>,
    ) -> Result<Self, ServerError> {
        if tenants
            .iter()
            .any(|tenant| !tenant.backend.supports_lease_fencing())
        {
            return Err(ServerError::InvalidConfig(
                "all tenants of lease authority service must support lease_fencing_v1",
            ));
        }
        config.service_mode = DbProxyServiceMode::LeaseAuthorityOnly;
        let server = DbProxyServer::bind_tenants(config, tenants).await?;
        Ok(Self { server })
    }

    pub fn local_addr(&self) -> Result<SocketAddr, ServerError> {
        self.server.local_addr()
    }

    pub async fn serve(self, shutdown: watch::Receiver<bool>) -> Result<(), ServerError> {
        self.server.serve(shutdown).await
    }
}

pub(crate) fn normalize_write_fences(
    fences: &[LeaseFenceToken],
) -> Result<Vec<LeaseFenceToken>, BackendError> {
    if fences.is_empty() {
        return Ok(Vec::new());
    }
    Ok(normalize_lease_fences(fences)?)
}

pub(crate) fn require_lease_fencing_enabled(enabled: bool) -> Result<(), BackendError> {
    if !enabled {
        return Err(BackendError::UnsupportedCapability(
            LEASE_FENCING_CAPABILITY,
        ));
    }
    Ok(())
}

/// 过期租约幂等回执清理策略。
/// Bounded background purge policy for expired `dbproxy_lease_requests` idempotency receipts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LeaseRequestPurgePolicy {
    pub retention: Duration,
    pub batch_size: u64,
    pub interval: Duration,
}

impl Default for LeaseRequestPurgePolicy {
    fn default() -> Self {
        Self {
            retention: Duration::from_secs(DEFAULT_LEASE_REQUEST_RETENTION_SECS),
            batch_size: DEFAULT_LEASE_REQUEST_PURGE_BATCH_SIZE,
            interval: Duration::from_secs(DEFAULT_LEASE_REQUEST_PURGE_INTERVAL_SECS),
        }
    }
}

/// 统一承载 `StorageBackend`、独立 `PostgresLeaseAuthorityBackend` 与内存后端的过期租约回执清理接口。
/// Common purge interface shared by `StorageBackend`, `PostgresLeaseAuthorityBackend`, and in-memory stores.
#[async_trait]
pub trait LeaseRequestPurger: Send + Sync {
    async fn purge_expired_lease_requests(
        &self,
        cutoff_ms: u64,
        batch_size: u64,
    ) -> Result<u64, BackendError>;

    fn current_unix_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| {
                duration.as_millis().min(u128::from(i64::MAX as u64)) as u64
            })
    }
}

#[async_trait]
impl LeaseRequestPurger for PostgresLeaseAuthorityBackend {
    async fn purge_expired_lease_requests(
        &self,
        cutoff_ms: u64,
        batch_size: u64,
    ) -> Result<u64, BackendError> {
        Self::purge_expired_lease_requests(self, cutoff_ms, batch_size).await
    }
}

#[async_trait]
impl LeaseRequestPurger for MemoryLeaseAuthorityBackend {
    async fn purge_expired_lease_requests(
        &self,
        cutoff_ms: u64,
        batch_size: u64,
    ) -> Result<u64, BackendError> {
        Self::purge_expired_lease_requests(self, cutoff_ms, batch_size).await
    }

    fn current_unix_ms(&self) -> u64 {
        self.store.now_unix_ms()
    }
}

#[async_trait]
impl LeaseRequestPurger for MemoryLeaseStore {
    async fn purge_expired_lease_requests(
        &self,
        cutoff_ms: u64,
        batch_size: u64,
    ) -> Result<u64, BackendError> {
        Ok(Self::purge_expired_lease_requests(self, cutoff_ms, batch_size).await?)
    }

    fn current_unix_ms(&self) -> u64 {
        self.now_unix_ms()
    }
}

/// 租约幂等回执过期分批清理后台任务：在 `dbproxy-server` 主模式与独立 `tiangz-lease-authority` 共用。
/// 仅清理严格早于保留截止点（`created_at < cutoff`）的回执，满批加速追平，失败按退避重试。
///
/// Bounded background purge worker for expired `dbproxy_lease_requests` rows, shared by both
/// `dbproxy-server` and standalone `tiangz-lease-authority`.
pub async fn run_lease_request_purge_worker<P: LeaseRequestPurger + 'static>(
    purger: Arc<P>,
    tenant: String,
    policy: LeaseRequestPurgePolicy,
    metrics: Arc<DbProxyMetrics>,
    mut shutdown: watch::Receiver<bool>,
) {
    let batch_size = policy
        .batch_size
        .clamp(1, MAX_LEASE_REQUEST_PURGE_BATCH_SIZE);
    let interval = policy.interval.max(Duration::from_millis(10));
    let retention_ms = policy
        .retention
        .as_millis()
        .min(u128::from(i64::MAX as u64)) as u64;
    tracing::info!(
        %tenant,
        retention_secs = policy.retention.as_secs(),
        batch_size,
        interval_secs = interval.as_secs(),
        "lease request receipt purge worker started"
    );
    loop {
        if *shutdown.borrow() {
            return;
        }
        let started = std::time::Instant::now();
        let cutoff_ms = purger.current_unix_ms().saturating_sub(retention_ms);
        let delay = match purger
            .purge_expired_lease_requests(cutoff_ms, batch_size)
            .await
        {
            Ok(deleted) => {
                metrics.lease_request_purge_completed(Some(deleted));
                if deleted > 0 {
                    tracing::info!(
                        %tenant,
                        deleted,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "expired lease request receipts purged"
                    );
                }
                if deleted == batch_size {
                    Duration::from_secs(1).min(interval)
                } else {
                    interval
                }
            }
            Err(error) => {
                metrics.lease_request_purge_completed(None);
                tracing::warn!(
                    %tenant,
                    %error,
                    "expired lease request receipt purge failed; retrying after backoff"
                );
                Duration::from_secs(60).max(interval)
            }
        };
        tokio::select! {
            _ = sleep(delay) => {},
            _ = shutdown.changed() => { if *shutdown.borrow() || shutdown.has_changed().is_err() { return; } }
        }
    }
}
