//! PostgreSQL 跨机器租约控制面（LeaseAuthority）与同事务写入凭证校验实现。
//! PostgreSQL cross-machine LeaseAuthority control plane and same-transaction write-fencing implementation.
//!
//! 固定全局锁序（防死锁）：
//! 1. `dbproxy_lease_authorities(tenant_id)`：租约操作与受保护写取 `FOR SHARE`，`RotateLeaseAuthorityEra` 取 `FOR UPDATE`；
//! 2. `dbproxy_resource_leases(tenant_id, resource_type, resource_id)`：按 `(resource_type, resource_id)` UTF-8 字节序升序加锁，
//!    受保护写取共享 advisory lock + `FOR SHARE`（同资源并发写不互堵），租约变更取排他 advisory lock + `FOR UPDATE`（与受保护写严格互斥）；
//! 3. 业务写入表（`dbproxy_producer_streams` -> `dbproxy_operation_claims` -> 按序 `dbproxy_snapshots`/`dbproxy_outbox`）。
//!
//! Fixed global lock ordering (deadlock-free):
//! 1. `dbproxy_lease_authorities(tenant_id)`: `FOR SHARE` for lease ops & fenced writes, `FOR UPDATE` for `RotateLeaseAuthorityEra`.
//! 2. `dbproxy_resource_leases(tenant_id, resource_type, resource_id)`: sorted by UTF-8 `(resource_type, resource_id)`;
//!    fenced writes take shared advisory lock + `FOR SHARE`, lease mutations take exclusive advisory lock + `FOR UPDATE`.
//! 3. Business tables (`dbproxy_producer_streams` -> `dbproxy_operation_claims` -> sorted `dbproxy_snapshots`/`dbproxy_outbox`).

use std::collections::{BTreeSet, HashMap};

use tiangz_dbproxy_core::{
    AcquireLeaseRequest, ActivateLeaseRequest, GetLeaseOutcome, GetLeaseRequest,
    LEASE_REQUEST_DIGEST_BYTES, LeaseFenceToken, LeaseMutationOutcome, LeaseRecord,
    LeaseRequestKind, LeaseState, ReleaseLeaseRequest, RenewLeaseRequest,
    RotateLeaseAuthorityEraOutcome, RotateLeaseAuthorityEraRequest, StoreError,
    normalize_lease_fences, validate_persisted_text,
};
use tokio_postgres::Transaction;

use crate::{
    PostgresSnapshotStore, StorageError, TieredSnapshotStore, advisory_lock_key, latency::Stage,
};

/// 租约幂等回执默认保留时长（秒；默认 24 小时）。
/// Default retention duration for `dbproxy_lease_requests` idempotency receipts (24 hours).
pub const DEFAULT_LEASE_REQUEST_RETENTION_SECS: u64 = 86_400;

/// 租约幂等回执最大允许配置的保留时长（秒；10 年上限）。
/// Upper bound for configurable `dbproxy_lease_requests` retention duration (10 years).
pub const MAX_LEASE_REQUEST_RETENTION_SECS: u64 = 315_360_000;

/// 单批清理过期租约幂等回执的默认上限。
/// Default bounded batch size for purging expired `dbproxy_lease_requests` rows.
pub const DEFAULT_LEASE_REQUEST_PURGE_BATCH_SIZE: u64 = 500;

/// 单批清理过期租约幂等回执的硬上限。
/// Upper bound on a single `dbproxy_lease_requests` purge batch.
pub const MAX_LEASE_REQUEST_PURGE_BATCH_SIZE: u64 = 10_000;

/// 过期租约幂等回执清理后台任务默认轮询间隔（秒）。
/// Default polling interval in seconds for the expired lease request purge worker.
pub const DEFAULT_LEASE_REQUEST_PURGE_INTERVAL_SECS: u64 = 30;

/// 过期租约幂等回执清理后台任务最大轮询间隔（秒；24 小时）。
/// Upper bound for configurable expired lease request purge worker polling interval (24 hours).
pub const MAX_LEASE_REQUEST_PURGE_INTERVAL_SECS: u64 = 86_400;

/// 校验过期租约幂等回执清理的批量大小。
/// Validates the batch size for `purge_expired_lease_requests`.
pub fn validate_lease_request_purge_batch_size(limit: u64) -> Result<i64, StorageError> {
    if !(1..=MAX_LEASE_REQUEST_PURGE_BATCH_SIZE).contains(&limit) {
        return Err(StorageError::InvalidLeaseRequestPurgeBatchSize { limit });
    }
    Ok(limit as i64)
}

#[derive(Clone, Debug)]
struct PersistedLeaseRow {
    authority_era: u64,
    epoch: u64,
    owner_instance: String,
    state: LeaseState,
    ttl_ms: u64,
    expires_at_unix_ms: u64,
    acquired_at_unix_ms: u64,
    revision: u64,
}

impl PersistedLeaseRow {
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
struct PersistedRequestRow {
    op_kind: LeaseRequestKind,
    request_digest: [u8; LEASE_REQUEST_DIGEST_BYTES],
    outcome_status: String,
    result_authority_era: u64,
    result_epoch: u64,
    result_owner_instance: String,
    result_expires_at_unix_ms: u64,
    result_revision: u64,
    error_detail: String,
}

pub(crate) struct LockedLeaseSnapshot {
    pub(crate) authority_era: u64,
    pub(crate) now_unix_ms: u64,
    rows: HashMap<(String, String), Option<PersistedLeaseRow>>,
}

impl LockedLeaseSnapshot {
    /// 校验一组规范化写入凭证是否全部处于当前权威代次、活跃状态且未过期。
    /// Verifies that every normalized fence token matches the locked active, unexpired lease row.
    pub(crate) fn verify_tokens(&self, tokens: &[LeaseFenceToken]) -> Result<(), StorageError> {
        for token in tokens {
            let key = (token.resource_type.clone(), token.resource_id.clone());
            let Some(Some(row)) = self.rows.get(&key) else {
                return Err(StoreError::LeaseFenced {
                    resource_type: token.resource_type.clone(),
                    resource_id: token.resource_id.clone(),
                    reason: "lease does not exist".to_string(),
                }
                .into());
            };
            if row.authority_era != self.authority_era {
                return Err(StoreError::LeaseFenced {
                    resource_type: token.resource_type.clone(),
                    resource_id: token.resource_id.clone(),
                    reason: format!(
                        "lease authority_era {} is superseded by current authority_era {}",
                        row.authority_era, self.authority_era
                    ),
                }
                .into());
            }
            if token.authority_era != self.authority_era {
                return Err(StoreError::LeaseFenced {
                    resource_type: token.resource_type.clone(),
                    resource_id: token.resource_id.clone(),
                    reason: format!(
                        "token authority_era {} does not match current authority_era {}",
                        token.authority_era, self.authority_era
                    ),
                }
                .into());
            }
            if row.epoch != token.epoch {
                return Err(StoreError::LeaseFenced {
                    resource_type: token.resource_type.clone(),
                    resource_id: token.resource_id.clone(),
                    reason: format!(
                        "token epoch {} is fenced by authoritative epoch {}",
                        token.epoch, row.epoch
                    ),
                }
                .into());
            }
            if row.owner_instance != token.owner_instance {
                return Err(StoreError::LeaseFenced {
                    resource_type: token.resource_type.clone(),
                    resource_id: token.resource_id.clone(),
                    reason: "token owner_instance does not match authoritative lease owner"
                        .to_string(),
                }
                .into());
            }
            if row.state != LeaseState::Active {
                return Err(StoreError::LeaseFenced {
                    resource_type: token.resource_type.clone(),
                    resource_id: token.resource_id.clone(),
                    reason: format!("lease is in {} state, not active", row.state.as_str()),
                }
                .into());
            }
            if self.now_unix_ms >= row.expires_at_unix_ms {
                return Err(StoreError::LeaseFenced {
                    resource_type: token.resource_type.clone(),
                    resource_id: token.resource_id.clone(),
                    reason: format!(
                        "lease expired at {} (authority clock {})",
                        row.expires_at_unix_ms, self.now_unix_ms
                    ),
                }
                .into());
            }
        }
        Ok(())
    }
}

pub(crate) fn validate_tenant_id(tenant_id: &str) -> Result<(), StorageError> {
    validate_persisted_text(
        tenant_id,
        StoreError::InvalidField("tenant_id is empty"),
        "tenant_id contains NUL",
    )?;
    Ok(())
}

fn u64_from_pg_i64(value: i64, field: &'static str) -> Result<u64, StorageError> {
    u64::try_from(value).map_err(|_| {
        StorageError::PersistenceProtocol(format!("negative persisted lease {field}: {value}"))
    })
}

fn pg_i64_from_u64(value: u64, field: &'static str) -> Result<i64, StorageError> {
    i64::try_from(value).map_err(|_| StoreError::InvalidField(field).into())
}

fn digest_from_pg(bytes: Vec<u8>) -> Result<[u8; LEASE_REQUEST_DIGEST_BYTES], StorageError> {
    bytes.try_into().map_err(|_| {
        StorageError::PersistenceProtocol("persisted lease request_digest is not 32 bytes".into())
    })
}

fn parse_lease_row(row: &tokio_postgres::Row) -> Result<PersistedLeaseRow, StorageError> {
    let state_raw: String = row.get(3);
    Ok(PersistedLeaseRow {
        authority_era: u64_from_pg_i64(row.get(0), "authority_era")?,
        epoch: u64_from_pg_i64(row.get(1), "epoch")?,
        owner_instance: row.get(2),
        state: LeaseState::parse_str(&state_raw)?,
        ttl_ms: u64_from_pg_i64(row.get(4), "ttl_ms")?,
        expires_at_unix_ms: u64_from_pg_i64(row.get(5), "expires_at_unix_ms")?,
        acquired_at_unix_ms: u64_from_pg_i64(row.get(6), "acquired_at_unix_ms")?,
        revision: u64_from_pg_i64(row.get(7), "revision")?,
    })
}

fn parse_request_row(row: &tokio_postgres::Row) -> Result<PersistedRequestRow, StorageError> {
    let op_kind_raw: String = row.get(0);
    let result_state_raw: String = row.get(6);
    let _ = LeaseState::parse_str(&result_state_raw)?;
    Ok(PersistedRequestRow {
        op_kind: LeaseRequestKind::parse_str(&op_kind_raw)?,
        request_digest: digest_from_pg(row.get(1))?,
        outcome_status: row.get(2),
        result_authority_era: u64_from_pg_i64(row.get(3), "result_authority_era")?,
        result_epoch: u64_from_pg_i64(row.get(4), "result_epoch")?,
        result_owner_instance: row.get(5),
        result_expires_at_unix_ms: u64_from_pg_i64(row.get(7), "result_expires_at_unix_ms")?,
        result_revision: u64_from_pg_i64(row.get(8), "result_revision")?,
        error_detail: row.get(9),
    })
}

async fn query_pg_recovery_and_clock(
    transaction: &Transaction<'_>,
) -> Result<(bool, u64), StorageError> {
    let row = transaction
        .query_one(
            "SELECT pg_is_in_recovery(), GREATEST(FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT, 0)",
            &[],
        )
        .await?;
    let in_recovery: bool = row.get(0);
    let now_unix_ms = u64_from_pg_i64(row.get(1), "authority_now_unix_ms")?;
    Ok((in_recovery, now_unix_ms))
}

/// 在已持有全部权威与资源行锁的线性化点采集 PostgreSQL 权威时钟，并再次确认非只读恢复态。
/// Samples the authoritative PostgreSQL clock at the post-lock linearization point and re-verifies writable primary status.
async fn query_linearized_authority_clock(
    transaction: &Transaction<'_>,
) -> Result<u64, StorageError> {
    let (in_recovery, now_unix_ms) = query_pg_recovery_and_clock(transaction).await?;
    if in_recovery {
        return Err(StoreError::LeaseAuthorityUnavailable {
            reason: "postgresql backend is in read-only recovery".to_string(),
        }
        .into());
    }
    Ok(now_unix_ms)
}

async fn require_writable_authority_for_share(
    transaction: &Transaction<'_>,
    tenant_id: &str,
    local_writable: bool,
    create_if_missing: bool,
) -> Result<Option<u64>, StorageError> {
    if !local_writable {
        return Err(StoreError::LeaseAuthorityUnavailable {
            reason: "lease authority is marked read-only locally".to_string(),
        }
        .into());
    }
    let (in_recovery, _) = query_pg_recovery_and_clock(transaction).await?;
    if in_recovery {
        return Err(StoreError::LeaseAuthorityUnavailable {
            reason: "postgresql backend is in read-only recovery".to_string(),
        }
        .into());
    }
    let mut row = transaction
        .query_opt(
            "SELECT authority_era, writable FROM dbproxy_lease_authorities WHERE tenant_id = $1 FOR SHARE",
            &[&tenant_id],
        )
        .await?;
    if row.is_none() && create_if_missing {
        transaction
            .execute(
                "INSERT INTO dbproxy_lease_authorities (tenant_id) VALUES ($1) ON CONFLICT (tenant_id) DO NOTHING",
                &[&tenant_id],
            )
            .await?;
        row = transaction
            .query_opt(
                "SELECT authority_era, writable FROM dbproxy_lease_authorities WHERE tenant_id = $1 FOR SHARE",
                &[&tenant_id],
            )
            .await?;
    }
    let Some(row) = row else {
        return Ok(None);
    };
    let authority_era = u64_from_pg_i64(row.get(0), "authority_era")?;
    let db_writable: bool = row.get(1);
    if !db_writable {
        return Err(StoreError::LeaseAuthorityUnavailable {
            reason: "tenant lease authority is marked non-writable in postgresql".to_string(),
        }
        .into());
    }
    Ok(Some(authority_era))
}

async fn lock_lease_resource_exclusive(
    transaction: &Transaction<'_>,
    tenant_id: &str,
    resource_type: &str,
    resource_id: &str,
) -> Result<Option<PersistedLeaseRow>, StorageError> {
    let lock_key = advisory_lock_key("lease-resource", &[tenant_id, resource_type, resource_id]);
    transaction
        .query_one(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            &[&lock_key],
        )
        .await?;
    let row = transaction
        .query_opt(
            r#"
SELECT authority_era, epoch, owner_instance, state, ttl_ms,
       expires_at_unix_ms, acquired_at_unix_ms, revision
FROM dbproxy_resource_leases
WHERE tenant_id = $1 AND resource_type = $2 AND resource_id = $3
FOR UPDATE
"#,
            &[&tenant_id, &resource_type, &resource_id],
        )
        .await?;
    row.as_ref().map(parse_lease_row).transpose()
}

async fn load_lease_request_row(
    transaction: &Transaction<'_>,
    tenant_id: &str,
    resource_type: &str,
    resource_id: &str,
    request_id: &str,
) -> Result<Option<PersistedRequestRow>, StorageError> {
    let row = transaction
        .query_opt(
            r#"
SELECT op_kind, request_digest, outcome_status,
       result_authority_era, result_epoch, result_owner_instance,
       result_state, result_expires_at_unix_ms, result_revision, error_detail
FROM dbproxy_lease_requests
WHERE tenant_id = $1 AND resource_type = $2 AND resource_id = $3 AND request_id = $4
"#,
            &[&tenant_id, &resource_type, &resource_id, &request_id],
        )
        .await?;
    row.as_ref().map(parse_request_row).transpose()
}

#[allow(clippy::too_many_arguments)]
async fn insert_granted_lease_request(
    transaction: &Transaction<'_>,
    tenant_id: &str,
    resource_type: &str,
    resource_id: &str,
    request_id: &str,
    op_kind: LeaseRequestKind,
    request_digest: &[u8; LEASE_REQUEST_DIGEST_BYTES],
    record: &LeaseRecord,
) -> Result<(), StorageError> {
    let digest_slice: &[u8] = request_digest;
    transaction
        .execute(
            r#"
INSERT INTO dbproxy_lease_requests (
    tenant_id, resource_type, resource_id, request_id,
    op_kind, request_digest, outcome_status,
    result_authority_era, result_epoch, result_owner_instance,
    result_state, result_expires_at_unix_ms, result_revision, error_detail
)
VALUES ($1, $2, $3, $4, $5, $6, 'granted', $7, $8, $9, $10, $11, $12, '')
"#,
            &[
                &tenant_id,
                &resource_type,
                &resource_id,
                &request_id,
                &op_kind.as_str(),
                &digest_slice,
                &pg_i64_from_u64(record.authority_era, "result_authority_era")?,
                &pg_i64_from_u64(record.epoch, "result_epoch")?,
                &record.owner_instance,
                &record.state.as_str(),
                &pg_i64_from_u64(record.expires_at_unix_ms, "result_expires_at_unix_ms")?,
                &pg_i64_from_u64(record.revision, "result_revision")?,
            ],
        )
        .await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn evaluate_idempotent_replay(
    existing_request: &PersistedRequestRow,
    expected_op_kind: LeaseRequestKind,
    expected_digest: &[u8; LEASE_REQUEST_DIGEST_BYTES],
    request_id: &str,
    tenant_id: &str,
    resource_type: &str,
    resource_id: &str,
    current_era: u64,
    now_unix_ms: u64,
    current_row: Option<&PersistedLeaseRow>,
) -> Result<LeaseMutationOutcome, StorageError> {
    if existing_request.op_kind != expected_op_kind
        || &existing_request.request_digest != expected_digest
    {
        return Err(StoreError::LeaseRequestConflict {
            request_id: request_id.to_string(),
        }
        .into());
    }
    if existing_request.outcome_status == "conflict" {
        return Err(StoreError::LeaseRequestConflict {
            request_id: request_id.to_string(),
        }
        .into());
    }
    if existing_request.outcome_status != "granted" {
        return Err(StoreError::LeaseFenced {
            resource_type: resource_type.to_string(),
            resource_id: resource_id.to_string(),
            reason: if existing_request.error_detail.is_empty() {
                "prior lease request did not succeed".to_string()
            } else {
                existing_request.error_detail.clone()
            },
        }
        .into());
    }
    if current_era != existing_request.result_authority_era {
        return Err(StoreError::LeaseFenced {
            resource_type: resource_type.to_string(),
            resource_id: resource_id.to_string(),
            reason: format!(
                "replayed request authority_era {} is superseded by current authority_era {}",
                existing_request.result_authority_era, current_era
            ),
        }
        .into());
    }
    match expected_op_kind {
        LeaseRequestKind::Release => {
            // 释放请求已在同一 authority_era 提交；即使后续已有新所有者接管 epoch + 1，重放仍安全返回原已释放快照。
            // Release already committed in this authority_era; replay safely returns the released snapshot even if epoch + 1 was later acquired.
            let lease = match current_row {
                Some(row)
                    if row.authority_era == existing_request.result_authority_era
                        && row.epoch == existing_request.result_epoch
                        && row.owner_instance == existing_request.result_owner_instance
                        && row.state == LeaseState::Released =>
                {
                    row.to_record(tenant_id, resource_type, resource_id, now_unix_ms)
                }
                _ => LeaseRecord {
                    tenant_id: tenant_id.to_string(),
                    resource_type: resource_type.to_string(),
                    resource_id: resource_id.to_string(),
                    authority_era: existing_request.result_authority_era,
                    epoch: existing_request.result_epoch,
                    owner_instance: existing_request.result_owner_instance.clone(),
                    state: LeaseState::Released,
                    expires_at_unix_ms: existing_request.result_expires_at_unix_ms,
                    revision: existing_request.result_revision,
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
                }
                .into());
            };
            if row.authority_era != existing_request.result_authority_era
                || row.epoch != existing_request.result_epoch
                || row.owner_instance != existing_request.result_owner_instance
            {
                return Err(StoreError::LeaseFenced {
                    resource_type: resource_type.to_string(),
                    resource_id: resource_id.to_string(),
                    reason: format!(
                        "replayed request epoch {} is superseded by authoritative epoch {}",
                        existing_request.result_epoch, row.epoch
                    ),
                }
                .into());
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
                }
                .into());
            }
            Ok(LeaseMutationOutcome {
                lease: row.to_record(tenant_id, resource_type, resource_id, now_unix_ms),
                idempotent_replay: true,
                takeover_duration_ms: None,
            })
        }
    }
}

/// 在业务写入事务起始阶段按固定锁序锁定一组资源租约行并读取当前权威快照，供批量写入或事务校验使用。
/// Locks all referenced lease rows in deterministic `(resource_type, resource_id)` order at the
/// start of a write transaction so fenced writes serialize against takeovers without blocking each other.
pub(crate) async fn lock_lease_resources_for_write_in_tx(
    transaction: &Transaction<'_>,
    tenant_id: &str,
    resource_keys: &BTreeSet<(String, String)>,
    local_writable: bool,
) -> Result<LockedLeaseSnapshot, StorageError> {
    validate_tenant_id(tenant_id)?;
    let authority_era_opt =
        require_writable_authority_for_share(transaction, tenant_id, local_writable, false).await?;
    let Some(authority_era) = authority_era_opt else {
        let now_unix_ms = query_linearized_authority_clock(transaction).await?;
        return Ok(LockedLeaseSnapshot {
            authority_era: 1,
            now_unix_ms,
            rows: HashMap::new(),
        });
    };
    let mut rows = HashMap::with_capacity(resource_keys.len());
    for (resource_type, resource_id) in resource_keys {
        let lock_key =
            advisory_lock_key("lease-resource", &[tenant_id, resource_type, resource_id]);
        transaction
            .query_one(
                "SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))",
                &[&lock_key],
            )
            .await?;
        let row = transaction
            .query_opt(
                r#"
SELECT authority_era, epoch, owner_instance, state, ttl_ms,
       expires_at_unix_ms, acquired_at_unix_ms, revision
FROM dbproxy_resource_leases
WHERE tenant_id = $1 AND resource_type = $2 AND resource_id = $3
FOR SHARE
"#,
                &[&tenant_id, &resource_type, &resource_id],
            )
            .await?;
        let parsed = row.as_ref().map(parse_lease_row).transpose()?;
        rows.insert((resource_type.clone(), resource_id.clone()), parsed);
    }
    let now_unix_ms = query_linearized_authority_clock(transaction).await?;
    Ok(LockedLeaseSnapshot {
        authority_era,
        now_unix_ms,
        rows,
    })
}

/// 在同一 PostgreSQL 写入事务内按固定锁序校验全部 `LeaseFenceToken`；任一不满足即回滚拒绝。
/// Verifies all normalized `LeaseFenceToken` entries in the same PostgreSQL write transaction.
pub(crate) async fn verify_lease_fences_in_tx(
    transaction: &Transaction<'_>,
    tenant_id: &str,
    normalized_fences: &[LeaseFenceToken],
    local_writable: bool,
) -> Result<(), StorageError> {
    if normalized_fences.is_empty() {
        return Ok(());
    }
    let resource_keys: BTreeSet<(String, String)> = normalized_fences
        .iter()
        .map(|fence| (fence.resource_type.clone(), fence.resource_id.clone()))
        .collect();
    let locked = lock_lease_resources_for_write_in_tx(
        transaction,
        tenant_id,
        &resource_keys,
        local_writable,
    )
    .await?;
    locked.verify_tokens(normalized_fences)
}

fn checked_expires_at(now_unix_ms: u64, ttl_ms: u64) -> Result<u64, StorageError> {
    let expires_at = now_unix_ms
        .checked_add(ttl_ms)
        .ok_or(StoreError::InvalidField("lease expires_at overflow"))?;
    pg_i64_from_u64(expires_at, "lease expires_at_unix_ms")?;
    Ok(expires_at)
}

impl PostgresSnapshotStore {
    /// 以 `pending` 态抢占或接管资源租约；代次单调递增绝不归零，同 `request_id` 幂等重放。
    /// Acquires or takes over a resource lease in `pending` state with strictly monotonic `epoch`.
    pub async fn acquire_lease(
        &self,
        tenant_id: &str,
        request: AcquireLeaseRequest,
    ) -> Result<LeaseMutationOutcome, StorageError> {
        validate_tenant_id(tenant_id)?;
        request.validate()?;
        let digest = request.request_digest(tenant_id);
        let mut client = self
            .request_client("acquire_lease", Some(&request.request_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        let authority_era_opt = require_writable_authority_for_share(
            &transaction,
            tenant_id,
            self.is_lease_authority_writable(),
            true,
        )
        .await?;
        let current_era = authority_era_opt.ok_or_else(|| {
            StorageError::PersistenceProtocol("lease authority row missing after upsert".into())
        })?;
        let current_row = lock_lease_resource_exclusive(
            &transaction,
            tenant_id,
            &request.resource_type,
            &request.resource_id,
        )
        .await?;
        let now_unix_ms = query_linearized_authority_clock(&transaction).await?;

        if let Some(existing_req) = load_lease_request_row(
            &transaction,
            tenant_id,
            &request.resource_type,
            &request.resource_id,
            &request.request_id,
        )
        .await?
        {
            let outcome = evaluate_idempotent_replay(
                &existing_req,
                LeaseRequestKind::Acquire,
                &digest,
                &request.request_id,
                tenant_id,
                &request.resource_type,
                &request.resource_id,
                current_era,
                now_unix_ms,
                current_row.as_ref(),
            )?;
            transaction.commit().await?;
            return Ok(outcome);
        }

        let (next_epoch, next_revision) = match &current_row {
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
                    }
                    .into());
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
                        resource_type: request.resource_type,
                        resource_id: request.resource_id,
                    }
                    .into());
                }
                let next_revision = row.revision.checked_add(1).ok_or_else(|| {
                    StoreError::LeaseRevisionExhausted {
                        resource_type: request.resource_type.clone(),
                        resource_id: request.resource_id.clone(),
                    }
                })?;
                if i64::try_from(next_revision).is_err() {
                    return Err(StoreError::LeaseRevisionExhausted {
                        resource_type: request.resource_type,
                        resource_id: request.resource_id,
                    }
                    .into());
                }
                (next_epoch, next_revision)
            }
        };

        let expires_at_unix_ms = checked_expires_at(now_unix_ms, request.pending_ttl_ms)?;
        let digest_slice: &[u8] = &digest;
        transaction
            .execute(
                r#"
INSERT INTO dbproxy_resource_leases (
    tenant_id, resource_type, resource_id, authority_era, epoch,
    owner_instance, state, ttl_ms, expires_at_unix_ms, acquired_at_unix_ms,
    revision, last_request_id, last_request_digest
)
VALUES ($1, $2, $3, $4, $5, $6, 'pending', $7, $8, $9, $10, $11, $12)
ON CONFLICT (tenant_id, resource_type, resource_id) DO UPDATE
SET authority_era = EXCLUDED.authority_era,
    epoch = EXCLUDED.epoch,
    owner_instance = EXCLUDED.owner_instance,
    state = 'pending',
    ttl_ms = EXCLUDED.ttl_ms,
    expires_at_unix_ms = EXCLUDED.expires_at_unix_ms,
    acquired_at_unix_ms = EXCLUDED.acquired_at_unix_ms,
    revision = EXCLUDED.revision,
    last_request_id = EXCLUDED.last_request_id,
    last_request_digest = EXCLUDED.last_request_digest,
    updated_at = clock_timestamp()
"#,
                &[
                    &tenant_id,
                    &request.resource_type,
                    &request.resource_id,
                    &pg_i64_from_u64(current_era, "authority_era")?,
                    &pg_i64_from_u64(next_epoch, "epoch")?,
                    &request.owner_instance,
                    &pg_i64_from_u64(request.ttl_ms, "ttl_ms")?,
                    &pg_i64_from_u64(expires_at_unix_ms, "expires_at_unix_ms")?,
                    &pg_i64_from_u64(now_unix_ms, "acquired_at_unix_ms")?,
                    &pg_i64_from_u64(next_revision, "revision")?,
                    &request.request_id,
                    &digest_slice,
                ],
            )
            .await?;

        let record = LeaseRecord {
            tenant_id: tenant_id.to_string(),
            resource_type: request.resource_type.clone(),
            resource_id: request.resource_id.clone(),
            authority_era: current_era,
            epoch: next_epoch,
            owner_instance: request.owner_instance,
            state: LeaseState::Pending,
            expires_at_unix_ms,
            revision: next_revision,
            authority_now_unix_ms: now_unix_ms,
        };
        insert_granted_lease_request(
            &transaction,
            tenant_id,
            &request.resource_type,
            &request.resource_id,
            &request.request_id,
            LeaseRequestKind::Acquire,
            &digest,
            &record,
        )
        .await?;
        transaction.commit().await?;
        Ok(LeaseMutationOutcome {
            lease: record,
            idempotent_replay: false,
            takeover_duration_ms: None,
        })
    }

    /// 激活处于 `pending` 且未过期的租约为 `active`，并正式开放受保护写权限。
    /// Activates an unexpired `pending` lease into `active`, enabling protected writes.
    pub async fn activate_lease(
        &self,
        tenant_id: &str,
        request: ActivateLeaseRequest,
    ) -> Result<LeaseMutationOutcome, StorageError> {
        validate_tenant_id(tenant_id)?;
        request.validate()?;
        let digest = request.request_digest(tenant_id);
        let mut client = self
            .request_client("activate_lease", Some(&request.request_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        let authority_era_opt = require_writable_authority_for_share(
            &transaction,
            tenant_id,
            self.is_lease_authority_writable(),
            true,
        )
        .await?;
        let current_era = authority_era_opt.ok_or_else(|| {
            StorageError::PersistenceProtocol("lease authority row missing after upsert".into())
        })?;
        let current_row = lock_lease_resource_exclusive(
            &transaction,
            tenant_id,
            &request.resource_type,
            &request.resource_id,
        )
        .await?;
        let now_unix_ms = query_linearized_authority_clock(&transaction).await?;

        if let Some(existing_req) = load_lease_request_row(
            &transaction,
            tenant_id,
            &request.resource_type,
            &request.resource_id,
            &request.request_id,
        )
        .await?
        {
            let outcome = evaluate_idempotent_replay(
                &existing_req,
                LeaseRequestKind::Activate,
                &digest,
                &request.request_id,
                tenant_id,
                &request.resource_type,
                &request.resource_id,
                current_era,
                now_unix_ms,
                current_row.as_ref(),
            )?;
            transaction.commit().await?;
            return Ok(outcome);
        }

        let Some(row) = current_row else {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "lease does not exist".to_string(),
            }
            .into());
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
            }
            .into());
        }
        if row.state != LeaseState::Pending {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: format!(
                    "lease must be pending to activate, found {}",
                    row.state.as_str()
                ),
            }
            .into());
        }
        if now_unix_ms >= row.expires_at_unix_ms {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "pending lease expired before activation".to_string(),
            }
            .into());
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
                resource_type: request.resource_type,
                resource_id: request.resource_id,
            }
            .into());
        }
        let expires_at_unix_ms = checked_expires_at(now_unix_ms, row.ttl_ms)?;
        let digest_slice: &[u8] = &digest;
        transaction
            .execute(
                r#"
UPDATE dbproxy_resource_leases
SET state = 'active',
    expires_at_unix_ms = $4,
    revision = $5,
    last_request_id = $6,
    last_request_digest = $7,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND resource_type = $2 AND resource_id = $3
"#,
                &[
                    &tenant_id,
                    &request.resource_type,
                    &request.resource_id,
                    &pg_i64_from_u64(expires_at_unix_ms, "expires_at_unix_ms")?,
                    &pg_i64_from_u64(next_revision, "revision")?,
                    &request.request_id,
                    &digest_slice,
                ],
            )
            .await?;

        let record = LeaseRecord {
            tenant_id: tenant_id.to_string(),
            resource_type: request.resource_type.clone(),
            resource_id: request.resource_id.clone(),
            authority_era: current_era,
            epoch: row.epoch,
            owner_instance: row.owner_instance,
            state: LeaseState::Active,
            expires_at_unix_ms,
            revision: next_revision,
            authority_now_unix_ms: now_unix_ms,
        };
        insert_granted_lease_request(
            &transaction,
            tenant_id,
            &request.resource_type,
            &request.resource_id,
            &request.request_id,
            LeaseRequestKind::Activate,
            &digest,
            &record,
        )
        .await?;
        transaction.commit().await?;
        let takeover_duration_ms =
            (row.epoch > 1).then(|| now_unix_ms.saturating_sub(row.acquired_at_unix_ms));
        Ok(LeaseMutationOutcome {
            lease: record,
            idempotent_replay: false,
            takeover_duration_ms,
        })
    }

    /// 续租当前处于 `active` 且未过期的租约；过期、被接管或代次不匹配一律返回 `LeaseFenced`。
    /// Renews an active, unexpired lease; returns `LeaseFenced` on expiry or mismatch.
    pub async fn renew_lease(
        &self,
        tenant_id: &str,
        request: RenewLeaseRequest,
    ) -> Result<LeaseMutationOutcome, StorageError> {
        validate_tenant_id(tenant_id)?;
        request.validate()?;
        let digest = request.request_digest(tenant_id);
        let mut client = self
            .request_client("renew_lease", Some(&request.request_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        let authority_era_opt = require_writable_authority_for_share(
            &transaction,
            tenant_id,
            self.is_lease_authority_writable(),
            true,
        )
        .await?;
        let current_era = authority_era_opt.ok_or_else(|| {
            StorageError::PersistenceProtocol("lease authority row missing after upsert".into())
        })?;
        let current_row = lock_lease_resource_exclusive(
            &transaction,
            tenant_id,
            &request.resource_type,
            &request.resource_id,
        )
        .await?;
        let now_unix_ms = query_linearized_authority_clock(&transaction).await?;

        if let Some(existing_req) = load_lease_request_row(
            &transaction,
            tenant_id,
            &request.resource_type,
            &request.resource_id,
            &request.request_id,
        )
        .await?
        {
            let outcome = evaluate_idempotent_replay(
                &existing_req,
                LeaseRequestKind::Renew,
                &digest,
                &request.request_id,
                tenant_id,
                &request.resource_type,
                &request.resource_id,
                current_era,
                now_unix_ms,
                current_row.as_ref(),
            )?;
            transaction.commit().await?;
            return Ok(outcome);
        }

        let Some(row) = current_row else {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "lease does not exist".to_string(),
            }
            .into());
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
            }
            .into());
        }
        if row.state != LeaseState::Active {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: format!(
                    "lease must be active to renew, found {}",
                    row.state.as_str()
                ),
            }
            .into());
        }
        if now_unix_ms >= row.expires_at_unix_ms {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "lease already expired before renew".to_string(),
            }
            .into());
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
                resource_type: request.resource_type,
                resource_id: request.resource_id,
            }
            .into());
        }
        let expires_at_unix_ms = checked_expires_at(now_unix_ms, request.ttl_ms)?;
        let digest_slice: &[u8] = &digest;
        transaction
            .execute(
                r#"
UPDATE dbproxy_resource_leases
SET ttl_ms = $4,
    expires_at_unix_ms = $5,
    revision = $6,
    last_request_id = $7,
    last_request_digest = $8,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND resource_type = $2 AND resource_id = $3
"#,
                &[
                    &tenant_id,
                    &request.resource_type,
                    &request.resource_id,
                    &pg_i64_from_u64(request.ttl_ms, "ttl_ms")?,
                    &pg_i64_from_u64(expires_at_unix_ms, "expires_at_unix_ms")?,
                    &pg_i64_from_u64(next_revision, "revision")?,
                    &request.request_id,
                    &digest_slice,
                ],
            )
            .await?;

        let record = LeaseRecord {
            tenant_id: tenant_id.to_string(),
            resource_type: request.resource_type.clone(),
            resource_id: request.resource_id.clone(),
            authority_era: current_era,
            epoch: row.epoch,
            owner_instance: row.owner_instance,
            state: LeaseState::Active,
            expires_at_unix_ms,
            revision: next_revision,
            authority_now_unix_ms: now_unix_ms,
        };
        insert_granted_lease_request(
            &transaction,
            tenant_id,
            &request.resource_type,
            &request.resource_id,
            &request.request_id,
            LeaseRequestKind::Renew,
            &digest,
            &record,
        )
        .await?;
        transaction.commit().await?;
        Ok(LeaseMutationOutcome {
            lease: record,
            idempotent_replay: false,
            takeover_duration_ms: None,
        })
    }

    /// 主动释放当前租约（`pending` 或 `active`）；保留最后 `epoch` 绝不删行或归零。
    /// Releases a `pending` or `active` lease while retaining `epoch` monotonically (never deletes or resets).
    pub async fn release_lease(
        &self,
        tenant_id: &str,
        request: ReleaseLeaseRequest,
    ) -> Result<LeaseMutationOutcome, StorageError> {
        validate_tenant_id(tenant_id)?;
        request.validate()?;
        let digest = request.request_digest(tenant_id);
        let mut client = self
            .request_client("release_lease", Some(&request.request_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        let authority_era_opt = require_writable_authority_for_share(
            &transaction,
            tenant_id,
            self.is_lease_authority_writable(),
            true,
        )
        .await?;
        let current_era = authority_era_opt.ok_or_else(|| {
            StorageError::PersistenceProtocol("lease authority row missing after upsert".into())
        })?;
        let current_row = lock_lease_resource_exclusive(
            &transaction,
            tenant_id,
            &request.resource_type,
            &request.resource_id,
        )
        .await?;
        let now_unix_ms = query_linearized_authority_clock(&transaction).await?;

        if let Some(existing_req) = load_lease_request_row(
            &transaction,
            tenant_id,
            &request.resource_type,
            &request.resource_id,
            &request.request_id,
        )
        .await?
        {
            let outcome = evaluate_idempotent_replay(
                &existing_req,
                LeaseRequestKind::Release,
                &digest,
                &request.request_id,
                tenant_id,
                &request.resource_type,
                &request.resource_id,
                current_era,
                now_unix_ms,
                current_row.as_ref(),
            )?;
            transaction.commit().await?;
            return Ok(outcome);
        }

        let Some(row) = current_row else {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "lease does not exist".to_string(),
            }
            .into());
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
            }
            .into());
        }
        if !matches!(row.state, LeaseState::Pending | LeaseState::Active) {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: format!("lease is already {}", row.state.as_str()),
            }
            .into());
        }
        if now_unix_ms >= row.expires_at_unix_ms {
            return Err(StoreError::LeaseFenced {
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                reason: "lease already expired before release".to_string(),
            }
            .into());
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
                resource_type: request.resource_type,
                resource_id: request.resource_id,
            }
            .into());
        }
        let released_expires_at = row.expires_at_unix_ms.min(now_unix_ms);
        let digest_slice: &[u8] = &digest;
        transaction
            .execute(
                r#"
UPDATE dbproxy_resource_leases
SET state = 'released',
    expires_at_unix_ms = $4,
    revision = $5,
    last_request_id = $6,
    last_request_digest = $7,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND resource_type = $2 AND resource_id = $3
"#,
                &[
                    &tenant_id,
                    &request.resource_type,
                    &request.resource_id,
                    &pg_i64_from_u64(released_expires_at, "expires_at_unix_ms")?,
                    &pg_i64_from_u64(next_revision, "revision")?,
                    &request.request_id,
                    &digest_slice,
                ],
            )
            .await?;

        let record = LeaseRecord {
            tenant_id: tenant_id.to_string(),
            resource_type: request.resource_type.clone(),
            resource_id: request.resource_id.clone(),
            authority_era: current_era,
            epoch: row.epoch,
            owner_instance: row.owner_instance,
            state: LeaseState::Released,
            expires_at_unix_ms: released_expires_at,
            revision: next_revision,
            authority_now_unix_ms: now_unix_ms,
        };
        insert_granted_lease_request(
            &transaction,
            tenant_id,
            &request.resource_type,
            &request.resource_id,
            &request.request_id,
            LeaseRequestKind::Release,
            &digest,
            &record,
        )
        .await?;
        transaction.commit().await?;
        Ok(LeaseMutationOutcome {
            lease: record,
            idempotent_replay: false,
            takeover_duration_ms: None,
        })
    }

    /// 只读查询资源租约、当前 `authority_era`、可写状态与权威服务器时钟（不触发写入，可用于观测只读态）。
    /// Read-only query of a resource lease, current `authority_era`, writability, and authority clock.
    pub async fn get_lease(
        &self,
        tenant_id: &str,
        request: GetLeaseRequest,
    ) -> Result<GetLeaseOutcome, StorageError> {
        validate_tenant_id(tenant_id)?;
        request.validate()?;
        let mut client = self
            .read_client("get_lease", Some(&request.resource_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresReadOperation);
        client.ensure_connected().await?;
        let row = client
            .query_one(
                r#"
SELECT
    pg_is_in_recovery() AS in_recovery,
    GREATEST(FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT, 0) AS now_unix_ms,
    COALESCE(a.authority_era, 1) AS current_era,
    COALESCE(a.writable, TRUE) AS db_writable,
    l.authority_era,
    l.epoch,
    l.owner_instance,
    l.state,
    l.ttl_ms,
    l.expires_at_unix_ms,
    l.acquired_at_unix_ms,
    l.revision
FROM (SELECT 1) AS anchor
LEFT JOIN dbproxy_lease_authorities AS a
  ON a.tenant_id = $1
LEFT JOIN dbproxy_resource_leases AS l
  ON l.tenant_id = $1
 AND l.resource_type = $2
 AND l.resource_id = $3
"#,
                &[&tenant_id, &request.resource_type, &request.resource_id],
            )
            .await?;
        let in_recovery: bool = row.get(0);
        let authority_now_unix_ms = u64_from_pg_i64(row.get(1), "authority_now_unix_ms")?;
        let authority_era = u64_from_pg_i64(row.get(2), "authority_era")?;
        let db_writable: bool = row.get(3);
        let authority_writable = self.is_lease_authority_writable() && !in_recovery && db_writable;
        let lease_era: Option<i64> = row.get(4);
        let lease = if let Some(lease_era) = lease_era {
            let state_raw: String = row.get(7);
            Some(LeaseRecord {
                tenant_id: tenant_id.to_string(),
                resource_type: request.resource_type,
                resource_id: request.resource_id,
                authority_era: u64_from_pg_i64(lease_era, "lease.authority_era")?,
                epoch: u64_from_pg_i64(row.get(5), "lease.epoch")?,
                owner_instance: row.get(6),
                state: LeaseState::parse_str(&state_raw)?,
                expires_at_unix_ms: u64_from_pg_i64(row.get(9), "lease.expires_at_unix_ms")?,
                revision: u64_from_pg_i64(row.get(11), "lease.revision")?,
                authority_now_unix_ms,
            })
        } else {
            None
        };
        Ok(GetLeaseOutcome {
            lease,
            authority_era,
            authority_writable,
            authority_now_unix_ms,
        })
    }

    /// 备份恢复或权威重建后旋转租户 `authority_era`：单调递增 `authority_era` 并使全部既有活跃/待激活租约失效（保留 `epoch`）。
    /// Rotates tenant `authority_era` after backup restore, invalidating all prior active/pending leases while preserving `epoch`.
    pub async fn rotate_lease_authority_era(
        &self,
        tenant_id: &str,
        request: RotateLeaseAuthorityEraRequest,
    ) -> Result<RotateLeaseAuthorityEraOutcome, StorageError> {
        validate_tenant_id(tenant_id)?;
        request.validate()?;
        if !self.is_lease_authority_writable() {
            return Err(StoreError::LeaseAuthorityUnavailable {
                reason: "lease authority is marked read-only locally".to_string(),
            }
            .into());
        }
        let mut client = self
            .request_client("rotate_lease_authority_era", Some(tenant_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        let (in_recovery, _) = query_pg_recovery_and_clock(&transaction).await?;
        if in_recovery {
            return Err(StoreError::LeaseAuthorityUnavailable {
                reason: "postgresql backend is in read-only recovery".to_string(),
            }
            .into());
        }
        transaction
            .execute(
                "INSERT INTO dbproxy_lease_authorities (tenant_id) VALUES ($1) ON CONFLICT (tenant_id) DO NOTHING",
                &[&tenant_id],
            )
            .await?;
        let authority_row = transaction
            .query_one(
                "SELECT authority_era, writable FROM dbproxy_lease_authorities WHERE tenant_id = $1 FOR UPDATE",
                &[&tenant_id],
            )
            .await?;
        let now_unix_ms = query_linearized_authority_clock(&transaction).await?;
        let previous_authority_era = u64_from_pg_i64(authority_row.get(0), "authority_era")?;
        let db_writable: bool = authority_row.get(1);
        if !db_writable {
            return Err(StoreError::LeaseAuthorityUnavailable {
                reason: "tenant lease authority is marked non-writable in postgresql".to_string(),
            }
            .into());
        }
        let new_authority_era =
            previous_authority_era
                .checked_add(1)
                .ok_or_else(|| StoreError::LeaseEraExhausted {
                    tenant_id: tenant_id.to_string(),
                })?;
        if i64::try_from(new_authority_era).is_err() {
            return Err(StoreError::LeaseEraExhausted {
                tenant_id: tenant_id.to_string(),
            }
            .into());
        }
        transaction
            .execute(
                r#"
UPDATE dbproxy_lease_authorities
SET authority_era = $2,
    last_rotation_reason = $3,
    last_rotated_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE tenant_id = $1
"#,
                &[
                    &tenant_id,
                    &pg_i64_from_u64(new_authority_era, "authority_era")?,
                    &request.reason,
                ],
            )
            .await?;
        let invalidated_leases = transaction
            .execute(
                r#"
UPDATE dbproxy_resource_leases
SET state = 'released',
    expires_at_unix_ms = LEAST(expires_at_unix_ms, $2),
    revision = revision + 1,
    updated_at = clock_timestamp()
WHERE tenant_id = $1
  AND state IN ('pending', 'active')
"#,
                &[&tenant_id, &pg_i64_from_u64(now_unix_ms, "now_unix_ms")?],
            )
            .await?;
        transaction.commit().await?;
        Ok(RotateLeaseAuthorityEraOutcome {
            previous_authority_era,
            new_authority_era,
            invalidated_leases,
            rotated_at_unix_ms: now_unix_ms,
        })
    }

    /// 供运维与集成测试显式切换数据库中的 `dbproxy_lease_authorities.writable` 状态。
    /// Explicitly toggles `dbproxy_lease_authorities.writable` in PostgreSQL for operations/tests.
    pub async fn set_persisted_lease_authority_writable(
        &self,
        tenant_id: &str,
        writable: bool,
    ) -> Result<(), StorageError> {
        validate_tenant_id(tenant_id)?;
        let mut client = self
            .request_client("set_persisted_lease_authority_writable", Some(tenant_id), 1)
            .await?;
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        transaction
            .execute(
                r#"
INSERT INTO dbproxy_lease_authorities (tenant_id, writable)
VALUES ($1, $2)
ON CONFLICT (tenant_id) DO UPDATE
SET writable = EXCLUDED.writable,
    updated_at = clock_timestamp()
"#,
                &[&tenant_id, &writable],
            )
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    /// 有界分批清理严格早于 `cutoff_ms`（`created_at < cutoff`）的过期租约幂等回执。
    /// 使用独立维护连接与 `FOR UPDATE SKIP LOCKED`，崩溃后可幂等重入，不阻塞在线租约操作。
    ///
    /// Bounded batch purge of expired `dbproxy_lease_requests` rows strictly older than `cutoff_ms`
    /// (`created_at < cutoff`). Uses the dedicated maintenance connection with `FOR UPDATE SKIP LOCKED`.
    pub async fn purge_expired_lease_requests(
        &self,
        cutoff_ms: u64,
        batch_size: u64,
    ) -> Result<u64, StorageError> {
        let pg_cutoff_ms = pg_i64_from_u64(cutoff_ms, "cutoff_ms")?;
        let pg_batch_size = validate_lease_request_purge_batch_size(batch_size)?;
        let mut client = self
            .client
            .lock_for("purge_expired_lease_requests", None, 0, None)
            .await
            .expect("unbounded maintenance lock");
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        transaction
            .batch_execute("SET LOCAL statement_timeout='5s'; SET LOCAL lock_timeout='100ms'")
            .await?;
        let row = transaction
            .query_one(
                include_str!("lease_request_purge.sql"),
                &[&pg_cutoff_ms, &pg_batch_size],
            )
            .await?;
        transaction.commit().await?;
        u64_from_pg_i64(row.get(0), "purged_lease_requests")
    }
}

impl TieredSnapshotStore {
    pub async fn acquire_lease(
        &self,
        tenant_id: &str,
        request: AcquireLeaseRequest,
    ) -> Result<LeaseMutationOutcome, StorageError> {
        self.postgres.acquire_lease(tenant_id, request).await
    }

    pub async fn activate_lease(
        &self,
        tenant_id: &str,
        request: ActivateLeaseRequest,
    ) -> Result<LeaseMutationOutcome, StorageError> {
        self.postgres.activate_lease(tenant_id, request).await
    }

    pub async fn renew_lease(
        &self,
        tenant_id: &str,
        request: RenewLeaseRequest,
    ) -> Result<LeaseMutationOutcome, StorageError> {
        self.postgres.renew_lease(tenant_id, request).await
    }

    pub async fn release_lease(
        &self,
        tenant_id: &str,
        request: ReleaseLeaseRequest,
    ) -> Result<LeaseMutationOutcome, StorageError> {
        self.postgres.release_lease(tenant_id, request).await
    }

    pub async fn get_lease(
        &self,
        tenant_id: &str,
        request: GetLeaseRequest,
    ) -> Result<GetLeaseOutcome, StorageError> {
        self.postgres.get_lease(tenant_id, request).await
    }

    pub async fn rotate_lease_authority_era(
        &self,
        tenant_id: &str,
        request: RotateLeaseAuthorityEraRequest,
    ) -> Result<RotateLeaseAuthorityEraOutcome, StorageError> {
        self.postgres
            .rotate_lease_authority_era(tenant_id, request)
            .await
    }
}

/// 归并去重多组租约凭证引用的资源键，确保在事务开始前按确定性字典序加锁。
/// Collects all distinct `(resource_type, resource_id)` keys across batch and per-item fences.
pub(crate) fn collect_sorted_fence_resource_keys(
    batch_fences: &[LeaseFenceToken],
    per_item_fences: &[Vec<LeaseFenceToken>],
) -> BTreeSet<(String, String)> {
    let mut keys = BTreeSet::new();
    for fence in batch_fences {
        keys.insert((fence.resource_type.clone(), fence.resource_id.clone()));
    }
    for fences in per_item_fences {
        for fence in fences {
            keys.insert((fence.resource_type.clone(), fence.resource_id.clone()));
        }
    }
    keys
}

/// 规范化一批快照写的逐条租约凭证，返回规范化结果（不中断兄弟项校验）。
/// Normalizes per-item fence slices without failing unrelated sibling entries.
pub(crate) fn normalize_per_item_fences(
    per_item: &[Vec<LeaseFenceToken>],
) -> Vec<Result<Vec<LeaseFenceToken>, StorageError>> {
    per_item
        .iter()
        .map(|fences| normalize_lease_fences(fences).map_err(StorageError::from))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migration_020_enforces_monotonic_lease_schema_and_constraints() {
        let sql = include_str!("../migrations/020_lease_authority.sql");
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS dbproxy_lease_authorities"));
        assert!(sql.contains("authority_era BIGINT NOT NULL DEFAULT 1 CHECK (authority_era >= 1)"));
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS dbproxy_resource_leases"));
        assert!(sql.contains("PRIMARY KEY (tenant_id, resource_type, resource_id)"));
        assert!(
            sql.contains("state TEXT NOT NULL CHECK (state IN ('pending', 'active', 'released'))")
        );
        assert!(sql.contains("octet_length(last_request_digest) = 32"));
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS dbproxy_lease_requests"));
        assert!(sql.contains("PRIMARY KEY (tenant_id, resource_type, resource_id, request_id)"));
        assert!(sql.contains("dbproxy_resource_leases_state_expiry"));
        assert!(sql.contains("dbproxy_lease_requests_created_at"));
    }

    #[test]
    fn lease_request_purge_sql_enforces_strict_cutoff_index_order_and_skip_locked() {
        let sql = include_str!("lease_request_purge.sql");
        assert!(sql.contains("FROM dbproxy_lease_requests"));
        assert!(sql.contains("WHERE created_at <"));
        assert!(!sql.contains("WHERE created_at <="));
        assert!(
            sql.contains("ORDER BY created_at, tenant_id, resource_type, resource_id, request_id")
        );
        assert!(sql.contains("FOR UPDATE SKIP LOCKED"));
        assert!(sql.contains("LIMIT $2"));
        assert!(sql.contains("DELETE FROM dbproxy_lease_requests"));
    }

    #[test]
    fn lease_request_purge_batch_size_bounds_are_enforced() {
        assert_eq!(
            validate_lease_request_purge_batch_size(DEFAULT_LEASE_REQUEST_PURGE_BATCH_SIZE)
                .unwrap(),
            DEFAULT_LEASE_REQUEST_PURGE_BATCH_SIZE as i64
        );
        assert_eq!(
            validate_lease_request_purge_batch_size(MAX_LEASE_REQUEST_PURGE_BATCH_SIZE).unwrap(),
            MAX_LEASE_REQUEST_PURGE_BATCH_SIZE as i64
        );
        assert!(matches!(
            validate_lease_request_purge_batch_size(0),
            Err(StorageError::InvalidLeaseRequestPurgeBatchSize { limit: 0 })
        ));
        assert!(matches!(
            validate_lease_request_purge_batch_size(MAX_LEASE_REQUEST_PURGE_BATCH_SIZE + 1),
            Err(StorageError::InvalidLeaseRequestPurgeBatchSize { .. })
        ));
    }

    #[test]
    fn locked_lease_snapshot_rejects_stale_era_epoch_state_owner_and_expiry() {
        let mut rows = HashMap::new();
        rows.insert(
            ("map_instance".to_string(), "zone-1".to_string()),
            Some(PersistedLeaseRow {
                authority_era: 2,
                epoch: 5,
                owner_instance: "game-2#b".to_string(),
                state: LeaseState::Active,
                ttl_ms: 10_000,
                expires_at_unix_ms: 2_000,
                acquired_at_unix_ms: 1_000,
                revision: 3,
            }),
        );
        let snapshot = LockedLeaseSnapshot {
            authority_era: 2,
            now_unix_ms: 1_500,
            rows,
        };
        let valid = LeaseFenceToken {
            resource_type: "map_instance".into(),
            resource_id: "zone-1".into(),
            authority_era: 2,
            epoch: 5,
            owner_instance: "game-2#b".into(),
        };
        assert!(snapshot.verify_tokens(std::slice::from_ref(&valid)).is_ok());

        let stale_epoch = LeaseFenceToken {
            epoch: 4,
            ..valid.clone()
        };
        assert!(matches!(
            snapshot.verify_tokens(&[stale_epoch]),
            Err(StorageError::Core(StoreError::LeaseFenced { .. }))
        ));

        let stale_era = LeaseFenceToken {
            authority_era: 1,
            ..valid.clone()
        };
        assert!(matches!(
            snapshot.verify_tokens(&[stale_era]),
            Err(StorageError::Core(StoreError::LeaseFenced { .. }))
        ));

        let wrong_owner = LeaseFenceToken {
            owner_instance: "game-1#a".into(),
            ..valid.clone()
        };
        assert!(matches!(
            snapshot.verify_tokens(&[wrong_owner]),
            Err(StorageError::Core(StoreError::LeaseFenced { .. }))
        ));

        let expired = LockedLeaseSnapshot {
            now_unix_ms: 2_000,
            ..snapshot
        };
        assert!(matches!(
            expired.verify_tokens(&[valid]),
            Err(StorageError::Core(StoreError::LeaseFenced { .. }))
        ));
    }
}
