//! PostgreSQL 生产者幂等回执水位线事务判定、固定锁序与有界分批清理。
//! PostgreSQL producer idempotency watermark evaluation, fixed lock ordering, and bounded batch purge.
//!
//! 固定锁序：所有流写与控制事务一律先对 `dbproxy_producer_authorities` 加 `FOR SHARE`（旋转代次加 `FOR UPDATE`），
//! 再以 `SELECT ... FOR UPDATE` 锁定 `dbproxy_producer_streams` 行，
//! 再访问 `dbproxy_producer_sealed_epochs`、`dbproxy_producer_results`、`dbproxy_operation_claims` 及按 `(namespace, key)` 排序的业务快照表。
//! Fixed lock ordering: stream write/control transactions take `FOR SHARE` on `dbproxy_producer_authorities`
//! (`FOR UPDATE` for `rotate_producer_stream_era`), then lock `dbproxy_producer_streams` via `SELECT ... FOR UPDATE`,
//! then access `dbproxy_producer_sealed_epochs`, `dbproxy_producer_results`, `dbproxy_operation_claims`,
//! and snapshots in sorted `(namespace, key)` order.

use std::collections::HashMap;

use tiangz_dbproxy_core::{
    AdvanceProducerWatermarkRequest, DEFAULT_MAX_UNACKED_WINDOW, GetProducerStreamResultRequest,
    LeaseFenceToken, OpenProducerStreamRequest, PRODUCER_DIGEST_BYTES,
    PRODUCER_MULTI_TRANSACTION_OP_KIND, PRODUCER_SKIP_OP_KIND, ProducerEnforcementMode,
    ProducerEpochSealOutcome, ProducerMultiTransactionOutcome, ProducerMultiTransactionalWrite,
    ProducerSealedEpochRecord, ProducerStreamResultOutcome, ProducerStreamResultRecord,
    ProducerStreamState, ProducerWatermarkAdvanceOutcome, ProducerWatermarkStats, Revision,
    RotateProducerStreamEraOutcome, RotateProducerStreamEraRequest, SealProducerEpochRequest,
    SkipProducerSeqOutcome, SkipProducerStreamSeqRequest, StoreError, TransactionRecordReceipt,
    compute_producer_skip_digest, decode_producer_result_outcome, encode_producer_result_outcome,
    format_producer_operation_id, normalize_lease_fences, validate_max_unacked_window,
    validate_persisted_text, validate_positive_persisted_u64, validate_producer_id,
};
use tokio_postgres::Transaction;

use crate::{
    PostgresSnapshotStore, StorageError, TieredSnapshotStore, advisory_lock_key, cache_repair,
    claim_operation, latency::Stage, persist_transactional_snapshot, revision_from_i64,
    snapshot_from_transactional_write,
};

/// 单批清理已退休生产者回执的默认上限。
/// Default bounded batch size for purging retired producer stream results.
pub const DEFAULT_PRODUCER_RESULT_PURGE_BATCH_SIZE: u64 = 500;

/// 单批清理已退休生产者回执的硬上限。
/// Upper bound on a single producer result purge batch.
pub const MAX_PRODUCER_RESULT_PURGE_BATCH_SIZE: u64 = 10_000;

/// 已封代次记录（`dbproxy_producer_sealed_epochs`）默认保留时长（秒；默认 7 天）。
/// Default retention duration for `dbproxy_producer_sealed_epochs` rows (7 days).
pub const DEFAULT_PRODUCER_SEALED_EPOCH_RETENTION_SECS: u64 = 7 * 86_400;

/// 已封代次记录最小允许配置的保留时长（秒；1 小时下限）。
/// Lower bound for configurable `dbproxy_producer_sealed_epochs` retention duration (1 hour).
pub const MIN_PRODUCER_SEALED_EPOCH_RETENTION_SECS: u64 = 3_600;

/// 已封代次记录最大允许配置的保留时长（秒；10 年上限）。
/// Upper bound for configurable `dbproxy_producer_sealed_epochs` retention duration (10 years).
pub const MAX_PRODUCER_SEALED_EPOCH_RETENTION_SECS: u64 = 315_360_000;

/// 单次写入或查询的额外低基数观测信号（仅用于服务端指标计数）。
/// Low-cardinality observation flags returned alongside producer stream results for metrics.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ProducerStreamObservation {
    /// `observe_only` 模式下命中预测水位线（未拒绝）时为 `true`。
    /// `true` when an `observe_only` stream observed a request at or below `observed_retired_through`.
    pub observed_expired_prediction: bool,
}

#[derive(Clone, Debug)]
struct StreamRow {
    stream_era: u64,
    owner_epoch: u64,
    active_epoch: u64,
    retired_through: u64,
    observed_retired_through: u64,
    sealed_max_epoch: u64,
    sealed_last_seq: u64,
    max_unacked_window: u64,
    enforcement_mode: ProducerEnforcementMode,
}

impl StreamRow {
    /// 计算准入窗口与未确认统计使用的有效水位线基线：
    /// `Enforce` 严格使用 `retired_through`；`ObserveOnly` 使用 `retired_through.max(observed_retired_through)`，
    /// 避免灰度推进超过首个窗口宽度后被卡死（拒绝与物理清理仍严格只看 `retired_through`）。
    /// Effective watermark baseline for admission window & unacked stats; enforcement and purge
    /// always use `retired_through` exclusively.
    const fn effective_window_watermark(&self) -> u64 {
        match self.enforcement_mode {
            ProducerEnforcementMode::Enforce => self.retired_through,
            ProducerEnforcementMode::ObserveOnly => {
                if self.observed_retired_through > self.retired_through {
                    self.observed_retired_through
                } else {
                    self.retired_through
                }
            }
        }
    }
}

fn validate_tenant_id(tenant_id: &str) -> Result<(), StorageError> {
    validate_persisted_text(
        tenant_id,
        StoreError::InvalidField("tenant_id is empty"),
        "tenant_id contains NUL",
    )?;
    Ok(())
}

fn u64_from_pg_i64(value: i64, field: &'static str) -> Result<u64, StorageError> {
    u64::try_from(value).map_err(|_| {
        StorageError::PersistenceProtocol(format!("negative persisted {field}: {value}"))
    })
}

fn pg_i64_from_u64(value: u64, field: &'static str) -> Result<i64, StorageError> {
    i64::try_from(value).map_err(|_| StoreError::InvalidField(field).into())
}

fn digest_from_pg(bytes: Vec<u8>) -> Result<[u8; PRODUCER_DIGEST_BYTES], StorageError> {
    bytes.try_into().map_err(|_| {
        StorageError::PersistenceProtocol(
            "persisted producer request_digest is not 32 bytes".into(),
        )
    })
}

fn parse_stream_row(row: &tokio_postgres::Row, offset: usize) -> Result<StreamRow, StorageError> {
    let enforcement_raw: String = row.get(offset + 8);
    Ok(StreamRow {
        stream_era: u64_from_pg_i64(row.get(offset), "stream_era")?,
        owner_epoch: u64_from_pg_i64(row.get(offset + 1), "owner_epoch")?,
        active_epoch: u64_from_pg_i64(row.get(offset + 2), "active_epoch")?,
        retired_through: u64_from_pg_i64(row.get(offset + 3), "retired_through")?,
        observed_retired_through: u64_from_pg_i64(row.get(offset + 4), "observed_retired_through")?,
        sealed_max_epoch: u64_from_pg_i64(row.get(offset + 5), "sealed_max_epoch")?,
        sealed_last_seq: u64_from_pg_i64(row.get(offset + 6), "sealed_last_seq")?,
        max_unacked_window: u64_from_pg_i64(row.get(offset + 7), "max_unacked_window")?,
        enforcement_mode: ProducerEnforcementMode::parse_str(&enforcement_raw)?,
    })
}

async fn ensure_and_lock_authority_for_share(
    transaction: &Transaction<'_>,
    tenant_id: &str,
) -> Result<u64, StorageError> {
    if let Some(row) = transaction
        .query_opt(
            "SELECT stream_era FROM dbproxy_producer_authorities WHERE tenant_id = $1 FOR SHARE",
            &[&tenant_id],
        )
        .await?
    {
        return u64_from_pg_i64(row.get(0), "stream_era");
    }
    transaction
        .execute(
            "INSERT INTO dbproxy_producer_authorities (tenant_id) VALUES ($1) ON CONFLICT (tenant_id) DO NOTHING",
            &[&tenant_id],
        )
        .await?;
    let row = transaction
        .query_one(
            "SELECT stream_era FROM dbproxy_producer_authorities WHERE tenant_id = $1 FOR SHARE",
            &[&tenant_id],
        )
        .await?;
    u64_from_pg_i64(row.get(0), "stream_era")
}

async fn lock_existing_authority_for_share(
    transaction: &Transaction<'_>,
    tenant_id: &str,
) -> Result<u64, StorageError> {
    match transaction
        .query_opt(
            "SELECT stream_era FROM dbproxy_producer_authorities WHERE tenant_id = $1 FOR SHARE",
            &[&tenant_id],
        )
        .await?
    {
        Some(row) => u64_from_pg_i64(row.get(0), "stream_era"),
        None => Ok(1),
    }
}

fn verify_writer_stream_era(
    producer_id: &str,
    authority_stream_era: u64,
    stream_era: u64,
    request_stream_era: Option<u64>,
) -> Result<(), StorageError> {
    if stream_era != authority_stream_era {
        return Err(StoreError::ProducerStreamEraStale {
            producer_id: producer_id.to_string(),
            expected: request_stream_era.unwrap_or(stream_era),
            actual: authority_stream_era,
        }
        .into());
    }
    let effective_req_era = request_stream_era.unwrap_or(1);
    if effective_req_era != authority_stream_era {
        return Err(StoreError::ProducerStreamEraStale {
            producer_id: producer_id.to_string(),
            expected: effective_req_era,
            actual: authority_stream_era,
        }
        .into());
    }
    Ok(())
}

async fn lock_stream_for_update(
    transaction: &Transaction<'_>,
    tenant_id: &str,
    producer_id: &str,
) -> Result<StreamRow, StorageError> {
    let row = transaction
        .query_opt(
            r#"
SELECT stream_era, owner_epoch, active_epoch, retired_through, observed_retired_through,
       sealed_max_epoch, sealed_last_seq, max_unacked_window, enforcement_mode
FROM dbproxy_producer_streams
WHERE tenant_id = $1 AND producer_id = $2
FOR UPDATE
"#,
            &[&tenant_id, &producer_id],
        )
        .await?
        .ok_or_else(|| StoreError::ProducerStreamNotFound {
            producer_id: producer_id.to_string(),
        })?;
    parse_stream_row(&row, 0)
}

async fn find_first_missing_terminal_seq(
    transaction: &Transaction<'_>,
    tenant_id: &str,
    producer_id: &str,
    epoch: u64,
    start_exclusive: u64,
    end_inclusive: u64,
) -> Result<Option<u64>, StorageError> {
    if end_inclusive <= start_exclusive {
        return Ok(None);
    }
    let expected_count = end_inclusive - start_exclusive;
    let pg_epoch = pg_i64_from_u64(epoch, "epoch")?;
    let pg_start = pg_i64_from_u64(start_exclusive, "start_exclusive")?;
    let pg_end = pg_i64_from_u64(end_inclusive, "end_inclusive")?;
    let count_row = transaction
        .query_one(
            r#"
SELECT COUNT(*)::BIGINT
FROM dbproxy_producer_results
WHERE tenant_id = $1
  AND producer_id = $2
  AND epoch = $3
  AND seq > $4
  AND seq <= $5
  AND outcome_status IN ('applied', 'skipped')
"#,
            &[&tenant_id, &producer_id, &pg_epoch, &pg_start, &pg_end],
        )
        .await?;
    let count = u64_from_pg_i64(count_row.get(0), "terminal_seq_count")?;
    if count == expected_count {
        return Ok(None);
    }
    if count == 0 {
        return Ok(Some(start_exclusive + 1));
    }
    // 仅扫描窗口内已存在的有序行，避免恶意超大 `end_inclusive` 触发 generate_series 放大。
    // Scan only existing rows in order so an arbitrarily large `end_inclusive` cannot amplify CPU/memory.
    let rows = transaction
        .query(
            r#"
SELECT seq
FROM dbproxy_producer_results
WHERE tenant_id = $1
  AND producer_id = $2
  AND epoch = $3
  AND seq > $4
  AND seq <= $5
  AND outcome_status IN ('applied', 'skipped')
ORDER BY seq ASC
"#,
            &[&tenant_id, &producer_id, &pg_epoch, &pg_start, &pg_end],
        )
        .await?;
    let mut expected = start_exclusive + 1;
    for row in rows {
        let seq = u64_from_pg_i64(row.get(0), "seq")?;
        if seq != expected {
            return Ok(Some(expected));
        }
        expected += 1;
    }
    Ok(Some(expected))
}

/// 校验并限制分批清理回执的批量大小。
/// Validates the batch size for `purge_retired_producer_results`.
pub fn validate_producer_purge_batch_size(limit: u64) -> Result<i64, StorageError> {
    if !(1..=MAX_PRODUCER_RESULT_PURGE_BATCH_SIZE).contains(&limit) {
        return Err(StorageError::InvalidProducerPurgeBatchSize { limit });
    }
    Ok(limit as i64)
}

impl PostgresSnapshotStore {
    /// 打开或接管生产者写入流：校验 `owner_epoch`，若当前代次已封存则持久分配下一代次并重置 `retired_through`。
    /// Opens or takes over a producer stream: checks `owner_epoch` fencing and persistently allocates
    /// the next epoch if the current epoch has already been sealed.
    pub async fn open_producer_stream(
        &self,
        tenant_id: &str,
        request: OpenProducerStreamRequest,
    ) -> Result<ProducerStreamState, StorageError> {
        validate_tenant_id(tenant_id)?;
        request.validate_persisted()?;
        let mut client = self
            .request_client("open_producer_stream", Some(&request.producer_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        let authority_stream_era =
            ensure_and_lock_authority_for_share(&transaction, tenant_id).await?;
        // 省略 stream_era 按 1 判定：未旋转（== 1）保持向后兼容；旋转后（>= 2）在任何 INSERT 或流修改前拒绝省略或过期代次。
        // Treat omitted stream_era as 1: backward-compatible when unrotated (== 1); once rotated (>= 2),
        // reject every omitted or mismatched open before any INSERT or stream mutation.
        let effective_era = request.stream_era.unwrap_or(1);
        if effective_era != authority_stream_era {
            return Err(StoreError::ProducerStreamEraStale {
                producer_id: request.producer_id,
                expected: effective_era,
                actual: authority_stream_era,
            }
            .into());
        }
        let initial_window = validate_max_unacked_window(
            request
                .max_unacked_window
                .unwrap_or(DEFAULT_MAX_UNACKED_WINDOW),
        )?;
        let initial_mode = request
            .enforcement_mode
            .unwrap_or(ProducerEnforcementMode::Enforce);
        transaction
            .execute(
                r#"
INSERT INTO dbproxy_producer_streams (
    tenant_id, producer_id, stream_era, owner_epoch, active_epoch,
    retired_through, observed_retired_through, sealed_max_epoch, sealed_last_seq,
    max_unacked_window, enforcement_mode
)
VALUES ($1, $2, $3, $4, 1, 0, 0, 0, 0, $5, $6)
ON CONFLICT (tenant_id, producer_id) DO NOTHING
"#,
                &[
                    &tenant_id,
                    &request.producer_id,
                    &pg_i64_from_u64(authority_stream_era, "stream_era")?,
                    &pg_i64_from_u64(request.owner_epoch, "owner_epoch")?,
                    &pg_i64_from_u64(initial_window, "max_unacked_window")?,
                    &initial_mode.as_str(),
                ],
            )
            .await?;
        let mut stream =
            lock_stream_for_update(&transaction, tenant_id, &request.producer_id).await?;
        // 前置校验已确认 effective_era == authority_stream_era（旋转后必为显式 Some(authority_stream_era)），
        // 允许在后续校验全部通过后将旧代次流解锁至最新权威代次。
        stream.stream_era = authority_stream_era;
        if request.owner_epoch < stream.owner_epoch {
            return Err(StoreError::ProducerOwnerEpochStale {
                producer_id: request.producer_id,
                expected: request.owner_epoch,
                actual: stream.owner_epoch,
            }
            .into());
        }
        let target_mode = request.enforcement_mode.unwrap_or(stream.enforcement_mode);
        if target_mode == ProducerEnforcementMode::ObserveOnly
            && (stream.retired_through > 0 || stream.sealed_max_epoch > 0)
        {
            return Err(StoreError::ProducerEnforcementDowngrade {
                producer_id: request.producer_id,
                retired_through: stream.retired_through,
                sealed_max_epoch: stream.sealed_max_epoch,
            }
            .into());
        }
        let target_window = request
            .max_unacked_window
            .unwrap_or(stream.max_unacked_window);
        if stream.active_epoch <= stream.sealed_max_epoch {
            let next_epoch = stream
                .sealed_max_epoch
                .checked_add(1)
                .ok_or(StoreError::InvalidField("active_epoch overflow"))?;
            pg_i64_from_u64(next_epoch, "active_epoch")?;
            stream.active_epoch = next_epoch;
            stream.retired_through = 0;
            stream.observed_retired_through = 0;
        } else if stream.enforcement_mode == ProducerEnforcementMode::ObserveOnly
            && target_mode == ProducerEnforcementMode::Enforce
            && stream.observed_retired_through > stream.retired_through
        {
            if let Some(first_missing_seq) = find_first_missing_terminal_seq(
                &transaction,
                tenant_id,
                &request.producer_id,
                stream.active_epoch,
                stream.retired_through,
                stream.observed_retired_through,
            )
            .await?
            {
                return Err(StoreError::ProducerWatermarkGap {
                    producer_id: request.producer_id,
                    epoch: stream.active_epoch,
                    first_missing_seq,
                    requested_w: stream.observed_retired_through,
                }
                .into());
            }
            stream.retired_through = stream.observed_retired_through;
        }
        stream.owner_epoch = request.owner_epoch;
        stream.max_unacked_window = target_window;
        stream.enforcement_mode = target_mode;
        transaction
            .execute(
                r#"
UPDATE dbproxy_producer_streams
SET stream_era = $3,
    owner_epoch = $4,
    active_epoch = $5,
    retired_through = $6,
    observed_retired_through = $7,
    max_unacked_window = $8,
    enforcement_mode = $9,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND producer_id = $2
"#,
                &[
                    &tenant_id,
                    &request.producer_id,
                    &pg_i64_from_u64(stream.stream_era, "stream_era")?,
                    &pg_i64_from_u64(stream.owner_epoch, "owner_epoch")?,
                    &pg_i64_from_u64(stream.active_epoch, "active_epoch")?,
                    &pg_i64_from_u64(stream.retired_through, "retired_through")?,
                    &pg_i64_from_u64(stream.observed_retired_through, "observed_retired_through")?,
                    &pg_i64_from_u64(stream.max_unacked_window, "max_unacked_window")?,
                    &stream.enforcement_mode.as_str(),
                ],
            )
            .await?;
        let highest_row = transaction
            .query_one(
                r#"
SELECT COALESCE(MAX(seq), 0)::BIGINT
FROM dbproxy_producer_results
WHERE tenant_id = $1 AND producer_id = $2 AND epoch = $3
"#,
                &[
                    &tenant_id,
                    &request.producer_id,
                    &pg_i64_from_u64(stream.active_epoch, "active_epoch")?,
                ],
            )
            .await?;
        let max_in_table = u64_from_pg_i64(highest_row.get(0), "highest_recorded_seq")?;
        let highest_recorded_seq = max_in_table.max(stream.retired_through);
        transaction.commit().await?;
        Ok(ProducerStreamState {
            producer_id: request.producer_id,
            owner_epoch: stream.owner_epoch,
            active_epoch: stream.active_epoch,
            retired_through: stream.retired_through,
            observed_retired_through: stream.observed_retired_through,
            sealed_max_epoch: stream.sealed_max_epoch,
            max_unacked_window: stream.max_unacked_window,
            enforcement_mode: stream.enforcement_mode,
            highest_recorded_seq,
            stream_era: stream.stream_era,
        })
    }

    /// 在固定锁序下原子执行水位线多记录事务写入：先锁流元数据行，再判代次/水位线/窗口/重放/冲突，
    /// 首次写入与业务快照、操作号占位及可回放结果同事务提交。
    /// Atomically executes a watermarked multi-record write under fixed lock ordering.
    pub async fn write_producer_multi_transaction(
        &mut self,
        tenant_id: &str,
        request: ProducerMultiTransactionalWrite,
    ) -> Result<(ProducerMultiTransactionOutcome, ProducerStreamObservation), StorageError> {
        self.write_producer_multi_transaction_with_lease_fences(tenant_id, request, &[])
            .await
    }

    /// 携带可选租约凭证在固定全局锁序下原子执行水位线多记录事务写入：
    /// 先验租约凭证（`dbproxy_lease_authorities` -> 排序 `dbproxy_resource_leases`），再锁流元数据行与业务快照。
    /// Atomically executes a lease-fenced watermarked multi-record write under global lock ordering.
    pub async fn write_producer_multi_transaction_with_lease_fences(
        &mut self,
        tenant_id: &str,
        request: ProducerMultiTransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<(ProducerMultiTransactionOutcome, ProducerStreamObservation), StorageError> {
        validate_tenant_id(tenant_id)?;
        let normalized_writes = request.validate_persisted()?;
        let normalized_fences = if lease_fences.is_empty() {
            Vec::new()
        } else {
            normalize_lease_fences(lease_fences)?
        };
        let operation_id = request.operation_id()?;
        let mut client = self
            .request_client(
                "write_producer_multi_transaction",
                Some(&operation_id),
                normalized_writes.len(),
            )
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        if !normalized_fences.is_empty() {
            crate::lease_authority::verify_lease_fences_in_tx(
                &transaction,
                tenant_id,
                &normalized_fences,
                self.is_lease_authority_writable(),
            )
            .await?;
        }
        let authority_stream_era =
            lock_existing_authority_for_share(&transaction, tenant_id).await?;
        let stream = lock_stream_for_update(&transaction, tenant_id, &request.producer_id).await?;
        verify_writer_stream_era(
            &request.producer_id,
            authority_stream_era,
            stream.stream_era,
            request.stream_era,
        )?;
        if request.owner_epoch != stream.owner_epoch {
            return Err(StoreError::ProducerOwnerEpochStale {
                producer_id: request.producer_id,
                expected: request.owner_epoch,
                actual: stream.owner_epoch,
            }
            .into());
        }
        // 硬红线：无论清理是否启用，已封代次或已推进的生效水位线 <= W 永远返回 OPERATION_EXPIRED。
        if request.epoch <= stream.sealed_max_epoch {
            return Err(StoreError::OperationExpired { operation_id }.into());
        }
        if request.epoch > stream.active_epoch {
            return Err(StoreError::ProducerEpochNotAllocated {
                producer_id: request.producer_id,
                epoch: request.epoch,
                active_epoch: stream.active_epoch,
            }
            .into());
        }
        if request.seq <= stream.retired_through {
            return Err(StoreError::OperationExpired { operation_id }.into());
        }
        let observation = ProducerStreamObservation {
            observed_expired_prediction: stream.enforcement_mode
                == ProducerEnforcementMode::ObserveOnly
                && request.seq <= stream.observed_retired_through,
        };
        let pg_epoch = pg_i64_from_u64(request.epoch, "epoch")?;
        let pg_seq = pg_i64_from_u64(request.seq, "seq")?;
        if let Some(existing) = transaction
            .query_opt(
                r#"
SELECT op_kind, request_digest, outcome_status, outcome_payload
FROM dbproxy_producer_results
WHERE tenant_id = $1 AND producer_id = $2 AND epoch = $3 AND seq = $4
"#,
                &[&tenant_id, &request.producer_id, &pg_epoch, &pg_seq],
            )
            .await?
        {
            let op_kind: String = existing.get(0);
            let stored_digest = digest_from_pg(existing.get(1))?;
            let status: String = existing.get(2);
            let payload: Vec<u8> = existing.get(3);
            let decoded = decode_producer_result_outcome(&payload)?;
            match (status.as_str(), decoded) {
                ("skipped", ProducerStreamResultOutcome::Skipped { reason }) => {
                    transaction.commit().await?;
                    return Ok((
                        ProducerMultiTransactionOutcome::Skipped {
                            operation_id,
                            reason,
                        },
                        observation,
                    ));
                }
                ("applied", ProducerStreamResultOutcome::Applied { records, result }) => {
                    if op_kind != PRODUCER_MULTI_TRANSACTION_OP_KIND
                        || stored_digest != request.request_digest
                    {
                        return Err(StoreError::OperationIdConflict { operation_id }.into());
                    }
                    for record in &records {
                        cache_repair::enqueue_in_transaction(
                            &transaction,
                            &record.record,
                            record.new_revision,
                        )
                        .await?;
                    }
                    transaction.commit().await?;
                    return Ok((
                        ProducerMultiTransactionOutcome::Duplicate {
                            operation_id,
                            records,
                            result,
                        },
                        observation,
                    ));
                }
                _ => {
                    return Err(StorageError::PersistenceProtocol(
                        "producer result status does not match outcome_payload".into(),
                    ));
                }
            }
        }
        let window_base = stream.effective_window_watermark();
        let window_limit = window_base.saturating_add(stream.max_unacked_window);
        if request.seq > window_limit {
            return Err(StoreError::ProducerWindowExceeded {
                producer_id: request.producer_id,
                epoch: request.epoch,
                seq: request.seq,
                retired_through: window_base,
                max_unacked_window: stream.max_unacked_window,
            }
            .into());
        }

        claim_operation(&transaction, &operation_id, "multi").await?;
        let mut revisions = Vec::with_capacity(normalized_writes.len());
        for write in &normalized_writes {
            let lock_key = advisory_lock_key(
                "record",
                &[write.record.namespace.as_str(), write.record.key.as_str()],
            );
            transaction
                .query_one(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                    &[&lock_key],
                )
                .await?;
            let current = transaction
                .query_opt(
                    "SELECT revision FROM dbproxy_snapshots WHERE namespace = $1 AND record_key = $2 FOR UPDATE",
                    &[&write.record.namespace, &write.record.key],
                )
                .await?;
            let actual = current
                .map(|row| revision_from_i64(&write.record, row.get(0)))
                .transpose()?
                .unwrap_or(Revision::ZERO);
            if actual != write.expected_revision {
                return Err(StoreError::RevisionConflict {
                    record: write.record.clone(),
                    expected: Some(write.expected_revision),
                    actual,
                }
                .into());
            }
            let next =
                Revision(
                    actual
                        .0
                        .checked_add(1)
                        .ok_or_else(|| StoreError::RevisionExhausted {
                            record: write.record.clone(),
                        })?,
                );
            revisions.push(next);
        }

        for (write, revision) in normalized_writes.iter().zip(revisions.iter()) {
            persist_transactional_snapshot(&transaction, write, *revision).await?;
            cache_repair::enqueue_in_transaction(&transaction, &write.record, *revision).await?;
        }
        let records: Vec<TransactionRecordReceipt> = normalized_writes
            .iter()
            .zip(revisions)
            .map(|(write, new_revision)| TransactionRecordReceipt {
                record: write.record.clone(),
                new_revision,
            })
            .collect();
        let outcome_payload =
            encode_producer_result_outcome(&ProducerStreamResultOutcome::Applied {
                records: records.clone(),
                result: request.result.clone(),
            })?;
        let digest_slice: &[u8] = &request.request_digest;
        transaction
            .execute(
                r#"
INSERT INTO dbproxy_producer_results (
    tenant_id, producer_id, epoch, seq, operation_id,
    op_kind, request_digest, outcome_status, outcome_payload
)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'applied', $8)
"#,
                &[
                    &tenant_id,
                    &request.producer_id,
                    &pg_epoch,
                    &pg_seq,
                    &operation_id,
                    &PRODUCER_MULTI_TRANSACTION_OP_KIND,
                    &digest_slice,
                    &outcome_payload,
                ],
            )
            .await?;
        transaction.commit().await?;
        Ok((
            ProducerMultiTransactionOutcome::Applied {
                operation_id,
                records,
                result: request.result,
            },
            observation,
        ))
    }

    /// 在单一 MVCC 快照语句内查询流元数据与指定序号结果，杜绝推进与清理并发时的撕裂误判。
    /// Reads stream metadata and the target result in one single-statement MVCC snapshot so
    /// concurrent watermark advance + purge can never produce a false absent result.
    pub async fn get_producer_stream_result(
        &self,
        tenant_id: &str,
        request: GetProducerStreamResultRequest,
    ) -> Result<
        (
            Option<ProducerStreamResultRecord>,
            ProducerStreamObservation,
        ),
        StorageError,
    > {
        validate_tenant_id(tenant_id)?;
        request.validate_persisted()?;
        let operation_id =
            format_producer_operation_id(&request.producer_id, request.epoch, request.seq)?;
        let mut client = self
            .read_client("get_producer_stream_result", Some(&operation_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresReadOperation);
        client.ensure_connected().await?;
        let pg_epoch = pg_i64_from_u64(request.epoch, "epoch")?;
        let pg_seq = pg_i64_from_u64(request.seq, "seq")?;
        let row = client
            .query_opt(
                r#"
SELECT ps.stream_era, ps.owner_epoch, ps.active_epoch, ps.retired_through, ps.observed_retired_through,
       ps.sealed_max_epoch, ps.sealed_last_seq, ps.max_unacked_window, ps.enforcement_mode,
       COALESCE(pa.stream_era, 1)::BIGINT AS authority_stream_era,
       pr.operation_id, pr.op_kind, pr.request_digest, pr.outcome_status, pr.outcome_payload
FROM dbproxy_producer_streams AS ps
LEFT JOIN dbproxy_producer_authorities AS pa
  ON pa.tenant_id = ps.tenant_id
LEFT JOIN dbproxy_producer_results AS pr
  ON pr.tenant_id = ps.tenant_id
 AND pr.producer_id = ps.producer_id
 AND pr.epoch = $3
 AND pr.seq = $4
WHERE ps.tenant_id = $1 AND ps.producer_id = $2
"#,
                &[&tenant_id, &request.producer_id, &pg_epoch, &pg_seq],
            )
            .await?
            .ok_or_else(|| StoreError::ProducerStreamNotFound {
                producer_id: request.producer_id.clone(),
            })?;
        let stream = parse_stream_row(&row, 0)?;
        let authority_stream_era = u64_from_pg_i64(row.get(9), "authority_stream_era")?;
        if let Some(expected_era) = request.stream_era
            && (expected_era != authority_stream_era || expected_era != stream.stream_era)
        {
            return Err(StoreError::ProducerStreamEraStale {
                producer_id: request.producer_id,
                expected: expected_era,
                actual: authority_stream_era,
            }
            .into());
        }
        if let Some(expected_owner) = request.owner_epoch
            && expected_owner != stream.owner_epoch
        {
            return Err(StoreError::ProducerOwnerEpochStale {
                producer_id: request.producer_id,
                expected: expected_owner,
                actual: stream.owner_epoch,
            }
            .into());
        }
        if request.epoch <= stream.sealed_max_epoch {
            return Err(StoreError::OperationExpired { operation_id }.into());
        }
        if request.epoch > stream.active_epoch {
            return Err(StoreError::ProducerEpochNotAllocated {
                producer_id: request.producer_id,
                epoch: request.epoch,
                active_epoch: stream.active_epoch,
            }
            .into());
        }
        if request.seq <= stream.retired_through {
            return Err(StoreError::OperationExpired { operation_id }.into());
        }
        let observation = ProducerStreamObservation {
            observed_expired_prediction: stream.enforcement_mode
                == ProducerEnforcementMode::ObserveOnly
                && request.seq <= stream.observed_retired_through,
        };
        let stored_op_id: Option<String> = row.get(10);
        let Some(stored_op_id) = stored_op_id else {
            let window_base = stream.effective_window_watermark();
            let window_limit = window_base.saturating_add(stream.max_unacked_window);
            if request.seq > window_limit {
                return Err(StoreError::ProducerWindowExceeded {
                    producer_id: request.producer_id,
                    epoch: request.epoch,
                    seq: request.seq,
                    retired_through: window_base,
                    max_unacked_window: stream.max_unacked_window,
                }
                .into());
            }
            return Ok((None, observation));
        };
        let op_kind: String = row.get(11);
        let request_digest = digest_from_pg(row.get(12))?;
        let status: String = row.get(13);
        let payload: Vec<u8> = row.get(14);
        let outcome = decode_producer_result_outcome(&payload)?;
        let status_matches = matches!(
            (status.as_str(), &outcome),
            ("applied", ProducerStreamResultOutcome::Applied { .. })
                | ("skipped", ProducerStreamResultOutcome::Skipped { .. })
        );
        if !status_matches {
            return Err(StorageError::PersistenceProtocol(
                "producer result status does not match outcome_payload".into(),
            ));
        }
        Ok((
            Some(ProducerStreamResultRecord {
                operation_id: stored_op_id,
                producer_id: request.producer_id,
                epoch: request.epoch,
                seq: request.seq,
                op_kind,
                request_digest,
                outcome,
            }),
            observation,
        ))
    }

    /// 在流元数据事务锁下对未生效缺号占位撤销；若已执行则返回原结果，幂等重入返回已撤销结果。
    /// Tombstones an unapplied sequence under the stream metadata transaction lock; returns the
    /// original result if already applied.
    pub async fn skip_producer_stream_seq(
        &mut self,
        tenant_id: &str,
        request: SkipProducerStreamSeqRequest,
    ) -> Result<SkipProducerSeqOutcome, StorageError> {
        validate_tenant_id(tenant_id)?;
        request.validate_persisted()?;
        let operation_id =
            format_producer_operation_id(&request.producer_id, request.epoch, request.seq)?;
        let mut client = self
            .request_client("skip_producer_stream_seq", Some(&operation_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        let authority_stream_era =
            lock_existing_authority_for_share(&transaction, tenant_id).await?;
        let stream = lock_stream_for_update(&transaction, tenant_id, &request.producer_id).await?;
        verify_writer_stream_era(
            &request.producer_id,
            authority_stream_era,
            stream.stream_era,
            request.stream_era,
        )?;
        if request.owner_epoch != stream.owner_epoch {
            return Err(StoreError::ProducerOwnerEpochStale {
                producer_id: request.producer_id,
                expected: request.owner_epoch,
                actual: stream.owner_epoch,
            }
            .into());
        }
        if request.epoch <= stream.sealed_max_epoch {
            return Err(StoreError::OperationExpired { operation_id }.into());
        }
        if request.epoch > stream.active_epoch {
            return Err(StoreError::ProducerEpochNotAllocated {
                producer_id: request.producer_id,
                epoch: request.epoch,
                active_epoch: stream.active_epoch,
            }
            .into());
        }
        if request.seq <= stream.retired_through {
            return Err(StoreError::OperationExpired { operation_id }.into());
        }
        let pg_epoch = pg_i64_from_u64(request.epoch, "epoch")?;
        let pg_seq = pg_i64_from_u64(request.seq, "seq")?;
        if let Some(existing) = transaction
            .query_opt(
                r#"
SELECT request_digest, outcome_status, outcome_payload
FROM dbproxy_producer_results
WHERE tenant_id = $1 AND producer_id = $2 AND epoch = $3 AND seq = $4
"#,
                &[&tenant_id, &request.producer_id, &pg_epoch, &pg_seq],
            )
            .await?
        {
            let stored_digest = digest_from_pg(existing.get(0))?;
            let status: String = existing.get(1);
            let payload: Vec<u8> = existing.get(2);
            let decoded = decode_producer_result_outcome(&payload)?;
            transaction.commit().await?;
            return match (status.as_str(), decoded) {
                ("applied", ProducerStreamResultOutcome::Applied { records, result }) => {
                    Ok(SkipProducerSeqOutcome::AlreadyApplied {
                        operation_id,
                        request_digest: stored_digest,
                        records,
                        result,
                    })
                }
                ("skipped", ProducerStreamResultOutcome::Skipped { reason }) => {
                    Ok(SkipProducerSeqOutcome::AlreadySkipped {
                        operation_id,
                        reason,
                    })
                }
                _ => Err(StorageError::PersistenceProtocol(
                    "producer result status does not match outcome_payload".into(),
                )),
            };
        }
        let window_base = stream.effective_window_watermark();
        let window_limit = window_base.saturating_add(stream.max_unacked_window);
        if request.seq > window_limit {
            return Err(StoreError::ProducerWindowExceeded {
                producer_id: request.producer_id,
                epoch: request.epoch,
                seq: request.seq,
                retired_through: window_base,
                max_unacked_window: stream.max_unacked_window,
            }
            .into());
        }

        claim_operation(&transaction, &operation_id, "multi").await?;
        let digest = compute_producer_skip_digest(&request.reason)?;
        let digest_slice: &[u8] = &digest;
        let outcome_payload =
            encode_producer_result_outcome(&ProducerStreamResultOutcome::Skipped {
                reason: request.reason.clone(),
            })?;
        transaction
            .execute(
                r#"
INSERT INTO dbproxy_producer_results (
    tenant_id, producer_id, epoch, seq, operation_id,
    op_kind, request_digest, outcome_status, outcome_payload
)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'skipped', $8)
"#,
                &[
                    &tenant_id,
                    &request.producer_id,
                    &pg_epoch,
                    &pg_seq,
                    &operation_id,
                    &PRODUCER_SKIP_OP_KIND,
                    &digest_slice,
                    &outcome_payload,
                ],
            )
            .await?;
        transaction.commit().await?;
        Ok(SkipProducerSeqOutcome::Skipped {
            operation_id,
            reason: request.reason,
        })
    }

    /// 核对 `[W+1..=new_w]` 连续前缀全部终态后以 CAS 推进水位线；相同参数重试返回当前已达水位。
    /// Verifies the contiguous terminal prefix `[W+1..=new_w]` and CAS-advances the watermark.
    pub async fn advance_producer_watermark(
        &mut self,
        tenant_id: &str,
        request: AdvanceProducerWatermarkRequest,
    ) -> Result<ProducerWatermarkAdvanceOutcome, StorageError> {
        validate_tenant_id(tenant_id)?;
        request.validate_persisted()?;
        let mut client = self
            .request_client("advance_producer_watermark", Some(&request.producer_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        let authority_stream_era =
            lock_existing_authority_for_share(&transaction, tenant_id).await?;
        let stream = lock_stream_for_update(&transaction, tenant_id, &request.producer_id).await?;
        verify_writer_stream_era(
            &request.producer_id,
            authority_stream_era,
            stream.stream_era,
            request.stream_era,
        )?;
        if request.owner_epoch != stream.owner_epoch {
            return Err(StoreError::ProducerOwnerEpochStale {
                producer_id: request.producer_id,
                expected: request.owner_epoch,
                actual: stream.owner_epoch,
            }
            .into());
        }
        if request.epoch <= stream.sealed_max_epoch {
            return Err(StoreError::OperationExpired {
                operation_id: format!(
                    "{}{}:{}:advance",
                    tiangz_dbproxy_core::PRODUCER_OPERATION_ID_PREFIX,
                    request.producer_id,
                    request.epoch
                ),
            }
            .into());
        }
        if request.epoch > stream.active_epoch {
            return Err(StoreError::ProducerEpochNotAllocated {
                producer_id: request.producer_id,
                epoch: request.epoch,
                active_epoch: stream.active_epoch,
            }
            .into());
        }

        let current_w = match stream.enforcement_mode {
            ProducerEnforcementMode::Enforce => stream.retired_through,
            ProducerEnforcementMode::ObserveOnly => stream.observed_retired_through,
        };
        if request.expected_w == current_w && request.new_w == current_w {
            transaction.commit().await?;
            return Ok(ProducerWatermarkAdvanceOutcome {
                retired_through: stream.retired_through,
                observed_retired_through: stream.observed_retired_through,
                advanced: false,
            });
        }
        if request.expected_w < current_w && request.new_w <= current_w {
            transaction.commit().await?;
            return Ok(ProducerWatermarkAdvanceOutcome {
                retired_through: stream.retired_through,
                observed_retired_through: stream.observed_retired_through,
                advanced: false,
            });
        }
        if request.expected_w != current_w {
            return Err(StoreError::ProducerWatermarkConflict {
                producer_id: request.producer_id,
                epoch: request.epoch,
                expected_w: request.expected_w,
                actual_w: current_w,
            }
            .into());
        }

        if let Some(first_missing_seq) = find_first_missing_terminal_seq(
            &transaction,
            tenant_id,
            &request.producer_id,
            request.epoch,
            current_w,
            request.new_w,
        )
        .await?
        {
            return Err(StoreError::ProducerWatermarkGap {
                producer_id: request.producer_id,
                epoch: request.epoch,
                first_missing_seq,
                requested_w: request.new_w,
            }
            .into());
        }

        let (next_retired, next_observed) = match stream.enforcement_mode {
            ProducerEnforcementMode::Enforce => (
                request.new_w,
                stream.observed_retired_through.max(request.new_w),
            ),
            ProducerEnforcementMode::ObserveOnly => (stream.retired_through, request.new_w),
        };
        transaction
            .execute(
                r#"
UPDATE dbproxy_producer_streams
SET retired_through = $3,
    observed_retired_through = $4,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND producer_id = $2
"#,
                &[
                    &tenant_id,
                    &request.producer_id,
                    &pg_i64_from_u64(next_retired, "retired_through")?,
                    &pg_i64_from_u64(next_observed, "observed_retired_through")?,
                ],
            )
            .await?;
        transaction.commit().await?;
        Ok(ProducerWatermarkAdvanceOutcome {
            retired_through: next_retired,
            observed_retired_through: next_observed,
            advanced: true,
        })
    }

    /// 确认 `1..=last_seq` 全部终态且不存在 `> last_seq` 的已落盘序号后持久封存本代并更新 `sealed_max_epoch`。
    /// Seals the active epoch after verifying `1..=last_seq` are terminal and no `seq > last_seq` exists.
    pub async fn seal_producer_epoch(
        &mut self,
        tenant_id: &str,
        request: SealProducerEpochRequest,
    ) -> Result<ProducerEpochSealOutcome, StorageError> {
        validate_tenant_id(tenant_id)?;
        request.validate_persisted()?;
        let mut client = self
            .request_client("seal_producer_epoch", Some(&request.producer_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        let authority_stream_era =
            lock_existing_authority_for_share(&transaction, tenant_id).await?;
        let stream = lock_stream_for_update(&transaction, tenant_id, &request.producer_id).await?;
        verify_writer_stream_era(
            &request.producer_id,
            authority_stream_era,
            stream.stream_era,
            request.stream_era,
        )?;
        if request.owner_epoch != stream.owner_epoch {
            return Err(StoreError::ProducerOwnerEpochStale {
                producer_id: request.producer_id,
                expected: request.owner_epoch,
                actual: stream.owner_epoch,
            }
            .into());
        }
        let pg_epoch = pg_i64_from_u64(request.epoch, "epoch")?;
        if request.epoch <= stream.sealed_max_epoch {
            if let Some(sealed_row) = transaction
                .query_opt(
                    r#"
SELECT last_seq
FROM dbproxy_producer_sealed_epochs
WHERE tenant_id = $1 AND producer_id = $2 AND epoch = $3
"#,
                    &[&tenant_id, &request.producer_id, &pg_epoch],
                )
                .await?
            {
                let recorded_last_seq = u64_from_pg_i64(sealed_row.get(0), "last_seq")?;
                if recorded_last_seq == request.last_seq {
                    transaction.commit().await?;
                    return Ok(ProducerEpochSealOutcome {
                        sealed_max_epoch: stream.sealed_max_epoch,
                        retired_through: recorded_last_seq,
                        already_sealed: true,
                    });
                }
                return Err(StoreError::ProducerSealedEpochConflict {
                    producer_id: request.producer_id,
                    epoch: request.epoch,
                    requested_last_seq: request.last_seq,
                    sealed_last_seq: recorded_last_seq,
                }
                .into());
            }
            if request.epoch == stream.sealed_max_epoch {
                if request.last_seq == stream.sealed_last_seq {
                    transaction.commit().await?;
                    return Ok(ProducerEpochSealOutcome {
                        sealed_max_epoch: stream.sealed_max_epoch,
                        retired_through: stream.sealed_last_seq,
                        already_sealed: true,
                    });
                }
                return Err(StoreError::ProducerSealedEpochConflict {
                    producer_id: request.producer_id,
                    epoch: request.epoch,
                    requested_last_seq: request.last_seq,
                    sealed_last_seq: stream.sealed_last_seq,
                }
                .into());
            }
            return Err(StoreError::OperationExpired {
                operation_id: format!(
                    "{}{}:{}:seal",
                    tiangz_dbproxy_core::PRODUCER_OPERATION_ID_PREFIX,
                    request.producer_id,
                    request.epoch
                ),
            }
            .into());
        }
        if request.epoch > stream.active_epoch {
            return Err(StoreError::ProducerEpochNotAllocated {
                producer_id: request.producer_id,
                epoch: request.epoch,
                active_epoch: stream.active_epoch,
            }
            .into());
        }
        if stream.enforcement_mode == ProducerEnforcementMode::ObserveOnly {
            return Err(StoreError::InvalidField(
                "cannot seal producer epoch while stream is in observe_only mode",
            )
            .into());
        }
        if request.last_seq < stream.retired_through {
            return Err(StoreError::ProducerSealExceedsLastSeq {
                producer_id: request.producer_id,
                epoch: request.epoch,
                last_seq: request.last_seq,
                highest_recorded_seq: stream.retired_through,
            }
            .into());
        }
        let max_row = transaction
            .query_one(
                r#"
SELECT COALESCE(MAX(seq), 0)::BIGINT
FROM dbproxy_producer_results
WHERE tenant_id = $1 AND producer_id = $2 AND epoch = $3
"#,
                &[&tenant_id, &request.producer_id, &pg_epoch],
            )
            .await?;
        let highest_recorded = u64_from_pg_i64(max_row.get(0), "highest_recorded_seq")?;
        if highest_recorded > request.last_seq {
            return Err(StoreError::ProducerSealExceedsLastSeq {
                producer_id: request.producer_id,
                epoch: request.epoch,
                last_seq: request.last_seq,
                highest_recorded_seq: highest_recorded,
            }
            .into());
        }
        if let Some(first_missing_seq) = find_first_missing_terminal_seq(
            &transaction,
            tenant_id,
            &request.producer_id,
            request.epoch,
            stream.retired_through,
            request.last_seq,
        )
        .await?
        {
            return Err(StoreError::ProducerWatermarkGap {
                producer_id: request.producer_id,
                epoch: request.epoch,
                first_missing_seq,
                requested_w: request.last_seq,
            }
            .into());
        }

        let next_observed = stream.observed_retired_through.max(request.last_seq);
        let pg_last_seq = pg_i64_from_u64(request.last_seq, "last_seq")?;
        let pg_owner_epoch = pg_i64_from_u64(request.owner_epoch, "owner_epoch")?;
        transaction
            .execute(
                r#"
INSERT INTO dbproxy_producer_sealed_epochs (
    tenant_id, producer_id, epoch, owner_epoch, last_seq
)
VALUES ($1, $2, $3, $4, $5)
"#,
                &[
                    &tenant_id,
                    &request.producer_id,
                    &pg_epoch,
                    &pg_owner_epoch,
                    &pg_last_seq,
                ],
            )
            .await?;
        transaction
            .execute(
                r#"
UPDATE dbproxy_producer_streams
SET sealed_max_epoch = $3,
    sealed_last_seq = $4,
    retired_through = $4,
    observed_retired_through = $5,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND producer_id = $2
"#,
                &[
                    &tenant_id,
                    &request.producer_id,
                    &pg_epoch,
                    &pg_last_seq,
                    &pg_i64_from_u64(next_observed, "observed_retired_through")?,
                ],
            )
            .await?;
        transaction.commit().await?;
        Ok(ProducerEpochSealOutcome {
            sealed_max_epoch: request.epoch,
            retired_through: request.last_seq,
            already_sealed: false,
        })
    }

    /// 查询某生产者流指定已封代次的持久封口记录（`dbproxy_producer_sealed_epochs`）。
    /// Queries the persisted seal record for a specific sealed epoch of a producer stream.
    pub async fn get_producer_sealed_epoch(
        &self,
        tenant_id: &str,
        producer_id: &str,
        epoch: u64,
    ) -> Result<Option<ProducerSealedEpochRecord>, StorageError> {
        validate_tenant_id(tenant_id)?;
        validate_producer_id(producer_id)?;
        let pg_epoch = validate_positive_persisted_u64(epoch, "epoch must be in 1..=i64::MAX")?;
        let mut client = self
            .read_client("get_producer_sealed_epoch", Some(producer_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresReadOperation);
        client.ensure_connected().await?;
        let row = client
            .query_opt(
                r#"
SELECT epoch, owner_epoch, last_seq,
       GREATEST(FLOOR(EXTRACT(EPOCH FROM sealed_at) * 1000)::BIGINT, 0)
FROM dbproxy_producer_sealed_epochs
WHERE tenant_id = $1 AND producer_id = $2 AND epoch = $3
"#,
                &[&tenant_id, &producer_id, &pg_epoch],
            )
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        Ok(Some(ProducerSealedEpochRecord {
            producer_id: producer_id.to_string(),
            epoch: u64_from_pg_i64(row.get(0), "epoch")?,
            owner_epoch: u64_from_pg_i64(row.get(1), "owner_epoch")?,
            last_seq: u64_from_pg_i64(row.get(2), "last_seq")?,
            sealed_at_unix_ms: u64_from_pg_i64(row.get(3), "sealed_at_unix_ms")?,
        }))
    }

    /// 按代次升序查询某生产者流的全部已封代次记录（`dbproxy_producer_sealed_epochs`）。
    /// Lists all persisted sealed epoch records for a producer stream in ascending epoch order.
    pub async fn list_producer_sealed_epochs(
        &self,
        tenant_id: &str,
        producer_id: &str,
    ) -> Result<Vec<ProducerSealedEpochRecord>, StorageError> {
        validate_tenant_id(tenant_id)?;
        validate_producer_id(producer_id)?;
        let mut client = self
            .read_client("list_producer_sealed_epochs", Some(producer_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresReadOperation);
        client.ensure_connected().await?;
        let rows = client
            .query(
                r#"
SELECT epoch, owner_epoch, last_seq,
       GREATEST(FLOOR(EXTRACT(EPOCH FROM sealed_at) * 1000)::BIGINT, 0)
FROM dbproxy_producer_sealed_epochs
WHERE tenant_id = $1 AND producer_id = $2
ORDER BY epoch ASC
"#,
                &[&tenant_id, &producer_id],
            )
            .await?;
        let mut records = Vec::with_capacity(rows.len());
        for row in rows {
            records.push(ProducerSealedEpochRecord {
                producer_id: producer_id.to_string(),
                epoch: u64_from_pg_i64(row.get(0), "epoch")?,
                owner_epoch: u64_from_pg_i64(row.get(1), "owner_epoch")?,
                last_seq: u64_from_pg_i64(row.get(2), "last_seq")?,
                sealed_at_unix_ms: u64_from_pg_i64(row.get(3), "sealed_at_unix_ms")?,
            });
        }
        Ok(records)
    }

    /// 旋转租户的生产者流权威代次（`stream_era`）：以 `FOR UPDATE` 锁定权威行并单调递增 `stream_era`，
    /// 既有流保持旧 `stream_era` 从而立即隔离旧写入方，直至恢复方重新打开流并核对前缀。
    ///
    /// Monotonically increments the tenant's authoritative `stream_era` under `FOR UPDATE`; existing
    /// streams retain their prior `stream_era`, immediately isolating stale writers until re-opened.
    pub async fn rotate_producer_stream_era(
        &self,
        tenant_id: &str,
        request: RotateProducerStreamEraRequest,
    ) -> Result<RotateProducerStreamEraOutcome, StorageError> {
        validate_tenant_id(tenant_id)?;
        request.validate_persisted()?;
        let mut client = self
            .request_client("rotate_producer_stream_era", Some(tenant_id), 1)
            .await?;
        let _postgres_timer = self.metrics.latency.start(Stage::PostgresOperation);
        let _kind_timer = self.metrics.latency.start(Stage::PostgresWriteOperation);
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        transaction
            .execute(
                "INSERT INTO dbproxy_producer_authorities (tenant_id) VALUES ($1) ON CONFLICT (tenant_id) DO NOTHING",
                &[&tenant_id],
            )
            .await?;
        let row = transaction
            .query_one(
                "SELECT stream_era FROM dbproxy_producer_authorities WHERE tenant_id = $1 FOR UPDATE",
                &[&tenant_id],
            )
            .await?;
        let previous_stream_era = u64_from_pg_i64(row.get(0), "stream_era")?;
        let new_stream_era = previous_stream_era.checked_add(1).ok_or_else(|| {
            StoreError::ProducerStreamEraExhausted {
                tenant_id: tenant_id.to_string(),
            }
        })?;
        let pg_new_era =
            i64::try_from(new_stream_era).map_err(|_| StoreError::ProducerStreamEraExhausted {
                tenant_id: tenant_id.to_string(),
            })?;
        let updated = transaction
            .query_one(
                r#"
UPDATE dbproxy_producer_authorities
SET stream_era = $2,
    last_rotation_reason = $3,
    last_rotated_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE tenant_id = $1
RETURNING GREATEST(FLOOR(EXTRACT(EPOCH FROM last_rotated_at) * 1000)::BIGINT, 0)
"#,
                &[&tenant_id, &pg_new_era, &request.reason],
            )
            .await?;
        let rotated_at_unix_ms = u64_from_pg_i64(updated.get(0), "rotated_at_unix_ms")?;
        let isolated_row = transaction
            .query_one(
                "SELECT COUNT(*)::BIGINT FROM dbproxy_producer_streams WHERE tenant_id = $1 AND stream_era < $2",
                &[&tenant_id, &pg_new_era],
            )
            .await?;
        let isolated_streams = u64_from_pg_i64(isolated_row.get(0), "isolated_streams")?;
        transaction.commit().await?;
        Ok(RotateProducerStreamEraOutcome {
            previous_stream_era,
            new_stream_era,
            isolated_streams,
            rotated_at_unix_ms,
        })
    }

    /// 有界分批清理已持久提交的 `seq <= W` 或 `epoch <= sealed_max_epoch` 合格回执及对应操作号占位。
    /// 崩溃后可安全幂等重入；必须在独立维护连接调用，不得占用请求分片。
    ///
    /// Bounded batch purge of committed producer results with `seq <= retired_through` or
    /// `epoch <= sealed_max_epoch` together with their operation claims. Crash-safe and idempotent.
    pub async fn purge_retired_producer_results(&self, limit: u64) -> Result<u64, StorageError> {
        let limit = validate_producer_purge_batch_size(limit)?;
        let mut client = self
            .client
            .lock_for("purge_retired_producer_results", None, 0, None)
            .await
            .expect("unbounded maintenance lock");
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        transaction
            .batch_execute("SET LOCAL statement_timeout='5s'; SET LOCAL lock_timeout='100ms'")
            .await?;
        let row = transaction
            .query_one(include_str!("producer_result_purge.sql"), &[&limit])
            .await?;
        transaction.commit().await?;
        u64_from_pg_i64(row.get(0), "purged_producer_results")
    }

    /// 有界分批清理严格早于 `cutoff_ms`（`sealed_at < cutoff`）且已无残留 `dbproxy_producer_results`
    /// 行的历史已封代次记录（`dbproxy_producer_sealed_epochs`）。
    /// 与 `purge_retired_producer_results` 共用同一维护连接，`dbproxy_producer_streams.(sealed_max_epoch,
    /// sealed_last_seq)` 快路径不受影响；被清理的更早历史代次再次调用 `seal_producer_epoch` 时返回
    /// `OperationExpired`。
    ///
    /// Bounded batch purge of aged `dbproxy_producer_sealed_epochs` rows strictly older than
    /// `cutoff_ms` (`sealed_at < cutoff`) that have no remaining `dbproxy_producer_results` rows.
    /// Shares the same maintenance connection as `purge_retired_producer_results` and preserves the
    /// `dbproxy_producer_streams.(sealed_max_epoch, sealed_last_seq)` fast path.
    pub async fn purge_expired_producer_sealed_epochs(
        &self,
        cutoff_ms: u64,
        limit: u64,
    ) -> Result<u64, StorageError> {
        let pg_cutoff_ms = pg_i64_from_u64(cutoff_ms, "cutoff_ms")?;
        let pg_limit = validate_producer_purge_batch_size(limit)?;
        let mut client = self
            .client
            .lock_for("purge_expired_producer_sealed_epochs", None, 0, None)
            .await
            .expect("unbounded maintenance lock");
        client.ensure_connected().await?;
        let transaction = client.transaction().await?;
        transaction
            .batch_execute("SET LOCAL statement_timeout='5s'; SET LOCAL lock_timeout='100ms'")
            .await?;
        let row = transaction
            .query_one(
                include_str!("producer_sealed_epoch_purge.sql"),
                &[&pg_cutoff_ms, &pg_limit],
            )
            .await?;
        transaction.commit().await?;
        u64_from_pg_i64(row.get(0), "purged_producer_sealed_epochs")
    }

    /// 采集低基数水位线聚合统计（不含任何 `producer_id` 或 `operation_id` 标签）。
    /// Collects low-cardinality aggregate watermark stats (no `producer_id` or `operation_id` labels).
    pub async fn producer_watermark_stats(&self) -> Result<ProducerWatermarkStats, StorageError> {
        let mut client = self
            .client
            .lock_for("producer_watermark_stats", None, 0, None)
            .await
            .expect("unbounded maintenance lock");
        client.ensure_connected().await?;
        let row = client
            .query_one(
                r#"
WITH stream_bounds AS (
    SELECT
        ps.tenant_id,
        ps.producer_id,
        ps.active_epoch,
        ps.sealed_max_epoch,
        ps.retired_through,
        CASE
            WHEN ps.enforcement_mode = 'observe_only'
                THEN GREATEST(ps.retired_through, ps.observed_retired_through)
            ELSE ps.retired_through
        END AS effective_w
    FROM dbproxy_producer_streams AS ps
), per_stream AS (
    SELECT
        sb.tenant_id,
        sb.producer_id,
        COALESCE(
            COUNT(pr.seq) FILTER (
                WHERE pr.epoch = sb.active_epoch
                  AND pr.epoch > sb.sealed_max_epoch
                  AND pr.seq > sb.effective_w
            ),
            0
        )::BIGINT AS unacked_count,
        COALESCE(
            MAX(pr.seq) FILTER (
                WHERE pr.epoch = sb.active_epoch
                  AND pr.epoch > sb.sealed_max_epoch
                  AND pr.seq > sb.effective_w
            ) - sb.effective_w,
            0
        )::BIGINT AS window_width,
        COALESCE(
            GREATEST(
                FLOOR(
                    EXTRACT(
                        EPOCH FROM (
                            clock_timestamp()
                            - MIN(pr.created_at) FILTER (
                                WHERE pr.epoch = sb.active_epoch
                                  AND pr.epoch > sb.sealed_max_epoch
                                  AND pr.seq > sb.effective_w
                            )
                        )
                    ) * 1000
                ),
                0
            ),
            0
        )::BIGINT AS stall_ms,
        COALESCE(
            COUNT(pr.seq) FILTER (
                WHERE pr.epoch <= sb.sealed_max_epoch
                   OR (pr.epoch = sb.active_epoch AND pr.seq <= sb.retired_through)
            ),
            0
        )::BIGINT AS purgeable_count
    FROM stream_bounds AS sb
    LEFT JOIN dbproxy_producer_results AS pr
      ON pr.tenant_id = sb.tenant_id
     AND pr.producer_id = sb.producer_id
    GROUP BY sb.tenant_id, sb.producer_id, sb.active_epoch, sb.sealed_max_epoch, sb.retired_through, sb.effective_w
)
SELECT
    COUNT(*)::BIGINT AS stream_count,
    COALESCE(MAX(window_width), 0)::BIGINT AS max_window_width,
    COALESCE(SUM(unacked_count), 0)::BIGINT AS total_unacked,
    COALESCE(SUM(purgeable_count), 0)::BIGINT AS purgeable,
    COALESCE(MAX(stall_ms), 0)::BIGINT AS max_stall_ms
FROM per_stream
"#,
                &[],
            )
            .await?;
        Ok(ProducerWatermarkStats {
            stream_count: u64_from_pg_i64(row.get(0), "stream_count")?,
            max_unacked_window_width: u64_from_pg_i64(row.get(1), "max_window_width")?,
            total_unacked_results: u64_from_pg_i64(row.get(2), "total_unacked")?,
            purgeable_results: u64_from_pg_i64(row.get(3), "purgeable")?,
            max_watermark_stall_ms: u64_from_pg_i64(row.get(4), "max_watermark_stall_ms")?,
        })
    }
}

impl TieredSnapshotStore {
    pub async fn open_producer_stream(
        &self,
        tenant_id: &str,
        request: OpenProducerStreamRequest,
    ) -> Result<ProducerStreamState, StorageError> {
        self.postgres.open_producer_stream(tenant_id, request).await
    }

    /// 原子提交水位线多记录事务后同步 Redis 缓存，缓存异常交由持久化修复队列收敛。
    /// Commits a watermarked multi-record write and synchronizes Redis cache post-commit.
    pub async fn write_producer_multi_transaction(
        &mut self,
        tenant_id: &str,
        request: ProducerMultiTransactionalWrite,
    ) -> Result<(ProducerMultiTransactionOutcome, ProducerStreamObservation), StorageError> {
        self.write_producer_multi_transaction_with_lease_fences(tenant_id, request, &[])
            .await
    }

    /// 携带可选租约凭证原子提交水位线多记录事务，并在提交后同步 Redis 缓存。
    /// Commits a lease-fenced watermarked multi-record write and synchronizes Redis cache post-commit.
    pub async fn write_producer_multi_transaction_with_lease_fences(
        &mut self,
        tenant_id: &str,
        request: ProducerMultiTransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<(ProducerMultiTransactionOutcome, ProducerStreamObservation), StorageError> {
        let committed_writes = request.writes.clone();
        let (outcome, observation) = self
            .postgres
            .write_producer_multi_transaction_with_lease_fences(tenant_id, request, lease_fences)
            .await?;
        let snapshots = match &outcome {
            ProducerMultiTransactionOutcome::Applied { records, .. } => {
                let revisions = records
                    .iter()
                    .map(|record| (record.record.clone(), record.new_revision))
                    .collect::<HashMap<_, _>>();
                committed_writes
                    .iter()
                    .map(|write| {
                        let revision = revisions.get(&write.record).copied().ok_or_else(|| {
                            StorageError::PersistenceProtocol(format!(
                                "producer transaction result is missing {:?}",
                                write.record
                            ))
                        })?;
                        Ok(snapshot_from_transactional_write(write, revision))
                    })
                    .collect::<Result<Vec<_>, StorageError>>()?
            }
            ProducerMultiTransactionOutcome::Duplicate { .. } => {
                let keys = committed_writes
                    .iter()
                    .map(|write| write.record.clone())
                    .collect::<Vec<_>>();
                match self.postgres.load_multi(&keys).await {
                    Ok(loaded) => loaded.into_iter().flatten().collect::<Vec<_>>(),
                    Err(error) => {
                        tracing::warn!(
                            %error,
                            record_count = keys.len(),
                            "post-commit duplicate producer transaction readback failed; deferring to cache repair"
                        );
                        Vec::new()
                    }
                }
            }
            ProducerMultiTransactionOutcome::Skipped { .. } => Vec::new(),
        };
        if !snapshots.is_empty() {
            self.synchronize_committed_cache_multi(&snapshots).await;
        }
        Ok((outcome, observation))
    }

    pub async fn get_producer_stream_result(
        &self,
        tenant_id: &str,
        request: GetProducerStreamResultRequest,
    ) -> Result<
        (
            Option<ProducerStreamResultRecord>,
            ProducerStreamObservation,
        ),
        StorageError,
    > {
        self.postgres
            .get_producer_stream_result(tenant_id, request)
            .await
    }

    pub async fn skip_producer_stream_seq(
        &mut self,
        tenant_id: &str,
        request: SkipProducerStreamSeqRequest,
    ) -> Result<SkipProducerSeqOutcome, StorageError> {
        self.postgres
            .skip_producer_stream_seq(tenant_id, request)
            .await
    }

    pub async fn advance_producer_watermark(
        &mut self,
        tenant_id: &str,
        request: AdvanceProducerWatermarkRequest,
    ) -> Result<ProducerWatermarkAdvanceOutcome, StorageError> {
        self.postgres
            .advance_producer_watermark(tenant_id, request)
            .await
    }

    pub async fn seal_producer_epoch(
        &mut self,
        tenant_id: &str,
        request: SealProducerEpochRequest,
    ) -> Result<ProducerEpochSealOutcome, StorageError> {
        self.postgres.seal_producer_epoch(tenant_id, request).await
    }

    pub async fn get_producer_sealed_epoch(
        &self,
        tenant_id: &str,
        producer_id: &str,
        epoch: u64,
    ) -> Result<Option<ProducerSealedEpochRecord>, StorageError> {
        self.postgres
            .get_producer_sealed_epoch(tenant_id, producer_id, epoch)
            .await
    }

    pub async fn list_producer_sealed_epochs(
        &self,
        tenant_id: &str,
        producer_id: &str,
    ) -> Result<Vec<ProducerSealedEpochRecord>, StorageError> {
        self.postgres
            .list_producer_sealed_epochs(tenant_id, producer_id)
            .await
    }

    pub async fn rotate_producer_stream_era(
        &self,
        tenant_id: &str,
        request: RotateProducerStreamEraRequest,
    ) -> Result<RotateProducerStreamEraOutcome, StorageError> {
        self.postgres
            .rotate_producer_stream_era(tenant_id, request)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migration_018_enforces_schema_and_observe_only_red_line() {
        let sql = include_str!("../migrations/018_producer_watermarks.sql");
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS dbproxy_producer_authorities"));
        assert!(sql.contains("stream_era BIGINT NOT NULL DEFAULT 1 CHECK (stream_era >= 1)"));
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS dbproxy_producer_streams"));
        assert!(sql.contains("PRIMARY KEY (tenant_id, producer_id)"));
        assert!(sql.contains("enforcement_mode = 'enforce'"));
        assert!(sql.contains("retired_through = 0 AND sealed_max_epoch = 0"));
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS dbproxy_producer_sealed_epochs"));
        assert!(sql.contains("PRIMARY KEY (tenant_id, producer_id, epoch)"));
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS dbproxy_producer_results"));
        assert!(sql.contains("PRIMARY KEY (tenant_id, producer_id, epoch, seq)"));
        assert!(
            sql.contains(
                "CONSTRAINT dbproxy_producer_results_tenant_operation_id_key UNIQUE (tenant_id, operation_id)"
            )
        );
        assert!(sql.contains("octet_length(request_digest) = 32"));
        assert!(sql.contains("dbproxy_producer_sealed_epochs_purge_scan"));
        assert!(sql.contains("(sealed_at, tenant_id, producer_id, epoch)"));
        assert!(sql.contains("dbproxy_producer_results_operation_id"));
        assert!(sql.contains("dbproxy_producer_results_purge_scan"));
    }

    #[test]
    fn sealed_epoch_purge_sql_enforces_cutoff_no_results_skip_locked_and_limit() {
        let sql = include_str!("producer_sealed_epoch_purge.sql");
        assert!(sql.contains("WITH due AS MATERIALIZED"));
        assert!(sql.contains("FROM dbproxy_producer_sealed_epochs AS e"));
        assert!(sql.contains("WHERE e.sealed_at <"));
        assert!(sql.contains("AND NOT EXISTS ("));
        assert!(sql.contains("FROM dbproxy_producer_results AS r"));
        assert!(sql.contains("r.tenant_id = e.tenant_id"));
        assert!(sql.contains("r.producer_id = e.producer_id"));
        assert!(sql.contains("r.epoch = e.epoch"));
        assert!(sql.contains("ORDER BY e.sealed_at, e.tenant_id, e.producer_id, e.epoch"));
        assert!(sql.contains("FOR UPDATE SKIP LOCKED"));
        assert!(sql.contains("LIMIT $2"));
        assert!(sql.contains("DELETE FROM dbproxy_producer_sealed_epochs AS e"));
        assert!(sql.contains("USING due"));
        assert!(sql.contains("SELECT COUNT(*)::BIGINT FROM deleted"));
        let sql_body: String = sql
            .lines()
            .filter(|line| !line.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !sql_body.contains("dbproxy_producer_streams"),
            "sealed epoch purge SQL body must leave dbproxy_producer_streams fast path untouched"
        );
        assert!(
            !sql_body.contains("updated_at_unix_ms"),
            "sealed epoch purge SQL body must never use client timestamps"
        );
    }

    #[test]
    fn purge_sql_enforces_watermark_predicate_skip_locked_and_claim_cleanup() {
        let sql = include_str!("producer_result_purge.sql");
        assert!(sql.contains("pr.epoch <= ps.sealed_max_epoch"));
        assert!(sql.contains("pr.epoch = ps.active_epoch AND pr.seq <= ps.retired_through"));
        assert!(sql.contains("FOR UPDATE OF pr SKIP LOCKED"));
        assert!(sql.contains("LIMIT $1"));
        assert!(sql.contains("DELETE FROM dbproxy_producer_results"));
        assert!(sql.contains("DELETE FROM dbproxy_operation_claims"));
        assert!(sql.contains("AND NOT EXISTS ("));
        assert!(sql.contains("FROM dbproxy_producer_results AS rem"));
        assert!(sql.contains("FROM dbproxy_fact_archive_index AS fact_index"));
        assert!(!sql.contains("observed_retired_through"));
        assert!(!sql.contains("updated_at_unix_ms"));
    }

    #[test]
    fn purge_batch_size_bounds_are_enforced() {
        assert_eq!(
            validate_producer_purge_batch_size(DEFAULT_PRODUCER_RESULT_PURGE_BATCH_SIZE).unwrap(),
            DEFAULT_PRODUCER_RESULT_PURGE_BATCH_SIZE as i64
        );
        assert_eq!(
            validate_producer_purge_batch_size(MAX_PRODUCER_RESULT_PURGE_BATCH_SIZE).unwrap(),
            MAX_PRODUCER_RESULT_PURGE_BATCH_SIZE as i64
        );
        assert!(matches!(
            validate_producer_purge_batch_size(0),
            Err(StorageError::InvalidProducerPurgeBatchSize { limit: 0 })
        ));
        assert!(matches!(
            validate_producer_purge_batch_size(MAX_PRODUCER_RESULT_PURGE_BATCH_SIZE + 1),
            Err(StorageError::InvalidProducerPurgeBatchSize { .. })
        ));
    }
}
