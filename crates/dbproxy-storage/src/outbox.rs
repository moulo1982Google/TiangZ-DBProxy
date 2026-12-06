//! PostgreSQL outbox leases, fencing and retry state.

use std::collections::HashSet;

use crate::{SharedPostgresClient, StorageError};
use tiangz_dbproxy_core::OutboxEvent;

const MAX_ERROR_CHARS: usize = 1_024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OutboxLease {
    pub event: OutboxEvent,
    pub operation_id: String,
    pub trade_id: String,
    pub attempt_count: u64,
    pub producer: String,
    pub publisher_id: String,
    pub destination: String,
    pub lease_token: i64,
    lease_owner: String,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct OutboxStats {
    pub pending: u64,
    pub processing: u64,
    pub dead_lettered: u64,
    pub oldest_age_ms: Option<u64>,
}

#[derive(Clone)]
pub struct PostgresOutboxQueue {
    pub(crate) client: SharedPostgresClient,
}

impl PostgresOutboxQueue {
    pub(crate) fn new(client: SharedPostgresClient) -> Self {
        Self { client }
    }

    pub async fn claim(
        &self,
        worker_id: &str,
        lease_ms: u64,
    ) -> Result<Option<OutboxLease>, StorageError> {
        self.claim_for_publisher(worker_id, lease_ms, None).await
    }

    /// 可选限制 Publisher，供独立验收或专用 worker 使用，不跨来源修改队列。
    /// Optional publisher scoping for isolated acceptance or dedicated workers.
    pub async fn claim_for_publisher(
        &self,
        worker_id: &str,
        lease_ms: u64,
        publisher: Option<&str>,
    ) -> Result<Option<OutboxLease>, StorageError> {
        Ok(self
            .claim_batch_for_publisher(worker_id, lease_ms, publisher, 1)
            .await?
            .pop())
    }

    /// At most one head per (publisher, destination, partition). Dead letters still block followers.
    /// Only the count is bounded here; callers must also budget payloads and worker concurrency.
    pub async fn claim_batch_for_publisher(
        &self,
        worker_id: &str,
        lease_ms: u64,
        publisher: Option<&str>,
        maximum: usize,
    ) -> Result<Vec<OutboxLease>, StorageError> {
        let single = publisher.map(|id| vec![id.to_string()]);
        self.claim_batch_for_publishers(worker_id, lease_ms, single.as_deref(), maximum)
            .await
    }

    /// 仅从指定已启用 publisher 集合中领取队首事件，避免未配置或已禁用的历史 publisher 饿死健康队列。
    /// Claim heads scoped to a set of enabled publishers so disabled or unconfigured publishers cannot
    /// starve active workers.
    pub async fn claim_batch_for_publishers(
        &self,
        worker_id: &str,
        lease_ms: u64,
        publishers: Option<&[String]>,
        maximum: usize,
    ) -> Result<Vec<OutboxLease>, StorageError> {
        validate_worker(worker_id, lease_ms)?;
        if !(1..=64).contains(&maximum) {
            return Err(StorageError::QueueProtocol(
                "outbox claim batch must contain 1..=64 items".into(),
            ));
        }
        if matches!(publishers, Some([])) {
            return Ok(Vec::new());
        }
        let maximum = maximum as i64;
        let lease_ms = i64::try_from(lease_ms)
            .map_err(|_| StorageError::QueueProtocol("lease duration is too large".to_string()))?;
        let mut client = self
            .client
            .lock_for("outbox_claim_batch_for_publisher", None, 0, None)
            .await
            .expect("unbounded maintenance lock");
        client.ensure_connected().await?;
        let rows = client
            .query(
                include_str!("outbox_claim.sql"),
                &[&worker_id, &lease_ms, &publishers, &maximum],
            )
            .await?;
        rows.into_iter()
            .map(|row| {
                let occurred_at = u64::try_from(row.get::<_, i64>(6)).map_err(|_| {
                    StorageError::QueueProtocol("outbox timestamp is negative".to_string())
                })?;
                let attempt_count = u64::try_from(row.get::<_, i64>(7)).map_err(|_| {
                    StorageError::QueueProtocol("outbox attempt count is negative".to_string())
                })?;
                Ok(OutboxLease {
                    event: OutboxEvent {
                        event_id: row.get(0),
                        topic: row.get(3),
                        partition_key: row.get(4),
                        payload: row.get(5),
                        occurred_at_unix_ms: occurred_at,
                    },
                    operation_id: row.get(1),
                    // Empty for generic commits; legacy trade deliveries retain their original ID.
                    trade_id: row.get::<_, Option<String>>(2).unwrap_or_default(),
                    attempt_count,
                    producer: row.get(8),
                    publisher_id: row.get(9),
                    destination: row.get(10),
                    lease_token: row.get(11),
                    lease_owner: worker_id.to_string(),
                })
            })
            .collect()
    }

    pub async fn acknowledge(&self, lease: &OutboxLease) -> Result<bool, StorageError> {
        let mut client = self
            .client
            .lock_for("outbox_acknowledge", None, 0, None)
            .await
            .expect("unbounded maintenance lock");
        client.ensure_connected().await?;
        let updated = client
            .execute(
                r#"
UPDATE dbproxy_outbox
SET published_at = clock_timestamp(), lease_owner = NULL, lease_until = NULL, last_error = NULL
WHERE event_id = $1 AND lease_owner = $2 AND published_at IS NULL
  AND lease_token = $3 AND lease_until > clock_timestamp()
"#,
                &[
                    &lease.event.event_id,
                    &lease.lease_owner,
                    &lease.lease_token,
                ],
            )
            .await?;
        Ok(updated == 1)
    }

    /// 批量带租约栅栏确认已发布事件：逐条核对 event_id、lease_owner、lease_token、未发布与未过期，返回实际确认的 event_id 集合。
    /// Fenced batch acknowledgement verifying event_id, lease_owner, lease_token, unpublished status,
    /// and unexpired lease per row; returns the exact set of acknowledged event IDs.
    pub async fn acknowledge_batch(
        &self,
        leases: &[&OutboxLease],
    ) -> Result<HashSet<String>, StorageError> {
        if leases.is_empty() {
            return Ok(HashSet::new());
        }
        let event_ids = leases
            .iter()
            .map(|lease| lease.event.event_id.as_str())
            .collect::<Vec<_>>();
        let lease_owners = leases
            .iter()
            .map(|lease| lease.lease_owner.as_str())
            .collect::<Vec<_>>();
        let lease_tokens = leases
            .iter()
            .map(|lease| lease.lease_token)
            .collect::<Vec<_>>();
        let mut client = self
            .client
            .lock_for("outbox_acknowledge_batch", None, leases.len(), None)
            .await
            .expect("unbounded maintenance lock");
        client.ensure_connected().await?;
        let rows = client
            .query(
                r#"
UPDATE dbproxy_outbox AS event
SET published_at = clock_timestamp(),
    lease_owner = NULL,
    lease_until = NULL,
    last_error = NULL
FROM UNNEST($1::TEXT[], $2::TEXT[], $3::BIGINT[]) AS batch(event_id, lease_owner, lease_token)
WHERE event.event_id = batch.event_id
  AND event.lease_owner = batch.lease_owner
  AND event.lease_token = batch.lease_token
  AND event.published_at IS NULL
  AND event.lease_until > clock_timestamp()
RETURNING event.event_id
"#,
                &[&event_ids, &lease_owners, &lease_tokens],
            )
            .await?;
        Ok(rows
            .into_iter()
            .map(|row| row.get::<_, String>(0))
            .collect())
    }

    pub async fn fail(
        &self,
        lease: &OutboxLease,
        error: &str,
        retry_delay_ms: u64,
        max_attempts: u32,
    ) -> Result<bool, StorageError> {
        if max_attempts == 0 {
            return Err(StorageError::QueueProtocol(
                "maximum attempts must be greater than zero".to_string(),
            ));
        }
        let delay = i64::try_from(retry_delay_ms)
            .map_err(|_| StorageError::QueueProtocol("retry delay is too large".to_string()))?;
        let error: String = error.chars().take(MAX_ERROR_CHARS).collect();
        let maximum = i64::from(max_attempts);
        let mut client = self
            .client
            .lock_for("outbox_fail", None, 0, None)
            .await
            .expect("unbounded maintenance lock");
        client.ensure_connected().await?;
        let updated = client
            .execute(
                r#"
UPDATE dbproxy_outbox
SET attempt_count = attempt_count + 1,
    last_error = $3,
    lease_owner = NULL,
    lease_until = NULL,
    available_at = CASE
        WHEN attempt_count + 1 >= $5 THEN available_at
        ELSE clock_timestamp() + ($4::BIGINT * interval '1 millisecond')
    END,
    dead_lettered_at = CASE
        WHEN attempt_count + 1 >= $5 THEN clock_timestamp()
        ELSE NULL
    END
WHERE event_id = $1 AND lease_owner = $2 AND published_at IS NULL
  AND lease_token = $6 AND lease_until > clock_timestamp()
"#,
                &[
                    &lease.event.event_id,
                    &lease.lease_owner,
                    &error,
                    &delay,
                    &maximum,
                    &lease.lease_token,
                ],
            )
            .await?;
        Ok(updated == 1)
    }

    /// Requeue one inspected dead letter after an operator has fixed the root cause.
    pub async fn requeue_dead_letter(&self, event_id: &str) -> Result<bool, StorageError> {
        self.retry_dead_letter(
            event_id,
            "legacy-api",
            "Explicit retry through the compatibility API",
        )
        .await
    }

    pub async fn stats(&self) -> Result<OutboxStats, StorageError> {
        let mut client = self
            .client
            .lock_for("outbox_stats", None, 0, None)
            .await
            .expect("unbounded maintenance lock");
        client.ensure_connected().await?;
        let row = client
            .query_one(include_str!("outbox_stats.sql"), &[])
            .await?;
        Ok(OutboxStats {
            pending: count(row.get(0), "outbox pending count")?,
            processing: count(row.get(1), "outbox processing count")?,
            dead_lettered: count(row.get(2), "outbox dead-letter count")?,
            oldest_age_ms: age(row.get(3)),
        })
    }
}

fn validate_worker(worker_id: &str, lease_ms: u64) -> Result<(), StorageError> {
    if worker_id.trim().is_empty() {
        return Err(StorageError::InvalidQueueWorker);
    }
    if lease_ms == 0 {
        return Err(StorageError::InvalidQueueLease);
    }
    Ok(())
}

fn count(value: i64, field: &str) -> Result<u64, StorageError> {
    u64::try_from(value).map_err(|_| StorageError::QueueProtocol(format!("{field} is negative")))
}

fn age(value: Option<f64>) -> Option<u64> {
    value.map(|milliseconds| milliseconds.max(0.0).min(u64::MAX as f64) as u64)
}
