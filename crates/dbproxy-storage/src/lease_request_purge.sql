WITH due AS MATERIALIZED (
    SELECT tenant_id, resource_type, resource_id, request_id
    FROM dbproxy_lease_requests
    -- 仅清理严格早于保留截止点（created_at < cutoff）的租约幂等回执，保留期内回执完整保留。
    -- Purge only lease idempotency receipts strictly older than the retention cutoff (`created_at < cutoff`).
    WHERE created_at < (
        TIMESTAMPTZ 'epoch'
        + (($1::BIGINT / 1000) * INTERVAL '1 second')
        + (($1::BIGINT % 1000) * INTERVAL '1 millisecond')
    )
    ORDER BY created_at, tenant_id, resource_type, resource_id, request_id
    FOR UPDATE SKIP LOCKED
    LIMIT $2
), deleted AS (
    DELETE FROM dbproxy_lease_requests AS lr
    USING due
    WHERE lr.tenant_id = due.tenant_id
      AND lr.resource_type = due.resource_type
      AND lr.resource_id = due.resource_id
      AND lr.request_id = due.request_id
    RETURNING 1
)
SELECT COUNT(*)::BIGINT FROM deleted
