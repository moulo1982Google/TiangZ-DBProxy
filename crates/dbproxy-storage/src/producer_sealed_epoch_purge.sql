WITH due AS MATERIALIZED (
    SELECT e.tenant_id, e.producer_id, e.epoch
    FROM dbproxy_producer_sealed_epochs AS e
    -- 仅清理严格早于保留截止点（sealed_at < cutoff）且该代次已无残留结果行的已封代次记录；
    -- dbproxy_producer_streams.(sealed_max_epoch, sealed_last_seq) 永久保留最新已封代次快路径。
    -- Purge only sealed epoch rows strictly older than the retention cutoff (`sealed_at < cutoff`)
    -- with no remaining `dbproxy_producer_results` rows for that epoch; the fast path on
    -- `dbproxy_producer_streams.(sealed_max_epoch, sealed_last_seq)` stays intact.
    WHERE e.sealed_at < (
        TIMESTAMPTZ 'epoch'
        + (($1::BIGINT / 1000) * INTERVAL '1 second')
        + (($1::BIGINT % 1000) * INTERVAL '1 millisecond')
    )
      AND NOT EXISTS (
          SELECT 1
          FROM dbproxy_producer_results AS r
          WHERE r.tenant_id = e.tenant_id
            AND r.producer_id = e.producer_id
            AND r.epoch = e.epoch
      )
    ORDER BY e.sealed_at, e.tenant_id, e.producer_id, e.epoch
    FOR UPDATE SKIP LOCKED
    LIMIT $2
), deleted AS (
    DELETE FROM dbproxy_producer_sealed_epochs AS e
    USING due
    WHERE e.tenant_id = due.tenant_id
      AND e.producer_id = due.producer_id
      AND e.epoch = due.epoch
    RETURNING 1
)
SELECT COUNT(*)::BIGINT FROM deleted
