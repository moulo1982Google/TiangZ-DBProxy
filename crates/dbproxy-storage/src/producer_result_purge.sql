WITH due AS MATERIALIZED (
    SELECT pr.tenant_id, pr.producer_id, pr.epoch, pr.seq, pr.operation_id
    FROM dbproxy_producer_results AS pr
    JOIN dbproxy_producer_streams AS ps
      ON ps.tenant_id = pr.tenant_id
     AND ps.producer_id = pr.producer_id
    -- 仅清理已持久提交的已封代次或当前代次 <= retired_through (W) 的合格回执；
    -- observe_only 模式下 retired_through 恒为 0，绝不会误删未确认回执。
    WHERE pr.epoch <= ps.sealed_max_epoch
       OR (pr.epoch = ps.active_epoch AND pr.seq <= ps.retired_through)
    ORDER BY pr.created_at, pr.tenant_id, pr.producer_id, pr.epoch, pr.seq
    FOR UPDATE OF pr SKIP LOCKED
    LIMIT $1
), deleted_results AS (
    DELETE FROM dbproxy_producer_results AS pr
    USING due
    WHERE pr.tenant_id = due.tenant_id
      AND pr.producer_id = due.producer_id
      AND pr.epoch = due.epoch
      AND pr.seq = due.seq
    RETURNING pr.operation_id
), deleted_claims AS (
    -- 仅当本批之外已无任何租户仍持有该 operation_id 时才清理操作号占位；
    -- PG 同一语句内 CTE 共享命令起始快照，须显式排除 due 之外仍存活的同名行。
    -- 流元数据中的 retired_through 与 sealed_max_epoch 永久拒绝迟到重试。
    DELETE FROM dbproxy_operation_claims AS claim
    WHERE claim.operation_id = ANY(ARRAY(SELECT DISTINCT operation_id FROM deleted_results))
      AND NOT EXISTS (
          SELECT 1
          FROM dbproxy_producer_results AS rem
          WHERE rem.operation_id = claim.operation_id
            AND NOT EXISTS (
                SELECT 1
                FROM due
                WHERE due.tenant_id = rem.tenant_id
                  AND due.producer_id = rem.producer_id
                  AND due.epoch = rem.epoch
                  AND due.seq = rem.seq
            )
      )
      -- 永久跨冷热事实索引引用的操作号不得删除，防止破坏外键约束。
      AND NOT EXISTS (
          SELECT 1
          FROM dbproxy_fact_archive_index AS fact_index
          WHERE fact_index.operation_id = claim.operation_id
      )
)
SELECT COUNT(*)::BIGINT FROM deleted_results
