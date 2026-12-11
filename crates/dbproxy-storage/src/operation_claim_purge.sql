WITH due AS MATERIALIZED (
    SELECT claim.operation_id
    FROM dbproxy_operation_claims AS claim
    WHERE claim.operation_kind = 'multi'
      AND claim.retired_at IS NOT NULL
      -- Watermark-managed producer stream claims are purged only by producer_result_purge.sql.
      AND claim.operation_id NOT LIKE 'tz:ps:v1:%'
      -- Claims referenced by the permanent fact archive index are retained indefinitely.
      AND NOT EXISTS (
          SELECT 1 FROM dbproxy_fact_archive_index AS fact_index
          WHERE fact_index.operation_id = claim.operation_id
      )
      -- $1 is the configured marker retention in seconds, measured from the server-side retirement time.
      AND claim.retired_at < statement_timestamp() - make_interval(secs => $1::double precision)
    ORDER BY claim.retired_at, claim.operation_id
    -- A late replay that already found the marker holds FOR SHARE on it; skip it and delete later.
    FOR UPDATE SKIP LOCKED
    LIMIT 500
)
-- A retired claim has no header, records or effects left, so nothing references it any more.
DELETE FROM dbproxy_operation_claims AS claim
WHERE claim.operation_id = ANY(ARRAY(SELECT operation_id FROM due))
