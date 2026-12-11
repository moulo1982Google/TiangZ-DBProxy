-- 不可变追加事实的冷热分区目录、跨冷热永久唯一索引与可受控摘除热承载表。
-- 不修改既有 dbproxy_append_records 与 dbproxy_multi_transaction_effects 的不可变触发器。
-- Immutable append-fact hot/cold archive catalog, permanent cross-tier unique index,
-- and controlled-detach hot partition carrier table.

CREATE TABLE IF NOT EXISTS dbproxy_fact_archive_partitions (
    partition_id TEXT NOT NULL,
    partition_generation BIGINT NOT NULL CHECK (partition_generation >= 1),
    state TEXT NOT NULL DEFAULT 'open'
        CHECK (state IN ('open', 'sealed', 'copied', 'verified', 'detached')),
    schema_version INTEGER NOT NULL DEFAULT 1 CHECK (schema_version >= 1),
    min_written_at_unix_ms BIGINT
        CHECK (min_written_at_unix_ms IS NULL OR min_written_at_unix_ms >= 0),
    max_written_at_unix_ms BIGINT
        CHECK (max_written_at_unix_ms IS NULL OR max_written_at_unix_ms >= 0),
    CHECK (
        min_written_at_unix_ms IS NULL
        OR max_written_at_unix_ms IS NULL
        OR min_written_at_unix_ms <= max_written_at_unix_ms
    ),
    row_count BIGINT NOT NULL DEFAULT 0 CHECK (row_count >= 0),
    payload_bytes BIGINT NOT NULL DEFAULT 0 CHECK (payload_bytes >= 0),
    manifest_sha256 BYTEA
        CHECK (manifest_sha256 IS NULL OR octet_length(manifest_sha256) = 32),
    cold_manifest_uri TEXT,
    reattachable_backup_uri TEXT,
    outbox_published_verified BOOLEAN NOT NULL DEFAULT FALSE,
    consumer_ack_verified BOOLEAN NOT NULL DEFAULT FALSE,
    reconciliation_verified BOOLEAN NOT NULL DEFAULT FALSE,
    recovery_drill_verified BOOLEAN NOT NULL DEFAULT FALSE,
    hot_table_bytes BIGINT NOT NULL DEFAULT 0 CHECK (hot_table_bytes >= 0),
    hot_index_bytes BIGINT NOT NULL DEFAULT 0 CHECK (hot_index_bytes >= 0),
    cold_copy_bytes BIGINT NOT NULL DEFAULT 0 CHECK (cold_copy_bytes >= 0),
    sealed_at_unix_ms BIGINT
        CHECK (sealed_at_unix_ms IS NULL OR sealed_at_unix_ms >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (partition_id, partition_generation),
    CHECK (
        state IN ('open', 'sealed')
        OR (
            manifest_sha256 IS NOT NULL
            AND cold_manifest_uri IS NOT NULL
            AND reattachable_backup_uri IS NOT NULL
        )
    ),
    CHECK (
        state <> 'detached'
        OR (
            outbox_published_verified
            AND reconciliation_verified
            AND recovery_drill_verified
        )
    )
);

CREATE INDEX IF NOT EXISTS dbproxy_fact_archive_partitions_state
    ON dbproxy_fact_archive_partitions (state, partition_id, partition_generation);

-- 跨冷热永久唯一索引：热写入同事务占位，即使历史分区已 detached 仍永久保留防复活。
-- 外键 operation_id 仅指向稳定表 dbproxy_operation_claims，不跨易变分区建外键。
CREATE TABLE IF NOT EXISTS dbproxy_fact_archive_index (
    namespace TEXT NOT NULL,
    record_key TEXT NOT NULL,
    operation_id TEXT NOT NULL REFERENCES dbproxy_operation_claims(operation_id),
    fact_digest BYTEA NOT NULL CHECK (octet_length(fact_digest) = 32),
    partition_id TEXT NOT NULL,
    partition_generation BIGINT NOT NULL CHECK (partition_generation >= 1),
    storage_tier TEXT NOT NULL DEFAULT 'hot' CHECK (storage_tier IN ('hot', 'cold')),
    cold_uri TEXT,
    cold_offset BIGINT CHECK (cold_offset IS NULL OR cold_offset >= 0),
    cold_bytes BIGINT CHECK (cold_bytes IS NULL OR cold_bytes >= 0),
    written_at_unix_ms BIGINT NOT NULL CHECK (written_at_unix_ms >= 0),
    occurred_at_unix_ms BIGINT NOT NULL CHECK (occurred_at_unix_ms >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (namespace, record_key),
    FOREIGN KEY (partition_id, partition_generation)
        REFERENCES dbproxy_fact_archive_partitions (partition_id, partition_generation),
    CHECK (
        storage_tier = 'hot'
        OR (cold_uri IS NOT NULL AND cold_offset IS NOT NULL AND cold_bytes IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS dbproxy_fact_archive_index_operation
    ON dbproxy_fact_archive_index (operation_id);

CREATE INDEX IF NOT EXISTS dbproxy_fact_archive_index_partition
    ON dbproxy_fact_archive_index (partition_id, partition_generation, namespace, record_key);

-- 跨冷热永久索引拒绝删除与截断，且更新只允许刷新冷定位与冷热路由层，不得篡改身份与摘要。
CREATE OR REPLACE FUNCTION dbproxy_guard_fact_archive_index_mutation() RETURNS TRIGGER AS $$
BEGIN
    IF TG_OP = 'UPDATE'
       AND NEW.namespace = OLD.namespace
       AND NEW.record_key = OLD.record_key
       AND NEW.operation_id = OLD.operation_id
       AND NEW.fact_digest = OLD.fact_digest
       AND NEW.partition_id = OLD.partition_id
       AND NEW.partition_generation = OLD.partition_generation
       AND NEW.written_at_unix_ms = OLD.written_at_unix_ms
       AND NEW.occurred_at_unix_ms = OLD.occurred_at_unix_ms
       AND NEW.created_at = OLD.created_at
    THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'dbproxy fact archive permanent index identity is immutable and cannot be deleted';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER dbproxy_fact_archive_index_immutable
    BEFORE UPDATE OR DELETE ON dbproxy_fact_archive_index
    FOR EACH ROW EXECUTE FUNCTION dbproxy_guard_fact_archive_index_mutation();

CREATE TRIGGER dbproxy_fact_archive_index_no_truncate
    BEFORE TRUNCATE ON dbproxy_fact_archive_index
    FOR EACH STATEMENT EXECUTE FUNCTION dbproxy_reject_append_mutation();

-- 可封存热分区承载表：拒绝业务更新与任意删除/截断，仅允许受控归档摘除流程按已验证分区摘除热副本。
CREATE TABLE IF NOT EXISTS dbproxy_append_fact_hot_entries (
    partition_id TEXT NOT NULL,
    partition_generation BIGINT NOT NULL CHECK (partition_generation >= 1),
    namespace TEXT NOT NULL,
    record_key TEXT NOT NULL,
    operation_id TEXT NOT NULL REFERENCES dbproxy_operation_claims(operation_id),
    schema_name TEXT NOT NULL,
    schema_version BIGINT NOT NULL CHECK (schema_version >= 0),
    payload BYTEA NOT NULL,
    occurred_at_unix_ms BIGINT NOT NULL CHECK (occurred_at_unix_ms >= 0),
    written_at_unix_ms BIGINT NOT NULL CHECK (written_at_unix_ms >= 0),
    fact_digest BYTEA NOT NULL CHECK (octet_length(fact_digest) = 32),
    PRIMARY KEY (partition_id, partition_generation, namespace, record_key),
    FOREIGN KEY (partition_id, partition_generation)
        REFERENCES dbproxy_fact_archive_partitions (partition_id, partition_generation),
    FOREIGN KEY (namespace, record_key)
        REFERENCES dbproxy_fact_archive_index (namespace, record_key)
);

CREATE INDEX IF NOT EXISTS dbproxy_append_fact_hot_entries_operation
    ON dbproxy_append_fact_hot_entries (operation_id);

CREATE INDEX IF NOT EXISTS dbproxy_append_fact_hot_entries_key
    ON dbproxy_append_fact_hot_entries (namespace, record_key);

CREATE OR REPLACE FUNCTION dbproxy_guard_append_fact_hot_mutation() RETURNS TRIGGER AS $$
DECLARE
    partition_ready BOOLEAN;
BEGIN
    IF TG_OP = 'DELETE'
       AND current_setting('dbproxy.fact_archive_controlled_detach', true) = 'on'
    THEN
        SELECT TRUE
        INTO partition_ready
        FROM dbproxy_fact_archive_partitions AS p
        JOIN dbproxy_fact_archive_index AS idx
          ON idx.namespace = OLD.namespace
         AND idx.record_key = OLD.record_key
         AND idx.partition_id = OLD.partition_id
         AND idx.partition_generation = OLD.partition_generation
         AND idx.fact_digest = OLD.fact_digest
        WHERE p.partition_id = OLD.partition_id
          AND p.partition_generation = OLD.partition_generation
          AND p.state = 'verified'
          AND p.manifest_sha256 IS NOT NULL
          AND p.cold_manifest_uri IS NOT NULL
          AND p.reattachable_backup_uri IS NOT NULL
          AND p.outbox_published_verified
          AND p.reconciliation_verified
          AND p.recovery_drill_verified
          AND idx.cold_uri IS NOT NULL
          AND idx.cold_offset IS NOT NULL
          AND idx.cold_bytes IS NOT NULL;
        IF COALESCE(partition_ready, FALSE) THEN
            RETURN OLD;
        END IF;
    END IF;
    RAISE EXCEPTION 'dbproxy append fact hot entries are immutable except during verified archive detach';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER dbproxy_append_fact_hot_immutable
    BEFORE UPDATE OR DELETE ON dbproxy_append_fact_hot_entries
    FOR EACH ROW EXECUTE FUNCTION dbproxy_guard_append_fact_hot_mutation();

CREATE TRIGGER dbproxy_append_fact_hot_no_truncate
    BEFORE TRUNCATE ON dbproxy_append_fact_hot_entries
    FOR EACH STATEMENT EXECUTE FUNCTION dbproxy_reject_append_mutation();
