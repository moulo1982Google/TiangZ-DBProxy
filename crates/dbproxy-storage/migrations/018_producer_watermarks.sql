-- 生产者幂等回执水位线：租户流权威代次（回退隔离）、常驻流元数据、按代封口记录与活动窗口结果分表存储。
-- Producer idempotency watermark streams: tenant stream authority era (rollback isolation),
-- persistent stream metadata, per-epoch seal records, and bounded active window results.

CREATE TABLE IF NOT EXISTS dbproxy_producer_authorities (
    tenant_id TEXT PRIMARY KEY,
    stream_era BIGINT NOT NULL DEFAULT 1 CHECK (stream_era >= 1),
    last_rotation_reason TEXT NOT NULL DEFAULT 'initial',
    last_rotated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS dbproxy_producer_streams (
    tenant_id TEXT NOT NULL,
    producer_id TEXT NOT NULL,
    stream_era BIGINT NOT NULL DEFAULT 1 CHECK (stream_era >= 1),
    owner_epoch BIGINT NOT NULL CHECK (owner_epoch >= 1),
    active_epoch BIGINT NOT NULL CHECK (active_epoch >= 1),
    retired_through BIGINT NOT NULL DEFAULT 0 CHECK (retired_through >= 0),
    observed_retired_through BIGINT NOT NULL DEFAULT 0 CHECK (observed_retired_through >= 0),
    sealed_max_epoch BIGINT NOT NULL DEFAULT 0 CHECK (sealed_max_epoch >= 0),
    sealed_last_seq BIGINT NOT NULL DEFAULT 0 CHECK (sealed_last_seq >= 0),
    max_unacked_window BIGINT NOT NULL CHECK (max_unacked_window >= 1),
    enforcement_mode TEXT NOT NULL DEFAULT 'enforce' CHECK (enforcement_mode IN ('enforce', 'observe_only')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, producer_id),
    FOREIGN KEY (tenant_id)
        REFERENCES dbproxy_producer_authorities (tenant_id),
    -- 硬红线：一旦推进了生效水位线 W > 0 或封存了代次 sealed_max_epoch > 0，数据库层禁止退回 observe_only。
    CHECK (
        enforcement_mode = 'enforce'
        OR (retired_through = 0 AND sealed_max_epoch = 0)
    )
);

CREATE TABLE IF NOT EXISTS dbproxy_producer_sealed_epochs (
    tenant_id TEXT NOT NULL,
    producer_id TEXT NOT NULL,
    epoch BIGINT NOT NULL CHECK (epoch >= 1),
    owner_epoch BIGINT NOT NULL CHECK (owner_epoch >= 1),
    last_seq BIGINT NOT NULL CHECK (last_seq >= 0),
    sealed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, producer_id, epoch),
    FOREIGN KEY (tenant_id, producer_id)
        REFERENCES dbproxy_producer_streams (tenant_id, producer_id)
);

CREATE TABLE IF NOT EXISTS dbproxy_producer_results (
    tenant_id TEXT NOT NULL,
    producer_id TEXT NOT NULL,
    epoch BIGINT NOT NULL CHECK (epoch >= 1),
    seq BIGINT NOT NULL CHECK (seq >= 1),
    operation_id TEXT NOT NULL,
    op_kind TEXT NOT NULL,
    request_digest BYTEA NOT NULL CHECK (octet_length(request_digest) = 32),
    outcome_status TEXT NOT NULL CHECK (outcome_status IN ('applied', 'skipped')),
    outcome_payload BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, producer_id, epoch, seq),
    CONSTRAINT dbproxy_producer_results_tenant_operation_id_key UNIQUE (tenant_id, operation_id),
    FOREIGN KEY (tenant_id, producer_id)
        REFERENCES dbproxy_producer_streams (tenant_id, producer_id)
);

CREATE INDEX IF NOT EXISTS dbproxy_producer_sealed_epochs_purge_scan
    ON dbproxy_producer_sealed_epochs (sealed_at, tenant_id, producer_id, epoch);

CREATE INDEX IF NOT EXISTS dbproxy_producer_results_operation_id
    ON dbproxy_producer_results (operation_id, tenant_id);

CREATE INDEX IF NOT EXISTS dbproxy_producer_results_purge_scan
    ON dbproxy_producer_results (created_at, tenant_id, producer_id, epoch, seq);
