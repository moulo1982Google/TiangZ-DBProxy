-- 跨机器租约控制面（LeaseAuthority）与同事务写入凭证校验表结构。
-- Cross-machine LeaseAuthority state and same-transaction write-fencing tables.

CREATE TABLE IF NOT EXISTS dbproxy_lease_authorities (
    tenant_id TEXT PRIMARY KEY,
    authority_era BIGINT NOT NULL DEFAULT 1 CHECK (authority_era >= 1),
    writable BOOLEAN NOT NULL DEFAULT TRUE,
    last_rotation_reason TEXT NOT NULL DEFAULT 'initial',
    last_rotated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS dbproxy_resource_leases (
    tenant_id TEXT NOT NULL,
    resource_type TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    authority_era BIGINT NOT NULL CHECK (authority_era >= 1),
    -- 资源内持久单调递增代次：释放与过期严禁删行或归零，始终保留最后代次。
    -- Persist monotonically within the resource; release and expiry must never delete or reset to zero.
    epoch BIGINT NOT NULL CHECK (epoch >= 1),
    owner_instance TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'active', 'released')),
    ttl_ms BIGINT NOT NULL CHECK (ttl_ms >= 1),
    expires_at_unix_ms BIGINT NOT NULL CHECK (expires_at_unix_ms >= 0),
    acquired_at_unix_ms BIGINT NOT NULL CHECK (acquired_at_unix_ms >= 0),
    revision BIGINT NOT NULL CHECK (revision >= 1),
    last_request_id TEXT NOT NULL,
    last_request_digest BYTEA NOT NULL CHECK (octet_length(last_request_digest) = 32),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, resource_type, resource_id),
    FOREIGN KEY (tenant_id) REFERENCES dbproxy_lease_authorities (tenant_id)
);

CREATE INDEX IF NOT EXISTS dbproxy_resource_leases_state_expiry
    ON dbproxy_resource_leases (tenant_id, state, expires_at_unix_ms);

CREATE TABLE IF NOT EXISTS dbproxy_lease_requests (
    tenant_id TEXT NOT NULL,
    resource_type TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    op_kind TEXT NOT NULL CHECK (op_kind IN ('acquire', 'activate', 'renew', 'release')),
    request_digest BYTEA NOT NULL CHECK (octet_length(request_digest) = 32),
    outcome_status TEXT NOT NULL CHECK (outcome_status IN ('granted', 'fenced', 'conflict')),
    result_authority_era BIGINT NOT NULL CHECK (result_authority_era >= 0),
    result_epoch BIGINT NOT NULL CHECK (result_epoch >= 0),
    result_owner_instance TEXT NOT NULL,
    result_state TEXT NOT NULL CHECK (result_state IN ('pending', 'active', 'released')),
    result_expires_at_unix_ms BIGINT NOT NULL CHECK (result_expires_at_unix_ms >= 0),
    result_revision BIGINT NOT NULL CHECK (result_revision >= 0),
    error_detail TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, resource_type, resource_id, request_id),
    FOREIGN KEY (tenant_id) REFERENCES dbproxy_lease_authorities (tenant_id)
);

CREATE INDEX IF NOT EXISTS dbproxy_lease_requests_created_at
    ON dbproxy_lease_requests (created_at, tenant_id, resource_type, resource_id, request_id);
