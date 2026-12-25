-- H2 字符串按 UTF-16 长度存储，标识列为补充字符保留两个代码单元。
CREATE TABLE IF NOT EXISTS wind_job_app (
    namespace VARCHAR(64) NOT NULL,
    app_code VARCHAR(512) NOT NULL,
    app_name VARCHAR(512) NOT NULL,
    owner_name VARCHAR(512),
    description CLOB,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (namespace, app_code)
);

CREATE TABLE IF NOT EXISTS wind_job (
    namespace VARCHAR(64) NOT NULL,
    app_code VARCHAR(512) NOT NULL,
    job_code VARCHAR(512) NOT NULL,
    job_name VARCHAR(512) NOT NULL,
    enabled BOOLEAN NOT NULL,
    trigger_type VARCHAR(16) NOT NULL,
    definition CLOB NOT NULL,
    version BIGINT NOT NULL,
    next_trigger_at BIGINT,
    buffered_trigger_at BIGINT,
    PRIMARY KEY (namespace, app_code, job_code)
);
CREATE INDEX IF NOT EXISTS idx_job_due ON wind_job (next_trigger_at);

CREATE TABLE IF NOT EXISTS wind_job_run (
    run_id VARCHAR(36) NOT NULL,
    namespace VARCHAR(64) NOT NULL,
    app_code VARCHAR(512) NOT NULL,
    job_code VARCHAR(512) NOT NULL,
    job_name VARCHAR(512) NOT NULL,
    snapshot_json CLOB NOT NULL,
    trigger_type VARCHAR(16) NOT NULL,
    trigger_key VARCHAR(64) NOT NULL,
    scheduled_at BIGINT NOT NULL,
    created_at BIGINT NOT NULL,
    status VARCHAR(16) NOT NULL,
    cancel_requested_at BIGINT,
    completed_at BIGINT,
    source_run_id VARCHAR(36),
    PRIMARY KEY (run_id),
    CONSTRAINT uk_run_trigger UNIQUE (namespace, app_code, job_code, trigger_key)
);
CREATE INDEX IF NOT EXISTS idx_run_job ON wind_job_run (namespace, app_code, job_code, status, created_at);
CREATE INDEX IF NOT EXISTS idx_run_status ON wind_job_run (namespace, app_code, status, created_at);
CREATE INDEX IF NOT EXISTS idx_run_history ON wind_job_run (namespace, app_code, created_at);
CREATE INDEX IF NOT EXISTS idx_run_completed ON wind_job_run (completed_at);

CREATE TABLE IF NOT EXISTS wind_job_shard (
    run_id VARCHAR(36) NOT NULL,
    shard_index INT NOT NULL,
    shard_total INT NOT NULL,
    shard_parameter CLOB,
    namespace VARCHAR(64) NOT NULL,
    app_code VARCHAR(512) NOT NULL,
    handler_name VARCHAR(512) NOT NULL,
    target_worker_id VARCHAR(896),
    status VARCHAR(16) NOT NULL,
    attempt_epoch BIGINT NOT NULL,
    failure_count INT NOT NULL,
    failover_count INT NOT NULL,
    available_at BIGINT NOT NULL,
    lease_owner VARCHAR(896),
    claimed_at BIGINT,
    lease_expire_at BIGINT,
    deadline_at BIGINT,
    confirmed BOOLEAN NOT NULL,
    PRIMARY KEY (run_id, shard_index)
);
CREATE INDEX IF NOT EXISTS idx_shard_claim ON wind_job_shard (namespace, app_code, status, available_at);
CREATE INDEX IF NOT EXISTS idx_shard_held ON wind_job_shard (lease_owner, status);
CREATE INDEX IF NOT EXISTS idx_shard_expire ON wind_job_shard (status, lease_expire_at);

CREATE TABLE IF NOT EXISTS wind_job_attempt (
    run_id VARCHAR(36) NOT NULL,
    shard_index INT NOT NULL,
    attempt_epoch BIGINT NOT NULL,
    worker_id VARCHAR(896) NOT NULL,
    status VARCHAR(20) NOT NULL,
    started_at BIGINT NOT NULL,
    completed_at BIGINT,
    error_message CLOB,
    trace_id VARCHAR(36) NOT NULL,
    logs_json CLOB,
    PRIMARY KEY (run_id, shard_index, attempt_epoch)
);

CREATE TABLE IF NOT EXISTS wind_job_worker (
    namespace VARCHAR(64) NOT NULL,
    app_code VARCHAR(512) NOT NULL,
    worker_id VARCHAR(896) NOT NULL,
    handlers CLOB NOT NULL,
    capacity INT NOT NULL,
    last_heartbeat_at BIGINT NOT NULL,
    heartbeat_seq BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (namespace, app_code, worker_id)
);
CREATE INDEX IF NOT EXISTS idx_worker_active ON wind_job_worker (last_heartbeat_at);

CREATE TABLE IF NOT EXISTS wind_job_audit (
    audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    namespace VARCHAR(64) NOT NULL,
    app_code VARCHAR(512) NOT NULL,
    job_code VARCHAR(512) NOT NULL,
    run_id VARCHAR(36),
    action_name VARCHAR(32) NOT NULL,
    operator_name VARCHAR(512) NOT NULL,
    reason CLOB,
    created_at BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_app ON wind_job_audit (namespace, app_code, audit_id);
CREATE INDEX IF NOT EXISTS idx_audit_created ON wind_job_audit (created_at);
