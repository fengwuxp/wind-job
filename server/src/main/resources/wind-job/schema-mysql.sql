-- 使用 16 KiB 页，节点复合主键最长为 (64 + 256 + 448) × 4 = 3072 字节。
CREATE TABLE IF NOT EXISTS wind_job_app (
    namespace VARCHAR(64) NOT NULL,
    app_code VARCHAR(256) NOT NULL,
    app_name VARCHAR(256) NOT NULL,
    owner_name VARCHAR(256),
    description MEDIUMTEXT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (namespace, app_code)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS wind_job (
    namespace VARCHAR(64) NOT NULL,
    app_code VARCHAR(256) NOT NULL,
    job_code VARCHAR(256) NOT NULL,
    job_name VARCHAR(256) NOT NULL,
    enabled BOOLEAN NOT NULL,
    trigger_type VARCHAR(16) NOT NULL,
    definition MEDIUMTEXT NOT NULL,
    version BIGINT NOT NULL,
    next_trigger_at BIGINT,
    buffered_trigger_at BIGINT,
    PRIMARY KEY (namespace, app_code, job_code),
    INDEX idx_job_due (next_trigger_at)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS wind_job_run (
    run_id VARCHAR(36) NOT NULL,
    namespace VARCHAR(64) NOT NULL,
    app_code VARCHAR(256) NOT NULL,
    job_code VARCHAR(256) NOT NULL,
    job_name VARCHAR(256) NOT NULL,
    snapshot_json MEDIUMTEXT NOT NULL,
    trigger_type VARCHAR(16) NOT NULL,
    trigger_key VARCHAR(64) NOT NULL,
    scheduled_at BIGINT NOT NULL,
    created_at BIGINT NOT NULL,
    status VARCHAR(16) NOT NULL,
    cancel_requested_at BIGINT,
    completed_at BIGINT,
    source_run_id VARCHAR(36),
    PRIMARY KEY (run_id),
    CONSTRAINT uk_run_trigger UNIQUE (namespace, app_code, job_code, trigger_key),
    INDEX idx_run_job (namespace, app_code, job_code, status, created_at),
    INDEX idx_run_status (namespace, app_code, status, created_at),
    INDEX idx_run_history (namespace, app_code, created_at),
    INDEX idx_run_completed (completed_at)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS wind_job_shard (
    run_id VARCHAR(36) NOT NULL,
    shard_index INT NOT NULL,
    shard_total INT NOT NULL,
    shard_parameter MEDIUMTEXT,
    namespace VARCHAR(64) NOT NULL,
    app_code VARCHAR(256) NOT NULL,
    handler_name VARCHAR(256) NOT NULL,
    target_worker_id VARCHAR(448),
    status VARCHAR(16) NOT NULL,
    attempt_epoch BIGINT NOT NULL,
    failure_count INT NOT NULL,
    failover_count INT NOT NULL,
    available_at BIGINT NOT NULL,
    lease_owner VARCHAR(448),
    claimed_at BIGINT,
    lease_expire_at BIGINT,
    deadline_at BIGINT,
    confirmed BOOLEAN NOT NULL,
    PRIMARY KEY (run_id, shard_index),
    INDEX idx_shard_claim (namespace, app_code, status, available_at),
    INDEX idx_shard_held (lease_owner, status),
    INDEX idx_shard_expire (status, lease_expire_at)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS wind_job_attempt (
    run_id VARCHAR(36) NOT NULL,
    shard_index INT NOT NULL,
    attempt_epoch BIGINT NOT NULL,
    worker_id VARCHAR(448) NOT NULL,
    status VARCHAR(20) NOT NULL,
    started_at BIGINT NOT NULL,
    completed_at BIGINT,
    error_message MEDIUMTEXT,
    trace_id VARCHAR(36) NOT NULL,
    logs_json MEDIUMTEXT,
    PRIMARY KEY (run_id, shard_index, attempt_epoch)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS wind_job_worker (
    namespace VARCHAR(64) NOT NULL,
    app_code VARCHAR(256) NOT NULL,
    worker_id VARCHAR(448) NOT NULL,
    handlers MEDIUMTEXT NOT NULL,
    capacity INT NOT NULL,
    last_heartbeat_at BIGINT NOT NULL,
    heartbeat_seq BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (namespace, app_code, worker_id),
    INDEX idx_worker_active (last_heartbeat_at)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS wind_job_audit (
    audit_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    namespace VARCHAR(64) NOT NULL,
    app_code VARCHAR(256) NOT NULL,
    job_code VARCHAR(256) NOT NULL,
    run_id VARCHAR(36),
    action_name VARCHAR(32) NOT NULL,
    operator_name VARCHAR(256) NOT NULL,
    reason MEDIUMTEXT,
    created_at BIGINT NOT NULL,
    INDEX idx_audit_app (namespace, app_code, audit_id),
    INDEX idx_audit_created (created_at)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
