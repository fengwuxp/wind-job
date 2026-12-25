-- 使用 16 KiB 页，节点复合主键最长为 (256 + 512) × 4 字节。
CREATE TABLE IF NOT EXISTS wind_job (
    app_code VARCHAR(256) NOT NULL,
    job_code VARCHAR(256) NOT NULL,
    definition MEDIUMTEXT NOT NULL,
    version BIGINT NOT NULL,
    next_trigger_at BIGINT,
    buffered_trigger_at BIGINT,
    PRIMARY KEY (app_code, job_code),
    INDEX idx_job_due (next_trigger_at)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS wind_job_run (
    run_id VARCHAR(36) NOT NULL,
    app_code VARCHAR(256) NOT NULL,
    job_code VARCHAR(256) NOT NULL,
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
    CONSTRAINT uk_run_trigger UNIQUE (app_code, job_code, trigger_key),
    INDEX idx_run_job (app_code, job_code, status, created_at),
    INDEX idx_run_status (app_code, status, created_at),
    INDEX idx_run_history (app_code, created_at),
    INDEX idx_run_completed (completed_at)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS wind_job_shard (
    run_id VARCHAR(36) NOT NULL,
    shard_index INT NOT NULL,
    shard_total INT NOT NULL,
    shard_parameter MEDIUMTEXT,
    app_code VARCHAR(256) NOT NULL,
    handler_name VARCHAR(256) NOT NULL,
    target_worker_id VARCHAR(512),
    status VARCHAR(16) NOT NULL,
    attempt_epoch BIGINT NOT NULL,
    failure_count INT NOT NULL,
    failover_count INT NOT NULL,
    available_at BIGINT NOT NULL,
    lease_owner VARCHAR(512),
    claimed_at BIGINT,
    lease_expire_at BIGINT,
    deadline_at BIGINT,
    confirmed BOOLEAN NOT NULL,
    PRIMARY KEY (run_id, shard_index),
    INDEX idx_shard_claim (app_code, status, available_at),
    INDEX idx_shard_held (lease_owner, status),
    INDEX idx_shard_expire (status, lease_expire_at)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS wind_job_attempt (
    run_id VARCHAR(36) NOT NULL,
    shard_index INT NOT NULL,
    attempt_epoch BIGINT NOT NULL,
    worker_id VARCHAR(512) NOT NULL,
    status VARCHAR(20) NOT NULL,
    started_at BIGINT NOT NULL,
    completed_at BIGINT,
    error_message MEDIUMTEXT,
    trace_id VARCHAR(36) NOT NULL,
    logs_json MEDIUMTEXT,
    PRIMARY KEY (run_id, shard_index, attempt_epoch)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS wind_job_worker (
    app_code VARCHAR(256) NOT NULL,
    worker_id VARCHAR(512) NOT NULL,
    handlers MEDIUMTEXT NOT NULL,
    capacity INT NOT NULL,
    last_heartbeat_at BIGINT NOT NULL,
    heartbeat_seq BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (app_code, worker_id),
    INDEX idx_worker_active (last_heartbeat_at)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS wind_job_audit (
    audit_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    app_code VARCHAR(256) NOT NULL,
    job_code VARCHAR(256) NOT NULL,
    run_id VARCHAR(36),
    action_name VARCHAR(32) NOT NULL,
    operator_name VARCHAR(256) NOT NULL,
    reason MEDIUMTEXT,
    created_at BIGINT NOT NULL,
    INDEX idx_audit_app (app_code, audit_id),
    INDEX idx_audit_created (created_at)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
