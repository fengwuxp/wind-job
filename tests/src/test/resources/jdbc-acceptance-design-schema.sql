-- 仅供关系型设计实验；256/512 身份边界已确认，完整 DDL 与 H2 行为不构成生产 MySQL 验证。
DROP TABLE IF EXISTS t_tianshu_design_worker_identity;
DROP TABLE IF EXISTS t_tianshu_design_shard;
DROP TABLE IF EXISTS t_tianshu_design_run;
DROP TABLE IF EXISTS t_tianshu_design_job;

CREATE TABLE t_tianshu_design_job (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    application VARBINARY(512) NOT NULL,
    name VARBINARY(512) NOT NULL,
    handler_key VARBINARY(512) NOT NULL,
    gmt_create DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    gmt_modified DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    definition_version BIGINT NOT NULL,
    spec_json TEXT NOT NULL,
    next_fire_second BIGINT,
    next_fire_nano INT,
    pending_scheduled_second BIGINT,
    pending_scheduled_nano INT,
    pending_trigger VARCHAR(32),
    CONSTRAINT uk_design_job_identity UNIQUE (application, name),
    CONSTRAINT ck_design_job_next_time CHECK (
        (next_fire_second IS NULL AND next_fire_nano IS NULL)
        OR (next_fire_second IS NOT NULL AND next_fire_nano IS NOT NULL AND next_fire_nano BETWEEN 0 AND 999999999)
    ),
    CONSTRAINT ck_design_job_pending_time CHECK (
        (pending_scheduled_second IS NULL AND pending_scheduled_nano IS NULL)
        OR (pending_scheduled_second IS NOT NULL AND pending_scheduled_nano IS NOT NULL AND pending_scheduled_nano BETWEEN 0 AND 999999999)
    )
);

CREATE TABLE t_tianshu_design_run (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    gmt_create DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    gmt_modified DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    run_id VARCHAR(36) NOT NULL,
    job_id BIGINT NOT NULL,
    definition_version BIGINT NOT NULL,
    request_namespace VARCHAR(16) NOT NULL,
    request_id VARBINARY(512) NOT NULL,
    -- SQL NULL 表示没有覆盖；非空值保存已转义 JSON 字符串，含空串也不与 NULL 混同。
    requested_parameters TEXT,
    spec_snapshot TEXT NOT NULL,
    state VARCHAR(16) NOT NULL,
    trigger_kind VARCHAR(32) NOT NULL,
    scheduled_second BIGINT NOT NULL,
    scheduled_nano INT NOT NULL,
    accepted_second BIGINT NOT NULL,
    accepted_nano INT NOT NULL,
    CONSTRAINT ck_design_run_scheduled_nano CHECK (scheduled_nano BETWEEN 0 AND 999999999),
    CONSTRAINT ck_design_run_accepted_nano CHECK (accepted_nano BETWEEN 0 AND 999999999),
    CONSTRAINT uk_design_run_identity UNIQUE (run_id),
    CONSTRAINT uk_design_run_request UNIQUE (job_id, request_namespace, request_id),
    CONSTRAINT fk_design_run_job FOREIGN KEY (job_id) REFERENCES t_tianshu_design_job (id)
);
CREATE INDEX idx_design_run_job_state ON t_tianshu_design_run (job_id, state);

CREATE TABLE t_tianshu_design_shard (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    gmt_create DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    gmt_modified DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    run_id VARCHAR(36) NOT NULL,
    shard_index INTEGER NOT NULL,
    shard_count INTEGER NOT NULL,
    -- 使用已转义 JSON 字符串保存原字符；缺省片参数为 SQL NULL。
    shard_parameter TEXT,
    CONSTRAINT uk_design_shard_identity UNIQUE (run_id, shard_index),
    CONSTRAINT ck_design_shard_range CHECK (shard_count > 0 AND shard_index >= 0 AND shard_index < shard_count),
    CONSTRAINT fk_design_shard_run FOREIGN KEY (run_id) REFERENCES t_tianshu_design_run (run_id)
);

-- 只验证 Store 接收到的声明归属编码，不包含存活、阶段或执行授权状态。
CREATE TABLE t_tianshu_design_worker_identity (
    application VARBINARY(512) NOT NULL,
    worker_id VARBINARY(1024) NOT NULL,
    PRIMARY KEY (application, worker_id)
);
