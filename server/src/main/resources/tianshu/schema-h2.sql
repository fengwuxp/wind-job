-- 天枢 H2 表结构。时间统一以毫秒时间戳保存，避免不同数据库与驱动的时区差异。
CREATE TABLE IF NOT EXISTS tianshu_job (
    app          VARCHAR(128) NOT NULL,
    name         VARCHAR(128) NOT NULL,
    config       CLOB         NOT NULL,
    enabled      BOOLEAN      NOT NULL,
    next_fire_at BIGINT,
    version      BIGINT       NOT NULL,
    created_at   BIGINT       NOT NULL,
    updated_at   BIGINT       NOT NULL,
    PRIMARY KEY (app, name)
);
CREATE INDEX IF NOT EXISTS idx_tianshu_job_due ON tianshu_job (next_fire_at);

CREATE TABLE IF NOT EXISTS tianshu_run (
    run_id           VARCHAR(64)  NOT NULL,
    app              VARCHAR(128) NOT NULL,
    job_name         VARCHAR(128) NOT NULL,
    trigger_type     VARCHAR(16)  NOT NULL,
    trigger_key      VARCHAR(80)  NOT NULL,
    scheduled_at     BIGINT       NOT NULL,
    config           CLOB         NOT NULL,
    state            VARCHAR(16)  NOT NULL,
    cancel_requested BOOLEAN      NOT NULL,
    rerun_of         VARCHAR(64),
    created_at       BIGINT       NOT NULL,
    finished_at      BIGINT,
    PRIMARY KEY (run_id),
    CONSTRAINT uk_tianshu_run_trigger UNIQUE (app, job_name, trigger_key)
);
CREATE INDEX IF NOT EXISTS idx_tianshu_run_job ON tianshu_run (app, job_name, created_at);
CREATE INDEX IF NOT EXISTS idx_tianshu_run_state ON tianshu_run (app, job_name, state);

CREATE TABLE IF NOT EXISTS tianshu_shard (
    run_id        VARCHAR(64)   NOT NULL,
    shard_index   INT           NOT NULL,
    app           VARCHAR(128)  NOT NULL,
    job_name      VARCHAR(128)  NOT NULL,
    handler       VARCHAR(128)  NOT NULL,
    parameter     VARCHAR(1024) NOT NULL,
    state         VARCHAR(16)   NOT NULL,
    attempt_no    INT           NOT NULL,
    failure_count INT           NOT NULL,
    worker_id     VARCHAR(160),
    claimed_at    BIGINT,
    lease_until   BIGINT,
    deadline_at   BIGINT,
    available_at  BIGINT        NOT NULL,
    PRIMARY KEY (run_id, shard_index)
);
CREATE INDEX IF NOT EXISTS idx_tianshu_shard_claim ON tianshu_shard (app, state, available_at);
CREATE INDEX IF NOT EXISTS idx_tianshu_shard_worker ON tianshu_shard (worker_id, state);
CREATE INDEX IF NOT EXISTS idx_tianshu_shard_lease ON tianshu_shard (state, lease_until);

CREATE TABLE IF NOT EXISTS tianshu_attempt (
    run_id      VARCHAR(64)   NOT NULL,
    shard_index INT           NOT NULL,
    attempt_no  INT           NOT NULL,
    worker_id   VARCHAR(160)  NOT NULL,
    started_at  BIGINT        NOT NULL,
    ended_at    BIGINT,
    outcome     VARCHAR(16),
    error       VARCHAR(2000),
    PRIMARY KEY (run_id, shard_index, attempt_no)
);

CREATE TABLE IF NOT EXISTS tianshu_worker (
    app            VARCHAR(128)  NOT NULL,
    worker_id      VARCHAR(160)  NOT NULL,
    handlers       VARCHAR(4000) NOT NULL,
    capacity       INT           NOT NULL,
    last_heartbeat BIGINT        NOT NULL,
    PRIMARY KEY (app, worker_id)
);
CREATE INDEX IF NOT EXISTS idx_tianshu_worker_heartbeat ON tianshu_worker (last_heartbeat);
