-- 冻结自 506af72 的 schema 2，用于真实文件副本升级验证。
-- 单活动 Server 的 H2 文件表；仅首次显式初始化使用，不含清库或自动升级。
CREATE TABLE t_tianshu_job (
 application VARBINARY(512) NOT NULL, job_name VARBINARY(512) NOT NULL,
 state VARCHAR(16) NOT NULL, version BIGINT NOT NULL, snapshot CLOB NOT NULL,
 next_second BIGINT, next_nano INT, pending_json CLOB,
 PRIMARY KEY(application, job_name),
 CHECK ((next_second IS NULL AND next_nano IS NULL) OR (next_second IS NOT NULL AND next_nano IS NOT NULL AND next_nano BETWEEN 0 AND 999999999))
);
CREATE INDEX idx_job_due ON t_tianshu_job(state, next_second, next_nano);
CREATE TABLE t_tianshu_run (
 run_id VARBINARY(512) PRIMARY KEY, application VARBINARY(512) NOT NULL, job_name VARBINARY(512) NOT NULL,
 state VARCHAR(16) NOT NULL, version BIGINT NOT NULL, cancel_second BIGINT, cancel_nano INT,
 sharded BOOLEAN NOT NULL, snapshot CLOB NOT NULL,
 accepted_second BIGINT NOT NULL, accepted_nano INT NOT NULL CHECK (accepted_nano BETWEEN 0 AND 999999999),
 CHECK ((cancel_second IS NULL AND cancel_nano IS NULL) OR (cancel_second IS NOT NULL AND cancel_nano IS NOT NULL AND cancel_nano BETWEEN 0 AND 999999999)),
 FOREIGN KEY(application, job_name) REFERENCES t_tianshu_job(application, job_name)
);
CREATE INDEX idx_run_job ON t_tianshu_run(application, job_name, state, run_id);
CREATE INDEX idx_run_open ON t_tianshu_run(state, run_id);
CREATE INDEX idx_run_recent ON t_tianshu_run(application, job_name, accepted_second DESC, accepted_nano DESC, run_id DESC);
CREATE INDEX idx_run_recent_state ON t_tianshu_run(application, job_name, state, accepted_second DESC, accepted_nano DESC, run_id DESC);
CREATE TABLE t_tianshu_work (
 work_id VARBINARY(512) PRIMARY KEY, run_id VARBINARY(512) NOT NULL, work_key VARBINARY(512) NOT NULL,
 shard_index INT, state VARCHAR(16) NOT NULL, version BIGINT NOT NULL,
 current_attempt VARBINARY(512), unresolved BOOLEAN NOT NULL,
 available_second BIGINT NOT NULL, available_nano INT NOT NULL CHECK (available_nano BETWEEN 0 AND 999999999),
 snapshot CLOB NOT NULL, FOREIGN KEY(run_id) REFERENCES t_tianshu_run(run_id),
 UNIQUE(run_id, work_key), UNIQUE(run_id, shard_index)
);
CREATE INDEX idx_work_ready ON t_tianshu_work(state, available_second, available_nano, work_id);
CREATE TABLE t_tianshu_attempt (
 attempt_id VARBINARY(512) PRIMARY KEY, work_id VARBINARY(512) NOT NULL, attempt_number INT NOT NULL,
 worker_id VARBINARY(1024) NOT NULL, state VARCHAR(16) NOT NULL,
 lease_second BIGINT NOT NULL, lease_nano INT NOT NULL CHECK (lease_nano BETWEEN 0 AND 999999999),
 deadline_second BIGINT NOT NULL, deadline_nano INT NOT NULL CHECK (deadline_nano BETWEEN 0 AND 999999999),
 finished_second BIGINT, finished_nano INT, start_request VARBINARY(512), detail CLOB, snapshot CLOB NOT NULL,
 CHECK ((finished_second IS NULL AND finished_nano IS NULL) OR (finished_second IS NOT NULL AND finished_nano IS NOT NULL AND finished_nano BETWEEN 0 AND 999999999)),
 FOREIGN KEY(work_id) REFERENCES t_tianshu_work(work_id), UNIQUE(work_id, attempt_number)
);
CREATE INDEX idx_attempt_work_state ON t_tianshu_attempt(work_id,state);
CREATE TABLE t_tianshu_request (
 operation VARCHAR(32) NOT NULL, request_key VARBINARY(4096) NOT NULL,
 target_key VARBINARY(2048) NOT NULL, result_version BIGINT NOT NULL, receipt CLOB NOT NULL,
 PRIMARY KEY(operation,request_key)
);
CREATE INDEX idx_request_history ON t_tianshu_request(operation,target_key,result_version);
CREATE TABLE t_tianshu_handler (
 application VARBINARY(512) NOT NULL, handler_key VARBINARY(512) NOT NULL, capability CLOB NOT NULL,
 PRIMARY KEY(application,handler_key)
);
CREATE TABLE t_tianshu_worker (
 application VARBINARY(512) NOT NULL, worker_id VARBINARY(1024) NOT NULL,
 status CLOB NOT NULL, observed_second BIGINT NOT NULL,
 observed_nano INT NOT NULL CHECK (observed_nano BETWEEN 0 AND 999999999), PRIMARY KEY(application,worker_id)
);
-- 最后写入完成标记，初始化部分失败不能作为正常数据库打开。
CREATE TABLE t_tianshu_schema (id INT PRIMARY KEY, schema_version INT NOT NULL);
INSERT INTO t_tianshu_schema(id,schema_version) VALUES(1,2);
