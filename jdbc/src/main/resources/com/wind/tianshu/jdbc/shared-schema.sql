-- 共享 MySQL 表：显式初始化新的专用库，MySQL 使用 InnoDB / DYNAMIC / 16KB 页。
-- H2 MODE=MySQL 可消费相同资源，但不验证 MySQL 物理索引限制或设备持久性。
CREATE TABLE t_tianshu_job (
 application VARBINARY(512) NOT NULL, job_name VARBINARY(512) NOT NULL,
 state VARCHAR(16) NOT NULL, version BIGINT NOT NULL, snapshot LONGTEXT NOT NULL,
 next_second BIGINT, next_nano INT, pending_json LONGTEXT,
 PRIMARY KEY(application, job_name),
 CHECK ((next_second IS NULL AND next_nano IS NULL) OR (next_second IS NOT NULL AND next_nano IS NOT NULL AND next_nano BETWEEN 0 AND 999999999))
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC;
CREATE INDEX idx_job_due ON t_tianshu_job(state, next_second, next_nano);
CREATE TABLE t_tianshu_run (
 run_id VARBINARY(512) PRIMARY KEY, application VARBINARY(512) NOT NULL, job_name VARBINARY(512) NOT NULL,
 state VARCHAR(16) NOT NULL, version BIGINT NOT NULL, cancel_second BIGINT, cancel_nano INT,
 sharded BOOLEAN NOT NULL, snapshot LONGTEXT NOT NULL,
 accepted_second BIGINT NOT NULL, accepted_nano INT NOT NULL CHECK (accepted_nano BETWEEN 0 AND 999999999),
 CHECK ((cancel_second IS NULL AND cancel_nano IS NULL) OR (cancel_second IS NOT NULL AND cancel_nano IS NOT NULL AND cancel_nano BETWEEN 0 AND 999999999)),
 FOREIGN KEY(application, job_name) REFERENCES t_tianshu_job(application, job_name)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC;
CREATE INDEX idx_run_job ON t_tianshu_run(application, job_name, state, run_id);
CREATE INDEX idx_run_open ON t_tianshu_run(state, run_id);
CREATE INDEX idx_run_recent ON t_tianshu_run(application, job_name, accepted_second DESC, accepted_nano DESC, run_id DESC);
CREATE INDEX idx_run_recent_state ON t_tianshu_run(application, job_name, state, accepted_second DESC, accepted_nano DESC, run_id DESC);
CREATE TABLE t_tianshu_work (
 work_id VARBINARY(512) PRIMARY KEY, run_id VARBINARY(512) NOT NULL, work_key VARBINARY(512) NOT NULL,
 shard_index INT, state VARCHAR(16) NOT NULL, version BIGINT NOT NULL,
 current_attempt VARBINARY(512), unresolved BOOLEAN NOT NULL,
 available_second BIGINT NOT NULL, available_nano INT NOT NULL CHECK (available_nano BETWEEN 0 AND 999999999),
 snapshot LONGTEXT NOT NULL, FOREIGN KEY(run_id) REFERENCES t_tianshu_run(run_id),
 UNIQUE(run_id, work_key), UNIQUE(run_id, shard_index)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC;
CREATE INDEX idx_work_ready ON t_tianshu_work(state, available_second, available_nano, work_id);
CREATE TABLE t_tianshu_attempt (
 attempt_id VARBINARY(512) PRIMARY KEY, work_id VARBINARY(512) NOT NULL, attempt_number INT NOT NULL,
 worker_id VARBINARY(1024) NOT NULL, state VARCHAR(16) NOT NULL,
 lease_second BIGINT NOT NULL, lease_nano INT NOT NULL CHECK (lease_nano BETWEEN 0 AND 999999999),
 deadline_second BIGINT NOT NULL, deadline_nano INT NOT NULL CHECK (deadline_nano BETWEEN 0 AND 999999999),
 finished_second BIGINT, finished_nano INT, start_request VARBINARY(512), detail LONGTEXT, snapshot LONGTEXT NOT NULL,
 CHECK ((finished_second IS NULL AND finished_nano IS NULL) OR (finished_second IS NOT NULL AND finished_nano IS NOT NULL AND finished_nano BETWEEN 0 AND 999999999)),
 FOREIGN KEY(work_id) REFERENCES t_tianshu_work(work_id), UNIQUE(work_id, attempt_number)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC;
CREATE INDEX idx_attempt_work_state ON t_tianshu_attempt(work_id,state);
CREATE TABLE t_tianshu_request (
 id BIGINT AUTO_INCREMENT PRIMARY KEY,
 operation VARCHAR(32) NOT NULL, request_key VARBINARY(2072) NOT NULL,
 target_key VARBINARY(2048) NOT NULL, result_version BIGINT NOT NULL, receipt LONGTEXT NOT NULL,
 UNIQUE(operation,request_key)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC;
CREATE INDEX idx_request_history ON t_tianshu_request(operation,target_key,result_version);
CREATE TABLE t_tianshu_handler (
 application VARBINARY(512) NOT NULL, handler_key VARBINARY(512) NOT NULL, capability LONGTEXT NOT NULL,
 PRIMARY KEY(application,handler_key)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC;
CREATE TABLE t_tianshu_worker (
 application VARBINARY(512) NOT NULL, worker_id VARBINARY(1024) NOT NULL,
 status LONGTEXT NOT NULL, observed_second BIGINT NOT NULL,
 observed_nano INT NOT NULL CHECK (observed_nano BETWEEN 0 AND 999999999), PRIMARY KEY(application,worker_id)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC;
-- 独立格式标记最后写入。MySQL DDL 可隐式提交；部分初始化不得作为共享库打开。
CREATE TABLE t_tianshu_shared_schema (id INT PRIMARY KEY, schema_version INT NOT NULL) ENGINE=InnoDB ROW_FORMAT=DYNAMIC;
INSERT INTO t_tianshu_shared_schema(id,schema_version) VALUES(1,1);
