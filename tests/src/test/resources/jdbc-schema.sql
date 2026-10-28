-- 仅用于核心契约模拟，不作为生产表结构或索引方案。
DROP TABLE IF EXISTS simulation_record;
DROP TABLE IF EXISTS simulation_lock;
CREATE TABLE simulation_lock (
    id INTEGER PRIMARY KEY
);
CREATE TABLE simulation_record (
    record_kind VARCHAR(32) NOT NULL,
    record_key VARCHAR(1024) NOT NULL,
    record_value CLOB NOT NULL,
    PRIMARY KEY (record_kind, record_key)
);
