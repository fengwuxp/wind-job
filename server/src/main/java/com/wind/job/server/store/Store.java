package com.wind.job.server.store;

import org.jspecify.annotations.NullMarked;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionOperations;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

import javax.sql.DataSource;

/**
 * 同一调度库的仓储与事务入口。各用例自行划定事务，读已提交以便等待行锁后读取最新分片。
 *
 * @param tx       数据库事务模板
 * @param apps     应用治理元数据仓储
 * @param jobs     任务定义与计划游标仓储
 * @param runs     运行批次快照仓储
 * @param shards   分片任务与租约仓储
 * @param attempts 分片执行尝试与日志仓储
 * @param workers  在线节点与心跳仓储
 * @param audits   人工操作审计仓储
 */
@NullMarked
public record Store(TransactionOperations tx, AppRepository apps, JobRepository jobs, RunRepository runs,
                    ShardRepository shards, AttemptRepository attempts, WorkerRepository workers,
                    AuditRepository audits) {

    /**
     * 在已建表的数据源上装配仓储。
     *
     * @param dataSource 同一集群的唯一调度库
     * @param mapper 运行快照与 HTTP 共用的 JSON 编解码器
     * @return 可由并发调度循环共享的访问入口
     */
    public static Store create(DataSource dataSource, JsonMapper mapper) {
        JdbcOperations jdbc = new JdbcTemplate(dataSource);
        TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        return new Store(tx, new AppRepository(jdbc), new JobRepository(jdbc, mapper),
                new RunRepository(jdbc, mapper), new ShardRepository(jdbc, mapper),
                new AttemptRepository(jdbc, mapper), new WorkerRepository(jdbc, mapper),
                new AuditRepository(jdbc));
    }
}
