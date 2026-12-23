package com.wind.tianshu.server.store;

import org.jspecify.annotations.NullMarked;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

import javax.sql.DataSource;

/**
 * 调度数据库的访问入口：各聚合的 Repository 与事务模板。
 *
 * @param tx       事务模板，用例在其中组合多个 Repository 的操作
 * @param jobs     任务
 * @param runs     运行
 * @param shards   分片
 * @param attempts 执行尝试
 * @param workers  Worker 观察
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record Store(TransactionTemplate tx, JobRepository jobs, RunRepository runs, ShardRepository shards,
                    AttemptRepository attempts, WorkerRepository workers) {

    /**
     * 基于数据源创建，不初始化表结构。
     *
     * @param dataSource 调度数据库
     * @param mapper     用于配置快照序列化的 JSON 映射器
     * @return 存储入口
     */
    public static Store create(DataSource dataSource, JsonMapper mapper) {
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        ConfigCodec codec = new ConfigCodec(mapper);
        TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        return new Store(tx, new JobRepository(jdbc, codec), new RunRepository(jdbc, codec),
                new ShardRepository(jdbc, codec), new AttemptRepository(jdbc), new WorkerRepository(jdbc));
    }
}
