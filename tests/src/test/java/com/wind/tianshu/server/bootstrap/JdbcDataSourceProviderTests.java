package com.wind.tianshu.server.bootstrap;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.JdbcSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import tools.jackson.databind.json.JsonMapper;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 内置数据源与正式共享Store的事务故障验证，使用真实连接池和H2内存库。
 * 仅在JDBC驱动端模拟回滚失败，不能用池内部状态代替调度事实断言。
 *
 * @author wuxp
 * @since 2026-11-12
 */
@Timeout(20)
class JdbcDataSourceProviderTests {

    /** 第二片失败且rollback持续报错、abort无效时，下次借连接不能读取或提交旧半笔受理。 */
    @Test
    void testFailedRollbackConnectionCannotBeReusedToCommitPartialRun() throws Exception {
        String url = "jdbc:h2:mem:pooled_" + UUID.randomUUID() + ";MODE=MySQL;LOCK_TIMEOUT=2000";
        var mapper = JsonMapper.builder().build();
        var calculator = new SpringCronScheduleCalculator();
        JobKey key = new JobKey("billing", "pool-rollback");
        JdbcTemplate observer = new JdbcTemplate(new DriverManagerDataSource(url, "sa", ""));
        try (Connection keeper = DriverManager.getConnection(url, "sa", "")) {
            ScriptUtils.executeSqlScript(keeper, new ClassPathResource("com/wind/tianshu/jdbc/shared-schema.sql"));
            WindJobDataSourceProvider provider = new JdbcDataSourceProvider();
            var dataSource = provider.open(Map.of("TIANSHU_JDBC_URL", url, "TIANSHU_JDBC_USERNAME", "sa",
                    "TIANSHU_JDBC_PASSWORD", "", "TIANSHU_JDBC_DRIVER_CLASS", RollbackFailureDriver.class.getName(),
                    "TIANSHU_JDBC_MAX_POOL_SIZE", "1", "TIANSHU_JDBC_CONNECTION_TIMEOUT_MS", "1000"));
            try (JdbcSchedulerStore store = JdbcSchedulerStore.open(dataSource, mapper, calculator)) {
                store.declareHandler(key.application(), "scan", new HandlerCapability("v1", RecoveryMode.NONE));
                var policy = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null);
                store.createJob(key, "scan", "input", policy, JobDefinitionState.ENABLED, new Sharding(2, Map.of()));
                observer.execute("ALTER TABLE t_tianshu_work ADD CONSTRAINT reject_second CHECK(shard_index <> 1)");
                RollbackFailureDriver.failedRollbackObserved.set(false);
                RollbackFailureDriver.failRollback.set(true);
                assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class,
                        () -> store.acceptShardRun(key, 1, "recover-original", Instant.EPOCH, null)).getError());
                assertTrue(RollbackFailureDriver.failedRollbackObserved.get(), "必须实际进入驱动回滚故障边界");
                assertEquals(List.of(), store.queryRuns(key, null, 10), "下一次池连接不能看到前次未提交的半运行");
                assertEquals(0, observer.queryForObject("SELECT COUNT(*) FROM t_tianshu_run", Integer.class));
                assertEquals(0, observer.queryForObject("SELECT COUNT(*) FROM t_tianshu_work", Integer.class));
                assertEquals(0, observer.queryForObject("SELECT COUNT(*) FROM t_tianshu_request", Integer.class));
                RollbackFailureDriver.failRollback.set(false);
                observer.execute("ALTER TABLE t_tianshu_work DROP CONSTRAINT reject_second");
                var run = store.acceptShardRun(key, 1, "recover-original", Instant.EPOCH, null);
                assertEquals(2, store.queryWorkItems(run.runId(), null, 10).size());
                assertEquals(run, store.acceptShardRun(key, 1, "recover-original", Instant.EPOCH, null));
                assertEquals(1, store.queryRuns(key, null, 10).size());
            } finally {
                RollbackFailureDriver.failRollback.set(false);
                provider.close(dataSource);
            }
        }
    }

    /** 配置单连接上限后第二个借用有界失败，归还后继续可用；关闭提供者释放会话并拒绝再借用。 */
    @Test
    void testPoolCapacityAndCloseHaveObservableResourceBounds() throws Exception {
        String url = "jdbc:h2:mem:pool_limits_" + UUID.randomUUID() + ";MODE=MySQL";
        try (Connection keeper = DriverManager.getConnection(url, "sa", "")) {
            JdbcTemplate observer = new JdbcTemplate(new DriverManagerDataSource(url, "sa", ""));
            int baseline = observer.queryForObject("SELECT COUNT(*) FROM INFORMATION_SCHEMA.SESSIONS", Integer.class);
            WindJobDataSourceProvider provider = new JdbcDataSourceProvider();
            var source = provider.open(Map.of("TIANSHU_JDBC_URL", url, "TIANSHU_JDBC_USERNAME", "sa",
                    "TIANSHU_JDBC_PASSWORD", "", "TIANSHU_JDBC_MAX_POOL_SIZE", "1", "TIANSHU_JDBC_CONNECTION_TIMEOUT_MS", "250"));
            try {
                try (Connection held = source.getConnection()) {
                    assertThrows(SQLException.class, source::getConnection, "达到单连接上限不能继续发放连接");
                    try (var statement = held.createStatement()) {
                        statement.execute("CREATE TABLE pool_business(id INT PRIMARY KEY)");
                        statement.execute("INSERT INTO pool_business VALUES(1)");
                    }
                }
                assertEquals(1, new JdbcTemplate(source).queryForObject("SELECT COUNT(*) FROM pool_business", Integer.class));
            } finally {
                provider.close(source);
            }
            provider.close(source);
            assertThrows(SQLException.class, source::getConnection);
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (observer.queryForObject("SELECT COUNT(*) FROM INFORMATION_SCHEMA.SESSIONS", Integer.class) != baseline) {
                assertTrue(System.nanoTime() < deadline, "数据源关闭后物理会话未释放");
                TimeUnit.MILLISECONDS.sleep(20);
            }
        }
    }

    /** 数据库已提交但驱动丢失提交响应，逐出连接后原请求仍返回同一完整运行，不能丢掉已确认事实。 */
    @Test
    void testLostCommitResponseReplaysOriginalRunAfterConnectionEviction() throws Exception {
        String url = "jdbc:h2:mem:pool_commit_" + UUID.randomUUID() + ";MODE=MySQL";
        try (Connection keeper = DriverManager.getConnection(url, "sa", "")) {
            ScriptUtils.executeSqlScript(keeper, new ClassPathResource("com/wind/tianshu/jdbc/shared-schema.sql"));
            WindJobDataSourceProvider provider = new JdbcDataSourceProvider();
            var source = provider.open(Map.of("TIANSHU_JDBC_URL", url, "TIANSHU_JDBC_USERNAME", "sa",
                    "TIANSHU_JDBC_PASSWORD", "", "TIANSHU_JDBC_DRIVER_CLASS", RollbackFailureDriver.class.getName(),
                    "TIANSHU_JDBC_MAX_POOL_SIZE", "1"));
            try (JdbcSchedulerStore store = JdbcSchedulerStore.open(source, JsonMapper.builder().build(), new SpringCronScheduleCalculator())) {
                JobKey key = new JobKey("billing", "lost-commit");
                store.declareHandler(key.application(), "scan", new HandlerCapability("v1", RecoveryMode.NONE));
                store.createJob(key, "scan", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                        Duration.ofMinutes(1), null), JobDefinitionState.ENABLED, new Sharding(2, Map.of()));
                RollbackFailureDriver.loseCommit.set(true);
                assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class,
                        () -> store.acceptShardRun(key, 1, "original", Instant.EPOCH, null)).getError());
                var persisted = store.queryRuns(key, null, 10);
                assertEquals(1, persisted.size());
                var replay = store.acceptShardRun(key, 1, "original", Instant.EPOCH, null);
                assertEquals(persisted.getFirst(), replay);
                assertEquals(2, store.queryWorkItems(replay.runId(), null, 10).size());
            } finally {
                RollbackFailureDriver.loseCommit.set(false);
                provider.close(source);
            }
        }
    }

    /** 只在公开JDBC驱动边界注入失败，SQL执行、提交、物理关闭继续交给真实H2。 */
    public static final class RollbackFailureDriver implements Driver {
        private static final AtomicBoolean failRollback = new AtomicBoolean();
        private static final AtomicBoolean failedRollbackObserved = new AtomicBoolean();
        private static final AtomicBoolean loseCommit = new AtomicBoolean();
        private final Driver target = new org.h2.Driver();

        @Override
        public Connection connect(String url, Properties info) throws SQLException {
            Connection connection = target.connect(url, info);
            if (connection == null) {
                return null;
            }
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, arguments) -> {
                        if (method.getName().equals("rollback") && failRollback.get()) {
                            failedRollbackObserved.set(true);
                            throw new SQLException("测试驱动回滚未送达，连接仍持有未提交修改");
                        }
                        if (method.getName().equals("abort")) {
                            return null;
                        }
                        try {
                            Object result = method.invoke(connection, arguments);
                            if (method.getName().equals("commit") && loseCommit.compareAndSet(true, false)) {
                                throw new SQLException("测试提交已完成但响应丢失");
                            }
                            return result;
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
        }

        @Override
        public boolean acceptsURL(String url) throws SQLException {
            return target.acceptsURL(url);
        }

        @Override
        public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) throws SQLException {
            return target.getPropertyInfo(url, info);
        }

        @Override
        public int getMajorVersion() {
            return target.getMajorVersion();
        }

        @Override
        public int getMinorVersion() {
            return target.getMinorVersion();
        }

        @Override
        public boolean jdbcCompliant() {
            return target.jdbcCompliant();
        }

        @Override
        public Logger getParentLogger() {
            return Logger.getGlobal();
        }
    }
}
