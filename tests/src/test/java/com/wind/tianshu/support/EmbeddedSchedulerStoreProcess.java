package com.wind.tianshu.support;

import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.request.UpdateJobRequest;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

/**
 * 正式内嵌 Store 的子 JVM 消费者；只通过公共 API 获取持久授权，不接触连接或测试 Store。
 * 握手用于在业务响应发送前终止进程，不能据此声称已经验证设备断电。
 *
 * @author wuxp
 * @since 2026-11-02
 */
public final class EmbeddedSchedulerStoreProcess {

    private EmbeddedSchedulerStoreProcess() {
    }

    /**
     * @param args 操作以及测试临时目录中的已有数据库目录
     * @throws Exception 子进程协议或未预期的存储故障
     */
    public static void main(String[] args) throws Exception {
        JsonMapper mapper = JsonMapper.builder().build();
        SyncBoundary boundary = new SyncBoundary();
        if (args[0].startsWith("sync-") || "rollback-fail".equals(args[0])) {
            installDriver(boundary);
        }
        try (EmbeddedSchedulerStore store = EmbeddedSchedulerStore.open(Path.of(args[1]), mapper, new SpringCronScheduleCalculator())) {
            if ("rollback-fail".equals(args[0])) {
                failRollback(store, Path.of(args[1]), mapper, boundary);
                signal("ROLLBACK_RECOVERED");
            } else if ("sync-block".equals(args[0])) {
                signal("REPLY " + mapper.writeValueAsString(blockSynchronization(store, boundary)));
            } else if ("sync-fail".equals(args[0]) || "sync-fail-before".equals(args[0])) {
                SyncMode mode = SyncMode.FAIL_AFTER;
                if ("sync-fail-before".equals(args[0])) {
                    mode = SyncMode.FAIL_BEFORE;
                }
                signal("REPLY " + mapper.writeValueAsString(failSynchronization(store, Path.of(args[1]), mapper, boundary, mode)));
            } else if ("claim".equals(args[0])) {
                JobKey key = new JobKey("billing", "file-scan");
                JobRun run = store.acceptShardRun(key, 1, "process-trigger", Instant.EPOCH, "business");
                HandlerCapability capability = new HandlerCapability("scan-v1", RecoveryMode.INCLUDING_UNCONFIRMED);
                var assignments = store.claimShards(new ClaimWorkRequest(key.application(), "process-worker", "process-claim",
                        Map.of("scan", capability), 2, true), Duration.ofSeconds(30));
                int attempts = 0;
                for (var work : store.queryWorkItems(run.runId(), null, 10)) {
                    attempts += store.queryAttempts(work.workItemId(), 0, 10).size();
                }
                signal("REPLY " + mapper.writeValueAsString(new Reply(run, assignments, attempts)));
            } else if ("hold".equals(args[0])) {
                signal("OPEN");
            } else {
                throw new IllegalArgumentException("未知子进程操作");
            }
            String command = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8)).readLine();
            if (!"STOP".equals(command)) {
                throw new IllegalStateException("子进程未收到正常关闭指令");
            }
        } catch (SchedulerException failure) {
            signal("ERROR " + failure.getError());
        }
    }

    private static final JobKey KEY = new JobKey("billing", "file-scan");

    private static ClaimWorkRequest claim() {
        return new ClaimWorkRequest(KEY.application(), "process-worker", "process-claim",
                Map.of("scan", new HandlerCapability("scan-v1", RecoveryMode.INCLUDING_UNCONFIRMED)), 2, true);
    }

    private static void failRollback(EmbeddedSchedulerStore store, Path directory, JsonMapper mapper, SyncBoundary boundary) {
        var original = store.findJob(KEY);
        var run = store.acceptShardRun(KEY, original.version(), "rollback-trigger", Instant.EPOCH, null);
        JobSpec spec = new JobSpec(original.handlerKey(), "changed", original.executionPolicy(), original.sharding(), original.schedule());
        var stale = new UpdateJobRequest(KEY, original.version() + 1, "stale-update", spec, "operator", "过期版本测试");
        boundary.failRollback.set(true);
        try {
            store.updateJob(stale);
            throw new IllegalStateException("过期配置不应提交");
        } catch (SchedulerException failure) {
            require(failure.getError() == SchedulerError.UNAVAILABLE, "回滚失败不能继续返回业务明确拒绝: " + failure.getError());
            require(failure.getCause() != null, "回滚失败必须保留可诊断原因");
        }
        requireUnavailable(() -> store.findJob(KEY));
        requireUnavailable(() -> store.updateJob(stale));
        store.close();
        boundary.failRollback.set(false);
        try (EmbeddedSchedulerStore reopened = EmbeddedSchedulerStore.open(directory, mapper, new SpringCronScheduleCalculator())) {
            require(original.equals(reopened.findJob(KEY)), "重开不能丢失原定义或应用失败的更新");
            require(run.equals(reopened.findRun(run.runId())), "回滚失败不应抹除原已提交运行");
            require(reopened.queryJobChanges(KEY, 0, 10).isEmpty(), "业务校验拒绝不能留下更新审计");
        }
    }

    private static Reply blockSynchronization(EmbeddedSchedulerStore store, SyncBoundary boundary) throws Exception {
        JobRun run = store.acceptShardRun(KEY, 1, "process-trigger", Instant.EPOCH, "business");
        boundary.mode.set(SyncMode.BLOCK);
        try (var workers = Executors.newFixedThreadPool(2)) {
            var claim = workers.submit(() -> store.claimShards(claim(), Duration.ofSeconds(30)));
            require(boundary.entered.await(10, TimeUnit.SECONDS), "授权未进入同步边界");
            CountDownLatch querying = new CountDownLatch(1);
            var query = workers.submit(() -> {
                querying.countDown();
                return store.queryWorkItems(run.runId(), null, 10);
            });
            try {
                require(querying.await(10, TimeUnit.SECONDS), "并发读取未就绪");
                try {
                    query.get(250, TimeUnit.MILLISECONDS);
                    throw new IllegalStateException("查询越过了尚未完成的持久化同步");
                } catch (TimeoutException expected) {
                    // 可观察的查询必须等待确认边界放行。
                }
            } finally {
                boundary.mode.set(SyncMode.NONE);
                boundary.release.countDown();
            }
            var assignments = claim.get(10, TimeUnit.SECONDS);
            require(query.get(10, TimeUnit.SECONDS).size() == 2, "放行后查询没有完整分片");
            return reply(store, run, assignments);
        } finally {
            boundary.mode.set(SyncMode.NONE);
            boundary.release.countDown();
        }
    }

    private static Reply failSynchronization(EmbeddedSchedulerStore store, Path directory, JsonMapper mapper, SyncBoundary boundary, SyncMode mode) {
        JobRun run = store.acceptShardRun(KEY, 1, "process-trigger", Instant.EPOCH, "business");
        boundary.mode.set(mode);
        requireUnavailable(() -> store.claimShards(claim(), Duration.ofSeconds(30)));
        requireUnavailable(() -> store.findRun(run.runId()));
        requireUnavailable(() -> store.claimShards(claim(), Duration.ofSeconds(30)));
        store.close();
        boundary.mode.set(SyncMode.NONE);
        try (EmbeddedSchedulerStore reopened = EmbeddedSchedulerStore.open(directory, mapper, new SpringCronScheduleCalculator())) {
            var original = reopened.queryWorkItems(run.runId(), null, 10).stream()
                    .map(work -> reopened.findAttempt(work.currentAttemptId())).toList();
            require(original.size() == 2, "同步确认失败后未保存完整批次");
            var replay = reopened.claimShards(claim(), Duration.ofSeconds(30));
            require(replay.size() == original.size(), "重开返回空批次或不完整批次");
            for (var assignment : replay) {
                var saved = original.stream().filter(attempt -> attempt.attemptId().equals(assignment.context().attemptId()))
                        .findFirst().orElseThrow(() -> new IllegalStateException("重放创建了新尝试"));
                require(saved.leaseExpiresAt().equals(assignment.leaseExpiresAt()), "重放改变原期限");
            }
            return reply(reopened, run, replay);
        }
    }

    private static Reply reply(EmbeddedSchedulerStore store, JobRun run, List<ShardExecutionAssignment> assignments) {
        int attempts = 0;
        for (var work : store.queryWorkItems(run.runId(), null, 10)) {
            attempts += store.queryAttempts(work.workItemId(), 0, 10).size();
        }
        return new Reply(run, assignments, attempts);
    }

    private static void requireUnavailable(Runnable action) {
        try {
            action.run();
            throw new IllegalStateException("未确认实例不应继续成功服务");
        } catch (SchedulerException failure) {
            require(failure.getError() == SchedulerError.UNAVAILABLE, "未确认结果必须报告不可用");
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    /** JDBC 代理仅替换同步外部调用的时序/结果，事务、SQL 和文件均由真实 H2 执行；仅注册于子 JVM。 */
    private static void installDriver(SyncBoundary boundary) throws SQLException {
        Driver h2 = new org.h2.Driver();
        var drivers = DriverManager.getDrivers();
        while (drivers.hasMoreElements()) {
            Driver driver = drivers.nextElement();
            if (driver instanceof org.h2.Driver) {
                DriverManager.deregisterDriver(driver);
            }
        }
        DriverManager.registerDriver(new Driver() {
            @Override
            public Connection connect(String url, Properties info) throws SQLException {
                if (!acceptsURL(url)) {
                    return null;
                }
                Connection actual = h2.connect(url, info);
                return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                        (proxy, method, args) -> {
                            if ("rollback".equals(method.getName()) && boundary.failRollback.getAndSet(false)) {
                                throw new SQLException("模拟业务条件拒绝后的回滚失败");
                            }
                            Object result = invoke(actual, method, args);
                            if (result instanceof PreparedStatement prepared) {
                                return statement(prepared, PreparedStatement.class, (String) args[0], boundary);
                            }
                            if (result instanceof Statement statement) {
                                return statement(statement, Statement.class, null, boundary);
                            }
                            return result;
                        });
            }

            @Override
            public boolean acceptsURL(String url) throws SQLException {
                return h2.acceptsURL(url);
            }

            @Override
            public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) throws SQLException {
                return h2.getPropertyInfo(url, info);
            }

            @Override
            public int getMajorVersion() {
                return h2.getMajorVersion();
            }

            @Override
            public int getMinorVersion() {
                return h2.getMinorVersion();
            }

            @Override
            public boolean jdbcCompliant() {
                return h2.jdbcCompliant();
            }

            @Override
            public Logger getParentLogger() {
                return Logger.getLogger("embedded-store-test");
            }
        });
    }

    private static Object statement(Statement actual, Class<?> type, String preparedSql, SyncBoundary boundary) {
        return Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> {
            String sql = preparedSql;
            if (args != null && args.length > 0 && args[0] instanceof String text) {
                sql = text;
            }
            boolean sync = method.getName().startsWith("execute") && "CHECKPOINT SYNC".equalsIgnoreCase(sql);
            SyncMode mode = boundary.mode.get();
            if (sync && mode == SyncMode.BLOCK) {
                boundary.entered.countDown();
                if (!boundary.release.await(10, TimeUnit.SECONDS)) {
                    throw new SQLException("测试同步边界未释放");
                }
            }
            if (sync && mode == SyncMode.FAIL_BEFORE) {
                throw new SQLException("模拟提交后同步尚未执行即失败");
            }
            Object result = invoke(actual, method, args);
            if (sync && mode == SyncMode.FAIL_AFTER) {
                throw new SQLException("模拟同步完成后确认丢失");
            }
            return result;
        });
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    private enum SyncMode {
        NONE, BLOCK, FAIL_BEFORE, FAIL_AFTER
    }

    private static final class SyncBoundary {
        private final AtomicReference<SyncMode> mode = new AtomicReference<>(SyncMode.NONE);
        private final AtomicBoolean failRollback = new AtomicBoolean();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
    }

    private static void signal(String message) {
        System.out.println("STORE " + message);
        System.out.flush();
    }

    /** 实际受理结果、返回给 Worker 的授权和持久尝试计数，三者分别核对。 */
    public record Reply(JobRun run, List<ShardExecutionAssignment> assignments, int attemptCount) {
    }
}
