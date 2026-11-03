package com.wind.tianshu.support;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.jspecify.annotations.NullMarked;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 文件引擎实验的子 JVM。复用测试 Store 和固定时钟，验证文件、事务、重开与既有恢复规则。
 * keeper 连接在整个进程操作窗口内保持数据库打开；握手只供故障注入，不代表业务响应。
 * 不提供生产存储、数据库时间或硬件掉电保证。
 *
 * @author wuxp
 * @since 2026-11-02
 */
@NullMarked
public final class EmbeddedStorageProcess {

    private static final Instant NOW = Instant.parse("2026-11-02T00:00:00Z");

    private static final JobKey JOB = new JobKey("billing", "embedded-storage");

    private static final HandlerCapability CAPABILITY = new HandlerCapability("file-v1", RecoveryMode.NONE);

    private static final String HANDLER = "scan";

    private static final String WORKER = "worker-original";

    private static final Duration LEASE = Duration.ofSeconds(10);

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private EmbeddedStorageProcess() {
    }

    /**
     * @param args 操作和 @TempDir 内的数据库基路径；只有 initialize 可创建新文件
     * @throws Exception 握手、协议或存储操作失败，子进程以非零状态退出
     */
    public static void main(String[] args) throws Exception {
        String operation = args[0];
        Path database = Path.of(args[1]).toAbsolutePath();
        boolean initialize = operation.equals("initialize");
        if (initialize && Files.exists(Path.of(database + ".mv.db"))) {
            signal("INITIALIZATION_REFUSED");
            return;
        }
        String url = "jdbc:h2:file:" + database
                + ";MODE=MySQL;WRITE_DELAY=0;FILE_LOCK=FS;AUTO_SERVER=FALSE;DB_CLOSE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=5000";
        if (!initialize) {
            url += ";IFEXISTS=TRUE";
        }
        try (Connection keeper = DriverManager.getConnection(url, "sa", "")) {
            if (initialize) {
                initializeSchema(keeper);
            }
            var dataSource = new DriverManagerDataSource(url, "sa", "");
            var jdbc = new JdbcTemplate(dataSource);
            var transactionManager = new DataSourceTransactionManager(dataSource);
            var clock = new AdjustableClock(NOW);
            SchedulerStore store = new H2SchedulerStore(jdbc, transactionManager, MAPPER, clock);
            List<ShardExecutionAssignment> assignments = List.of();
            switch (operation) {
                case "initialize" -> {
                    store.declareHandler(JOB.application(), HANDLER, CAPABILITY);
                    store.createJob(JOB, HANDLER, "default-input",
                            new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null),
                            JobDefinitionState.ENABLED, new Sharding(2, Map.of(0, "left", 1, "right")));
                }
                case "grant", "replay" -> assignments = acceptAndClaim(store);
                case "start" -> {
                    for (ExecutionAttempt attempt : snapshot(store, jdbc).attempts()) {
                        store.startAttempt(attempt.attemptId(), WORKER, "start-" + attempt.attemptId());
                    }
                }
                case "uncommitted" -> {
                    new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
                        List<ShardExecutionAssignment> pending = acceptAndClaim(store);
                        signal("UNCOMMITTED " + MAPPER.writeValueAsString(new Reply(snapshot(store, jdbc), pending)));
                        awaitParent();
                        status.setRollbackOnly();
                    });
                    return;
                }
                case "recover-granted" -> recover(store, clock, jdbc, false);
                case "recover-active" -> recover(store, clock, jdbc, true);
                case "read", "hold" -> {
                    // 保持 keeper 连接，观察与空闲期间都不让第二个 JVM 接管。
                }
                default -> throw new IllegalArgumentException("未知实验操作: " + operation);
            }
            try (var statement = keeper.createStatement()) {
                statement.execute("CHECKPOINT SYNC");
            }
            signal("SYNCED " + MAPPER.writeValueAsString(new Reply(snapshot(store, jdbc), assignments)));
            awaitParent();
        } catch (SQLException failure) {
            signal("SQL_ERROR " + failure.getErrorCode());
        }
    }

    private static void initializeSchema(Connection connection) throws SQLException {
        try (var statement = connection.createStatement();
             var tables = statement.executeQuery("SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'PUBLIC'")) {
            tables.next();
            if (tables.getInt(1) != 0) {
                throw new IllegalStateException("初始化不能覆盖现有表");
            }
        }
        ScriptUtils.executeSqlScript(connection, new ClassPathResource("jdbc-schema.sql"));
        ScriptUtils.executeSqlScript(connection, new ClassPathResource("jdbc-data.sql"));
    }

    private static List<ShardExecutionAssignment> acceptAndClaim(SchedulerStore store) {
        store.acceptShardRun(JOB, 1, "trigger-original", NOW, "business-input");
        return store.claimShards(new ClaimWorkRequest(JOB.application(), WORKER, "claim-original",
                Map.of(HANDLER, CAPABILITY), 2, true), LEASE);
    }

    private static void recover(SchedulerStore store, AdjustableClock clock, JdbcTemplate jdbc, boolean started) {
        Snapshot before = snapshot(store, jdbc);
        clock.advance(Duration.ofSeconds(11));
        for (ExecutionAttempt attempt : before.attempts()) {
            try {
                store.startAttempt(attempt.attemptId(), WORKER, "start-" + attempt.attemptId());
                throw new IllegalStateException("过期授权不应获得开始许可");
            } catch (SchedulerException failure) {
                if (failure.getError() != SchedulerError.EXECUTION_EXPIRED) {
                    throw failure;
                }
            }
            if (!store.expireAttempt(attempt.attemptId(), WORKER)) {
                throw new IllegalStateException("原授权未按期限回收");
            }
        }
        if (started) {
            JobRun run = before.runs().getFirst();
            if (!store.closeRun(run.runId(), run.version())) {
                throw new IllegalStateException("未知运行未收尾");
            }
        } else {
            store.claimShards(new ClaimWorkRequest(JOB.application(), "worker-replacement", "claim-after-restart",
                    Map.of(HANDLER, CAPABILITY), 2, true), LEASE);
        }
    }

    private static Snapshot snapshot(SchedulerStore store, JdbcTemplate jdbc) {
        List<JobRun> runs = store.queryRuns(JOB, null, 10);
        List<JobWorkItem> works = new ArrayList<>();
        List<ExecutionAttempt> attempts = new ArrayList<>();
        for (JobRun run : runs) {
            List<JobWorkItem> current = store.queryWorkItems(run.runId(), null, 10);
            works.addAll(current);
            for (JobWorkItem work : current) {
                attempts.addAll(store.queryAttempts(work.workItemId(), 0, 10));
            }
        }
        Integer claimReceipts = jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record WHERE record_kind = 'claim'", Integer.class);
        Integer persistedWorks = jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record WHERE record_kind = 'work'", Integer.class);
        Integer persistedAttempts = jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record WHERE record_kind = 'attempt'", Integer.class);
        return new Snapshot(store.queryJobs(JOB.application(), null, 10), runs, works, attempts, claimReceipts, persistedWorks, persistedAttempts);
    }

    private static void signal(String message) {
        System.out.println("PROBE " + message);
        System.out.flush();
    }

    private static void awaitParent() {
        try {
            String command = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8)).readLine();
            if (!"STOP".equals(command)) {
                throw new IllegalStateException("实验进程未收到正常关闭指令");
            }
        } catch (IOException failure) {
            throw new IllegalStateException("实验握手失败", failure);
        }
    }

    /** 实际协议返回与持久快照分开传回，避免只读数据库而漏验返回给 Worker 的授权。 */
    public record Reply(Snapshot snapshot, List<ShardExecutionAssignment> assignments) {
    }

    /** 子进程从实际查询读取的事实，用于比较正常重开与异常重启后的可观察结果。 */
    public record Snapshot(List<JobDefinition> jobs, List<JobRun> runs, List<JobWorkItem> works,
                           List<ExecutionAttempt> attempts, int claimReceipts, int persistedWorks, int persistedAttempts) {
    }
}
