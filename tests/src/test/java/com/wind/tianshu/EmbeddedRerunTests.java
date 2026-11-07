package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.MisfirePolicy;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.RunTriggerType;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobRunRerun;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.RerunJobRequest;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.model.request.UpdateJobRequest;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 正式文件 Store 的历史重跑；通过真实 Worker 写业务结果，并回读关闭重开的持久事实。
 * 本地文件验证不代表容器持久卷、设备断电或外部业务恰好一次。
 *
 * @author wuxp
 * @since 2026-11-06
 */
class EmbeddedRerunTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final SpringCronScheduleCalculator CALCULATOR = new SpringCronScheduleCalculator();
    private static final JobKey KEY = new JobKey("billing", "embedded-rerun");
    private static final HandlerCapability CAPABILITY = new HandlerCapability("old-date-v1", RecoveryMode.NONE);
    private static final ExecutionPolicy POLICY = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), Duration.ofMinutes(2));
    private static final Duration LEASE = Duration.ofSeconds(30);

    @TempDir
    Path directory;

    /**
     * 源四片完成后切换当前处理器、日期、八片和策略；真实 Worker 只重做源 1/4、3/4。
     * 重跑新预算从本次受理开始，历史计划时间及快照不变；完成、暂停和重开后返回首次受理回执。
     */
    @Test
    void testRealWorkerRerunsOriginalDateAndSparseShardsAfterConfigurationChanges() throws Exception {
        Path database = directory.resolve("scheduler");
        Path business = Files.createDirectory(directory.resolve("business"));
        JobRun source;
        JobRun accepted;
        JobRun completed;
        JobRunRerun audit;
        List<JobWorkItem> originalWorks;
        List<ExecutionAttempt> originalAttempts;
        try (EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(database, MAPPER, CALCULATOR)) {
            WindJobServer server = server(store);
            HandlerBinding<String> binding = new HandlerBinding<>("old-scan", CAPABILITY, value -> value, (input, execution) -> {
                var context = execution.context();
                String result = input + "|" + context.shardIndex() + "/" + context.shardCount() + "|" + context.shardParameter();
                Files.writeString(business.resolve(context.runId() + "-" + context.shardIndex() + ".txt"), result, StandardOpenOption.CREATE_NEW);
            });
            WindJobWorker worker = new WindJobWorker(server, KEY.application(), "worker", List.of(binding), 4,
                    Duration.ofMillis(30), Duration.ofSeconds(1), Duration.ofMillis(100));
            try {
                worker.start();
                JobSchedule oldSchedule = new JobSchedule("0 0 0 1 1 *", "UTC", MisfirePolicy.SKIP);
                var definition = server.createJob(KEY, new JobSpec("old-scan", "default-date", POLICY,
                        new Sharding(4, Map.of(1, "west", 3, "east")), oldSchedule), JobDefinitionState.ENABLED);
                JobRun initial = store.acceptShardRun(KEY, definition.version(), "source", Instant.parse("2026-01-01T00:00:00Z"), "business-date=2026-11-05");
                await(() -> server.findRun(initial.runId()).state() == JobRunState.SUCCEEDED);
                source = server.findRun(initial.runId());
                originalWorks = server.queryWorkItems(source.runId(), null, 10);
                originalAttempts = originalWorks.stream().flatMap(work -> server.queryAttempts(work.workItemId(), 0, 10).stream()).toList();
                server.declareHandler(KEY.application(), "new-scan", new HandlerCapability("new-date-v2", RecoveryMode.AFTER_FAILURE));
                ExecutionPolicy currentPolicy = new ExecutionPolicy(3, RecoveryMode.AFTER_FAILURE, Duration.ofSeconds(1), Duration.ofMinutes(5), null);
                var updated = server.updateJob(new UpdateJobRequest(KEY, definition.version(), "expand",
                        new JobSpec("new-scan", "business-date=2026-11-06", currentPolicy, new Sharding(8, Map.of()), null),
                        "operator", "后续日期切换处理器并扩片"));
                Map<Integer, Long> selected = originalWorks.stream().filter(work -> work.shard().index() == 1 || work.shard().index() == 3)
                        .collect(Collectors.toMap(work -> work.shard().index(), JobWorkItem::version));
                RerunJobRequest request = new RerunJobRequest(KEY, source.runId(), updated.version(), selected,
                        "rerun", "operator", "重新核算旧日期西区和东区");

                accepted = server.rerun(request);
                await(() -> server.findRun(accepted.runId()).state() == JobRunState.SUCCEEDED);
                completed = server.findRun(accepted.runId());
                audit = server.findRunRerun(accepted.runId());
                server.pauseJob(KEY, updated.version());
                assertEquals(accepted, server.rerun(request));
                assertEquals(request, audit.request());
                assertEquals(accepted, audit.run());
                assertEquals(accepted.acceptedAt(), audit.recordedAt());
                assertEquals(source, server.findRun(source.runId()));
                assertEquals(originalWorks, server.queryWorkItems(source.runId(), null, 10));
                assertEquals(originalAttempts, originalWorks.stream().flatMap(work -> server.queryAttempts(work.workItemId(), 0, 10).stream()).toList());
                assertEquals(source.definitionVersion(), accepted.definitionVersion());
                assertEquals(source.handlerKey(), accepted.handlerKey());
                assertEquals(source.handlerCapability(), accepted.handlerCapability());
                assertEquals(source.executionPolicy(), accepted.executionPolicy());
                assertEquals(source.sharding(), accepted.sharding());
                assertEquals(source.schedule(), accepted.schedule());
                assertEquals(source.scheduledAt(), accepted.scheduledAt());
                assertTrue(accepted.acceptedAt().isAfter(source.acceptedAt()));
                assertEquals(source.runId(), completed.sourceRunId());
                assertEquals(RunTriggerType.RERUN, completed.trigger());
                assertNull(completed.cancelRequestedAt());
                List<JobWorkItem> rerunWorks = server.queryWorkItems(accepted.runId(), null, 10);
                assertEquals(Set.of(1, 3), rerunWorks.stream().map(work -> work.shard().index()).collect(Collectors.toSet()));
                for (JobWorkItem work : rerunWorks) {
                    assertEquals(JobWorkItemState.SUCCEEDED, work.state());
                    assertFalse(originalWorks.stream().anyMatch(original -> original.workItemId().equals(work.workItemId())));
                    List<ExecutionAttempt> attempts = server.queryAttempts(work.workItemId(), 0, 10);
                    assertEquals(1, attempts.size());
                    assertFalse(originalAttempts.stream().anyMatch(original -> original.attemptId().equals(attempts.getFirst().attemptId())));
                }
            } finally {
                worker.shutdown(Duration.ofSeconds(2));
                assertTrue(worker.awaitTermination(Duration.ofSeconds(10)));
            }
        }
        try (EmbeddedSchedulerStore reopened = EmbeddedSchedulerStore.open(database, MAPPER, CALCULATOR)) {
            assertEquals(source, reopened.findRun(source.runId()));
            assertEquals(originalWorks, reopened.queryWorkItems(source.runId(), null, 10));
            assertEquals(originalAttempts, originalWorks.stream().flatMap(work -> reopened.queryAttempts(work.workItemId(), 0, 10).stream()).toList());
            assertEquals(completed, reopened.findRun(completed.runId()));
            assertEquals(audit, reopened.findRunRerun(completed.runId()));
            assertEquals(accepted, reopened.acceptRerun(audit.request()));
            assertEquals(2, reopened.queryRuns(KEY, null, 10).size());
            assertEquals("business-date=2026-11-05|1/4|west", Files.readString(business.resolve(accepted.runId() + "-1.txt")));
            assertEquals("business-date=2026-11-05|3/4|east", Files.readString(business.resolve(accepted.runId() + "-3.txt")));
            assertFalse(Files.exists(business.resolve(accepted.runId() + "-0.txt")));
            assertFalse(Files.exists(business.resolve(accepted.runId() + "-2.txt")));
            try (var effects = Files.list(business)) {
                assertEquals(6, effects.count());
            }
        }
    }

    /** 正式 Store 同样要求风险与业务两项核实；原 UNKNOWN/审计跨重开保留且不重复建立新片。 */
    @Test
    void testUnknownNeedsBothConfirmationsAndPreservesHistoryAcrossReopen() {
        Path database = directory.resolve("unknown");
        JobRun source;
        JobRun accepted;
        RerunJobRequest request;
        try (EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(database, MAPPER, CALCULATOR)) {
            WindJobServer server = server(store);
            source = completeSource(server, ExecutionOutcome.UNCONFIRMED);
            JobWorkItem original = server.queryWorkItems(source.runId(), null, 10).getFirst();
            JobWorkItem confirmed = server.resolveWorkItem(new ResolveWorkItemRequest(original.workItemId(), original.version(), "business",
                    WorkItemResolutionAction.CONFIRM_SUCCEEDED, "核对下游记录", "business-evidence", "operator"));
            RerunJobRequest unsafe = new RerunJobRequest(KEY, source.runId(), 1, Map.of(0, confirmed.version()), "unsafe", "operator", "旧执行仍需隔离");
            assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class, () -> server.rerun(unsafe)).getError());
            assertEquals(List.of(source), server.queryRuns(KEY, null, 10));
            assertEquals(List.of(confirmed), server.queryWorkItems(source.runId(), null, 10));
            assertNull(server.findRunRerun(source.runId()));
            JobWorkItem safe = server.resolveWorkItem(new ResolveWorkItemRequest(confirmed.workItemId(), confirmed.version(), "safe",
                    WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE, "已隔离旧执行", "isolation-evidence", "operator"));
            request = new RerunJobRequest(KEY, source.runId(), 1, Map.of(0, safe.version()), "both", "operator", "有意重做已成功业务");
            accepted = server.rerun(request);
            assertEquals(JobWorkItemState.UNKNOWN, server.queryWorkItems(source.runId(), null, 10).getFirst().state());
            assertEquals(source, server.findRun(source.runId()));
            assertNotEquals(source.runId(), accepted.runId());
        }
        try (EmbeddedSchedulerStore reopened = EmbeddedSchedulerStore.open(database, MAPPER, CALCULATOR)) {
            assertEquals(accepted, reopened.acceptRerun(request));
            assertEquals(source, reopened.findRun(source.runId()));
            assertEquals(1, reopened.queryWorkItems(accepted.runId(), null, 10).size());
            JobWorkItem original = reopened.queryWorkItems(source.runId(), null, 10).getFirst();
            assertEquals(2, reopened.queryWorkItemResolutions(original.workItemId(), 0, 10).size());
            assertEquals(1, reopened.queryAttempts(original.workItemId(), 0, 10).size());
            assertEquals(request, reopened.findRunRerun(accepted.runId()).request());
        }
    }

    /** 相同重跑请求并发到达正式文件 Store，只提交一组 Run、分片与审计。 */
    @Test
    void testConcurrentReplayCreatesOneDurableRerun() throws Exception {
        try (EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(directory.resolve("concurrent"), MAPPER, CALCULATOR);
             var executor = Executors.newFixedThreadPool(2)) {
            WindJobServer server = server(store);
            JobRun source = completeSource(server, ExecutionOutcome.SUCCEEDED);
            JobWorkItem work = server.queryWorkItems(source.runId(), null, 10).getFirst();
            RerunJobRequest request = new RerunJobRequest(KEY, source.runId(), 1, Map.of(0, work.version()), "same", "operator", "同次请求重传");
            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch start = new CountDownLatch(1);
            var first = executor.submit(() -> {
                ready.countDown();
                assertTrue(start.await(5, TimeUnit.SECONDS));
                return store.acceptRerun(request);
            });
            var second = executor.submit(() -> {
                ready.countDown();
                assertTrue(start.await(5, TimeUnit.SECONDS));
                return store.acceptRerun(request);
            });
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            JobRun accepted = first.get(5, TimeUnit.SECONDS);
            assertEquals(accepted, second.get(5, TimeUnit.SECONDS));
            assertEquals(2, store.queryRuns(KEY, null, 10).size());
            assertEquals(1, store.queryWorkItems(accepted.runId(), null, 10).size());
            assertEquals(accepted, store.findRunRerun(accepted.runId()).run());
        }
    }

    /** 已关闭 Store 的审计查询应报告存储不可用，不能越过生命周期边界暴露底层 JDBC 异常。 */
    @Test
    void testRerunAuditQueryAfterCloseReportsUnavailable() {
        EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(directory.resolve("closed"), MAPPER, CALCULATOR);
        JobRun accepted;
        try (store) {
            JobRun source = completeSource(server(store), ExecutionOutcome.SUCCEEDED);
            JobWorkItem work = store.queryWorkItems(source.runId(), null, 10).getFirst();
            RerunJobRequest request = new RerunJobRequest(KEY, source.runId(), 1, Map.of(0, work.version()), "closed-query", "operator", "重跑后关闭存储");
            accepted = store.acceptRerun(request);
            assertEquals(accepted, store.findRunRerun(accepted.runId()).run());
        }

        SchedulerException failure = assertThrows(SchedulerException.class, () -> store.findRunRerun(accepted.runId()));
        assertEquals(SchedulerError.UNAVAILABLE, failure.getError());
    }

    /** 正式数据库拒绝受理末端的回执写入时，Run、工作和回执全部回滚；重开后原请求可重新受理。 */
    @Test
    void testReceiptWriteFailureRollsBackRerunAndAllWorks() throws Exception {
        Path database = directory.resolve("receipt-failure");
        JobRun source;
        JobWorkItem sourceWork;
        List<ExecutionAttempt> sourceAttempts;
        RerunJobRequest request;
        try (EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(database, MAPPER, CALCULATOR);
             Connection connection = faultConnection(database)) {
            source = completeSource(server(store), ExecutionOutcome.SUCCEEDED);
            sourceWork = store.queryWorkItems(source.runId(), null, 10).getFirst();
            sourceAttempts = store.queryAttempts(sourceWork.workItemId(), 0, 10);
            request = new RerunJobRequest(KEY, source.runId(), 1, Map.of(0, sourceWork.version()), "receipt-failure", "operator", "验证受理原子提交");
            JdbcTemplate jdbc = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
            jdbc.execute("ALTER TABLE t_tianshu_request ADD CONSTRAINT reject_rerun_receipt CHECK (operation <> 'rerun')");

            assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class, () -> store.acceptRerun(request)).getError());
            assertEquals(1L, jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_run", Long.class));
            assertEquals(1L, jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_work", Long.class));
            assertEquals(0L, jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_request WHERE operation = 'rerun'", Long.class));
        }
        try (EmbeddedSchedulerStore reopened = EmbeddedSchedulerStore.open(database, MAPPER, CALCULATOR);
             Connection connection = faultConnection(database)) {
            assertEquals(List.of(source), reopened.queryRuns(KEY, null, 10));
            assertEquals(List.of(sourceWork), reopened.queryWorkItems(source.runId(), null, 10));
            assertEquals(sourceAttempts, reopened.queryAttempts(sourceWork.workItemId(), 0, 10));
            JdbcTemplate jdbc = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
            assertEquals(1L, jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_work", Long.class));
            assertEquals(0L, jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_request WHERE operation = 'rerun'", Long.class));
            jdbc.execute("ALTER TABLE t_tianshu_request DROP CONSTRAINT reject_rerun_receipt");

            JobRun accepted = reopened.acceptRerun(request);
            assertEquals(2, reopened.queryRuns(KEY, null, 10).size());
            assertEquals(1, reopened.queryWorkItems(accepted.runId(), null, 10).size());
            assertEquals(request, reopened.findRunRerun(accepted.runId()).request());
        }
    }

    /** 明确注入缺失冻结字段的旧持久快照，不得从当前定义补猜分片或处理能力。 */
    @Test
    void testSourceWithoutFrozenShardingOrCapabilityIsRejected() throws Exception {
        Path database = directory.resolve("old-source");
        try (EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(database, MAPPER, CALCULATOR);
             Connection connection = faultConnection(database)) {
            JobRun source = completeSource(server(store), ExecutionOutcome.SUCCEEDED);
            JobWorkItem work = store.queryWorkItems(source.runId(), null, 10).getFirst();
            JdbcTemplate jdbc = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
            for (String missingField : List.of("sharding", "handlerCapability")) {
                ObjectNode oldSnapshot = (ObjectNode) MAPPER.valueToTree(source);
                oldSnapshot.remove(missingField);
                assertEquals(1, jdbc.update("UPDATE t_tianshu_run SET snapshot = ?", MAPPER.writeValueAsString(oldSnapshot)));
                RerunJobRequest request = new RerunJobRequest(KEY, source.runId(), 1, Map.of(0, work.version()),
                        "missing-" + missingField, "operator", "拒绝不完整来源快照");

                assertRejectedWithoutRerun(store, jdbc, request, SchedulerError.STATE_CONFLICT);
            }
        }
    }

    /** 来源能力声明缺失或已改变时拒绝重跑，即使当前任务定义仍然引用原处理器。 */
    @Test
    void testMissingOrChangedHandlerDeclarationCannotSubstituteSourceCapability() throws Exception {
        Path database = directory.resolve("handler-declaration");
        try (EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(database, MAPPER, CALCULATOR);
             Connection connection = faultConnection(database)) {
            JobRun source = completeSource(server(store), ExecutionOutcome.SUCCEEDED);
            JobWorkItem work = store.queryWorkItems(source.runId(), null, 10).getFirst();
            JdbcTemplate jdbc = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
            var declaration = jdbc.queryForMap("SELECT application, handler_key, capability FROM t_tianshu_handler");
            assertEquals(1, jdbc.update("DELETE FROM t_tianshu_handler"));
            RerunJobRequest request = new RerunJobRequest(KEY, source.runId(), 1, Map.of(0, work.version()), "handler-declaration", "operator", "拒绝能力替代");

            assertRejectedWithoutRerun(store, jdbc, request, SchedulerError.STATE_CONFLICT);
            HandlerCapability changed = new HandlerCapability("changed-contract", RecoveryMode.NONE);
            jdbc.update("INSERT INTO t_tianshu_handler(application, handler_key, capability) VALUES (?, ?, ?)",
                    declaration.get("application"), declaration.get("handler_key"), MAPPER.writeValueAsString(changed));
            assertRejectedWithoutRerun(store, jdbc, request, SchedulerError.STATE_CONFLICT);
            assertEquals(source, store.findRun(source.runId()));
        }
    }

    /** 只用于本测试临时库的故障注入连接，连接真实表且不替换正式 Store 的事务路径。 */
    private Connection faultConnection(Path database) throws SQLException {
        String url = "jdbc:h2:file:" + database.resolve("scheduler")
                + ";MODE=MySQL;WRITE_DELAY=0;FILE_LOCK=FS;AUTO_SERVER=FALSE;DB_CLOSE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=5000;IFEXISTS=TRUE";
        return DriverManager.getConnection(url, "sa", "");
    }

    private void assertRejectedWithoutRerun(EmbeddedSchedulerStore store, JdbcTemplate jdbc, RerunJobRequest request, SchedulerError expected) {
        var runs = store.queryRuns(KEY, null, 10);
        var sourceWorks = store.queryWorkItems(request.sourceRunId(), null, 10);
        var counts = jdbc.queryForMap("SELECT (SELECT COUNT(*) FROM t_tianshu_run) AS runs,"
                + " (SELECT COUNT(*) FROM t_tianshu_work) AS works,"
                + " (SELECT COUNT(*) FROM t_tianshu_request WHERE operation = 'rerun') AS receipts");

        assertEquals(expected, assertThrows(SchedulerException.class, () -> store.acceptRerun(request)).getError());

        assertEquals(runs, store.queryRuns(KEY, null, 10));
        assertEquals(sourceWorks, store.queryWorkItems(request.sourceRunId(), null, 10));
        assertEquals(counts, jdbc.queryForMap("SELECT (SELECT COUNT(*) FROM t_tianshu_run) AS runs,"
                + " (SELECT COUNT(*) FROM t_tianshu_work) AS works,"
                + " (SELECT COUNT(*) FROM t_tianshu_request WHERE operation = 'rerun') AS receipts"));
    }

    private JobRun completeSource(WindJobServer server, ExecutionOutcome outcome) {
        server.declareHandler(KEY.application(), "old-scan", CAPABILITY);
        server.createJob(KEY, "old-scan", "business-date=2026-11-05", POLICY, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        JobRun run = server.triggerJob(KEY, "source", null);
        var assignment = server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "claim", Map.of("old-scan", CAPABILITY), 1, true)).getFirst();
        server.startAttempt(assignment.context().attemptId(), "worker", "start");
        server.report(new ReportExecutionRequest(assignment.context().attemptId(), "worker", outcome, null));
        JobRun completed = server.findRun(run.runId());
        assertNotEquals(JobRunState.OPEN, completed.state());
        return completed;
    }

    private WindJobServer server(EmbeddedSchedulerStore store) {
        return new WindJobServer(store, Clock.systemUTC(), LEASE);
    }

    private void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "等待正式 Worker 完成重跑超时");
            TimeUnit.MILLISECONDS.sleep(20);
        }
    }
}
