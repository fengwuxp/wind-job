package com.wind.tianshu;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 正式文件 Store 的安全让出、失败预算、历史与旧文件兼容；不替换调度规则或存储时间。
 *
 * @author wuxp
 * @since 2026-11-03
 */
class JobYieldTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final JobKey KEY = new JobKey("billing", "yield-batch");
    private static final String HANDLER = "batch";
    private static final HandlerCapability SAFE = new HandlerCapability("batch-v2", RecoveryMode.NONE, true);
    private static final Duration LEASE = Duration.ofSeconds(10);

    @TempDir
    Path directory;

    /** 安全让出保留同轮同片并立即可领；多次发布不消耗 maxAttempts=1，代次历史跨文件重开保留。 */
    @Test
    void testRepeatedYieldPreservesIdentityAndDoesNotConsumeFailureBudget() {
        Path data = directory.resolve("scheduler");
        String runId;
        String workId;
        ReportExecutionRequest last;
        try (EmbeddedSchedulerStore store = create(data)) {
            runId = accept(store, SAFE, 1, RecoveryMode.NONE, Duration.ofHours(1)).runId();
            var first = start(store, SAFE, "first", LEASE);
            workId = first.context().shardRunId();
            for (int generation = 1; generation <= 3; generation++) {
                var current = first;
                assertEquals(generation, current.context().attemptNumber());
                store.reportAttempt(yieldReport(current));
                assertEquals(ExecutionAttemptState.YIELDED, store.findAttempt(current.context().attemptId()).state());
                var waiting = store.findWorkItem(workId);
                assertEquals(JobWorkItemState.READY, waiting.state());
                assertNull(waiting.currentAttemptId());
                assertFalse(waiting.unresolvedExecution());
                first = start(store, SAFE, "next-" + generation, LEASE);
                assertEquals(runId, first.context().runId());
                assertEquals(workId, first.context().shardRunId());
                assertEquals("2026-11-03", first.parameters());
                assertNotEquals(current.context().attemptId(), first.context().attemptId());
            }
            assertEquals(4, first.context().attemptNumber());
            last = new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, "完成");
            store.reportAttempt(last);
        }
        try (EmbeddedSchedulerStore store = open(data)) {
            store.reportAttempt(last);
            assertEquals(JobWorkItemState.SUCCEEDED, store.findWorkItem(workId).state());
            assertEquals(runId, store.findWorkItem(workId).runId());
            assertEquals(List.of(ExecutionAttemptState.YIELDED, ExecutionAttemptState.YIELDED, ExecutionAttemptState.YIELDED,
                    ExecutionAttemptState.SUCCEEDED), store.queryAttempts(workId, 0, 10).stream().map(attempt -> attempt.state()).toList());
        }
    }

    /** 回报丢响应后原请求可重放；修改让出原因或结果不能覆盖已经提交的尝试事实。 */
    @Test
    void testYieldReceiptReplayIsExactAcrossReopen() {
        Path data = directory.resolve("scheduler");
        ReportExecutionRequest request;
        String workId;
        try (EmbeddedSchedulerStore store = create(data)) {
            accept(store, SAFE, 1, RecoveryMode.NONE, Duration.ZERO);
            var assignment = start(store, SAFE, "claim", LEASE);
            workId = assignment.context().shardRunId();
            request = yieldReport(assignment);
            store.reportAttempt(request);
        }
        try (EmbeddedSchedulerStore store = open(data)) {
            store.reportAttempt(request);
            assertError(SchedulerError.REQUEST_CONFLICT, () -> store.reportAttempt(new ReportExecutionRequest(request.attemptId(),
                    request.workerId(), ExecutionOutcome.STOPPED, request.detail(), false)));
            assertEquals(1, store.queryAttempts(workId, 0, 10).size());
            assertEquals(JobWorkItemState.READY, store.findWorkItem(workId).state());
        }
    }

    /** 无安全续做声明的旧任务既不能伪造让出，也不能用本地能力提升冻结运行的承诺。 */
    @Test
    void testFrozenCapabilityRejectsForgedYieldAndLocalUpgrade() {
        HandlerCapability original = new HandlerCapability("batch-v1", RecoveryMode.NONE);
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            accept(store, original, 1, RecoveryMode.NONE, Duration.ZERO);
            HandlerCapability upgraded = new HandlerCapability(original.contractId(), RecoveryMode.NONE, true);
            assertTrue(store.claimShards(claim(upgraded, "upgrade"), LEASE).isEmpty());
            var assignment = start(store, original, "original", LEASE);
            assertError(SchedulerError.STATE_CONFLICT, () -> store.reportAttempt(yieldReport(assignment)));
            assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(assignment.context().attemptId()).state());
            assertEquals(JobWorkItemState.CLAIMED, store.findWorkItem(assignment.context().shardRunId()).state());
        }
    }

    /** 管理取消先于让出回报提交时，退出事实收为取消，不能再次分配。 */
    @Test
    void testCancellationWinsOverYield() {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            JobRun run = accept(store, SAFE, 1, RecoveryMode.NONE, Duration.ZERO);
            var assignment = start(store, SAFE, "claim", LEASE);
            store.requestCancellation(run.runId());
            store.reportAttempt(yieldReport(assignment));
            assertEquals(ExecutionAttemptState.CANCELLED, store.findAttempt(assignment.context().attemptId()).state());
            assertEquals(JobWorkItemState.CANCELLED, store.findWorkItem(assignment.context().shardRunId()).state());
            assertTrue(store.claimShards(claim(SAFE, "replacement"), LEASE).isEmpty());
        }
    }

    /** 过期不能证明安全退出；失效扫描保留 UNKNOWN，迟到让出不得改写该事实。 */
    @Test
    void testExpiredYieldCannotEraseUnknownOutcome() throws Exception {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            accept(store, SAFE, 1, RecoveryMode.NONE, Duration.ZERO);
            var assignment = start(store, SAFE, "claim", Duration.ofMillis(300));
            expire(store, assignment);
            assertError(SchedulerError.EXECUTION_EXPIRED, () -> store.reportAttempt(yieldReport(assignment)));
            assertEquals(ExecutionAttemptState.EXPIRED, store.findAttempt(assignment.context().attemptId()).state());
            var work = store.findWorkItem(assignment.context().shardRunId());
            assertEquals(JobWorkItemState.UNKNOWN, work.state());
            assertTrue(work.unresolvedExecution());
        }
    }

    /** 更早尝试的未确认风险不会因后续安全让出而消失，取消仍收为 UNKNOWN。 */
    @Test
    void testYieldPreservesEarlierUnconfirmedExecution() {
        HandlerCapability capability = new HandlerCapability("overlap-safe", RecoveryMode.INCLUDING_UNCONFIRMED, true);
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            JobRun run = accept(store, capability, 3, RecoveryMode.INCLUDING_UNCONFIRMED, Duration.ZERO);
            var first = start(store, capability, "first", LEASE);
            store.reportAttempt(new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "待核实"));
            var second = start(store, capability, "second", LEASE);
            store.reportAttempt(yieldReport(second));
            assertEquals(JobWorkItemState.READY, store.findWorkItem(second.context().shardRunId()).state());
            assertTrue(store.findWorkItem(second.context().shardRunId()).unresolvedExecution());
            var third = start(store, capability, "third", LEASE);
            store.requestCancellation(run.runId());
            store.reportAttempt(yieldReport(third));
            var work = store.findWorkItem(third.context().shardRunId());
            assertEquals(JobWorkItemState.UNKNOWN, work.state());
            assertTrue(work.unresolvedExecution());
            assertEquals(ExecutionAttemptState.UNCONFIRMED, store.queryAttempts(work.workItemId(), 0, 10).getFirst().state());
        }
    }

    /** 用关闭后的真实文件还原缺字段旧格式，重开后的声明、运行和回报回执仍保持保守语义。 */
    @Test
    void testOldFileJsonDefaultsToNoYield() throws Exception {
        Path data = directory.resolve("scheduler");
        HandlerCapability original = new HandlerCapability("old-contract", RecoveryMode.NONE);
        ReportExecutionRequest report;
        String runId;
        try (EmbeddedSchedulerStore store = create(data)) {
            runId = accept(store, original, 1, RecoveryMode.NONE, Duration.ZERO).runId();
            var assignment = start(store, original, "first", LEASE);
            report = new ReportExecutionRequest(assignment.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, "完成");
            store.reportAttempt(report);
        }
        try (var connection = DriverManager.getConnection("jdbc:h2:file:" + data.resolve("scheduler") + ";IFEXISTS=TRUE", "sa", "")) {
            JdbcTemplate jdbc = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
            for (String table : List.of("t_tianshu_job", "t_tianshu_run")) {
                jdbc.update("UPDATE " + table + " SET snapshot=REPLACE(snapshot, ',\"safeYield\":false', '')");
            }
            jdbc.update("UPDATE t_tianshu_handler SET capability=REPLACE(capability, ',\"safeYield\":false', '')");
            jdbc.update("UPDATE t_tianshu_request SET receipt=REPLACE(REPLACE(receipt, ',\"safeYield\":false', ''), ',\"yieldRequested\":false', '')");
        }
        try (EmbeddedSchedulerStore store = open(data)) {
            store.declareHandler(KEY.application(), HANDLER, original);
            assertFalse(store.findRun(runId).handlerCapability().safeYield());
            assertFalse(store.findJob(KEY).handlerCapability().safeYield());
            store.reportAttempt(report);
            assertFalse(report.yieldRequested());
            assertEquals(ExecutionAttemptState.SUCCEEDED, store.findAttempt(report.attemptId()).state());
        }
    }

    private static JobRun accept(EmbeddedSchedulerStore store, HandlerCapability capability, int attempts, RecoveryMode recovery, Duration retryDelay) {
        store.declareHandler(KEY.application(), HANDLER, capability);
        ExecutionPolicy policy = new ExecutionPolicy(attempts, recovery, retryDelay, Duration.ofMinutes(2), null);
        var definition = store.createJob(KEY, HANDLER, "2026-11-03", policy, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        return store.acceptShardRun(KEY, definition.version(), "trigger", Instant.EPOCH, null);
    }

    private static ClaimWorkRequest claim(HandlerCapability capability, String request) {
        return new ClaimWorkRequest(KEY.application(), "worker", request, Map.of(HANDLER, capability), 1, true);
    }

    private static ShardExecutionAssignment start(EmbeddedSchedulerStore store, HandlerCapability capability, String request, Duration lease) {
        var assignments = store.claimShards(claim(capability, request), lease);
        assertEquals(1, assignments.size(), "应立即领取同轮剩余工作");
        var assignment = assignments.getFirst();
        store.startAttempt(assignment.context().attemptId(), "worker", "start-" + request);
        return assignment;
    }

    private static ReportExecutionRequest yieldReport(ShardExecutionAssignment assignment) {
        return new ReportExecutionRequest(assignment.context().attemptId(), "worker", ExecutionOutcome.STOPPED, "发布时安全退出", false, true);
    }

    private static void expire(EmbeddedSchedulerStore store, ShardExecutionAssignment assignment) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
        while (!store.expireAttempt(assignment.context().attemptId(), "worker")) {
            assertTrue(System.nanoTime() < deadline, "等待存储授权过期超时");
            TimeUnit.MILLISECONDS.sleep(10);
        }
    }

    private static void assertError(SchedulerError error, Runnable action) {
        assertEquals(error, assertThrows(SchedulerException.class, action::run).getError());
    }

    private static EmbeddedSchedulerStore create(Path path) {
        return EmbeddedSchedulerStore.create(path, MAPPER, new SpringCronScheduleCalculator());
    }

    private static EmbeddedSchedulerStore open(Path path) {
        return EmbeddedSchedulerStore.open(path, MAPPER, new SpringCronScheduleCalculator());
    }
}
