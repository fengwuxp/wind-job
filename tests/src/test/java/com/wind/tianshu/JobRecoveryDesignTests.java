package com.wind.tianshu;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.support.design.H2JobExecutionDesign;
import com.wind.tianshu.support.design.JobExecutionDesign.ExecutionAssignment;
import com.wind.tianshu.support.design.JobExecutionDesign.HandlerBinding;
import com.wind.tianshu.support.design.JobExecutionDesign.HandlerCapability;
import com.wind.tianshu.support.design.JobExecutionDesign.JobRun;
import com.wind.tianshu.support.design.JobExecutionDesign.JobSpec;
import com.wind.tianshu.support.design.JobExecutionDesign.RecoveryPolicy;
import com.wind.tianshu.support.design.JobExecutionDesign.Sharding;
import com.wind.tianshu.support.design.enums.AttemptState;
import com.wind.tianshu.support.design.enums.RecoveryMode;
import com.wind.tianshu.support.design.enums.RunState;
import com.wind.tianshu.support.design.enums.ShardState;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证恢复提供者根据真实执行事实决定后继；测试不指定 READY、BLOCKED 或 UNKNOWN。
 * H2 与可控时间模拟原子存储，业务行证明恢复和正常让出的可观察效果。
 *
 * @author wuxp
 * @since 2026-10-28
 */
@Execution(ExecutionMode.SAME_THREAD)
class JobRecoveryDesignTests extends AbstractJdbcTests {

    private static final JobKey JOB = new JobKey("sample", "recoverable-scan");

    private static final HandlerCapability CAPABILITY = new HandlerCapability("v1", RecoveryMode.INCLUDING_UNCONFIRMED, true);

    private H2JobExecutionDesign scheduler;

    private H2JobExecutionDesign second;

    @BeforeEach
    void prepareRecoveryRows() {
        scheduler = new H2JobExecutionDesign(jdbc, transactionManager, mapper, clock);
        scheduler.declareHandler("sample", "scan", CAPABILITY);
        second = new H2JobExecutionDesign(jdbc, transactionManager, mapper, clock);
        jdbc.execute("DROP TABLE IF EXISTS design_recovery_row");
        jdbc.execute("CREATE TABLE design_recovery_row (id INTEGER PRIMARY KEY, applied_count INTEGER NOT NULL)");
        for (int id = 1; id <= 3; id++) {
            jdbc.update("INSERT INTO design_recovery_row VALUES (?, 0)", id);
        }
    }

    @Test
    void testFailureRetryPreservesIdentityAndWaitsForProviderTime() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        ExecutionAssignment first = claim();
        execute(first, (parameters, execution) -> {
            throw new IllegalStateException("业务暂不可用");
        });

        assertEquals(ShardState.READY, second.shards(run.runId()).getFirst().state());
        assertEquals(NOW.plusSeconds(2), second.shards(run.runId()).getFirst().availableAt());
        assertTrue(second.claim("sample", "worker-b", Map.of("scan", CAPABILITY), 1).isEmpty());
        clock.advance(Duration.ofSeconds(2));
        ExecutionAssignment retry = second.claim("sample", "worker-b", Map.of("scan", CAPABILITY), 1).getFirst();
        execute(retry, successfulWrite());

        assertEquals(first.context().runId(), retry.context().runId());
        assertEquals(first.context().shardRunId(), retry.context().shardRunId());
        assertNotEquals(first.context().attemptId(), retry.context().attemptId());
        assertEquals(2, retry.context().attemptNumber());
        assertEquals(first.parameters(), retry.parameters());
        assertEquals(1, appliedWrites());
        assertEquals(RunState.SUCCEEDED, second.getRun(run.runId()).state());
        assertEquals(List.of(AttemptState.FAILED, AttemptState.SUCCEEDED), attemptStates(run));
    }

    @Test
    void testFailureWithoutRecoveryPermissionDoesNotRepeatBusiness() {
        JobRun run = createRun(RecoveryMode.NONE, 3);
        execute(claim(), failingHandler());

        assertEquals(RunState.FAILED, second.getRun(run.runId()).state());
        assertTrue(second.claim("sample", "worker-b", Map.of("scan", CAPABILITY), 1).isEmpty());
        assertEquals(0, second.shards(run.runId()).getFirst().retries());
    }

    @Test
    void testRetryBudgetExhaustionClosesKnownFailure() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        execute(claim(), failingHandler());
        clock.advance(Duration.ofSeconds(2));
        execute(claim(), failingHandler());

        assertEquals(RunState.FAILED, second.getRun(run.runId()).state());
        assertEquals(1, second.shards(run.runId()).getFirst().retries());
        assertEquals(2, second.attempts(run.runId()).size());
        assertTrue(second.claim("sample", "worker-b", Map.of("scan", CAPABILITY), 1).isEmpty());
    }

    @Test
    void testDefinitionUpdateCannotChangeExistingRecoverySnapshot() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        var definition = second.getJob(JOB);
        second.updateJob(JOB, definition.version(), new JobSpec("scan", "new-input", new Sharding(1, Map.of())));

        execute(claim(), failingHandler());

        assertEquals(ShardState.READY, second.shards(run.runId()).getFirst().state());
        assertEquals(RecoveryMode.AFTER_FAILURE, second.getRun(run.runId()).snapshot().recoveryPolicy().mode());
        assertEquals("original-input", second.getRun(run.runId()).snapshot().parameters());
    }

    @Test
    void testUnconfirmedExecutionBlocksUnsafeRecoveryAndNewRuns() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 3);
        claim();
        clock.advance(Duration.ofSeconds(30));

        assertEquals(1, second.recoverExpired());
        SchedulerException blocked = assertThrows(SchedulerException.class, () -> scheduler.triggerJob(JOB, "new-run", null));

        assertEquals(SchedulerError.STATE_CONFLICT, blocked.getError());
        assertEquals(ShardState.BLOCKED, second.shards(run.runId()).getFirst().state());
        assertEquals(RunState.OPEN, second.getRun(run.runId()).state());
        assertEquals(List.of(AttemptState.EXPIRED), attemptStates(run));
        assertTrue(second.claim("sample", "worker-b", Map.of("scan", CAPABILITY), 1).isEmpty());
    }

    @Test
    void testPolicyUpgradeCannotEraseAnOlderUnsafeExecution() {
        createRun(RecoveryMode.NONE, 0);
        claim();
        clock.advance(Duration.ofSeconds(30));
        second.recoverExpired();
        var definition = scheduler.getJob(JOB);
        RecoveryPolicy upgraded = new RecoveryPolicy(RecoveryMode.INCLUDING_UNCONFIRMED, 2, Duration.ZERO);
        scheduler.updateJob(JOB, definition.version(), new JobSpec("scan", "changed", definition.spec().sharding(), upgraded));

        SchedulerException blocked = assertThrows(SchedulerException.class, () -> second.triggerJob(JOB, "bypass", null));

        assertEquals(SchedulerError.STATE_CONFLICT, blocked.getError());
    }

    @Test
    void testNewRunCannotBypassExpiredExecutionBeforeRecoveryScan() {
        JobRun run = createRun(RecoveryMode.NONE, 0);
        claim();
        clock.advance(Duration.ofSeconds(30));

        SchedulerException blocked = assertThrows(SchedulerException.class, () -> second.triggerJob(JOB, "before-scan", null));

        assertEquals(SchedulerError.STATE_CONFLICT, blocked.getError());
        assertEquals(List.of(AttemptState.ACTIVE), attemptStates(run));
        assertEquals(RunState.OPEN, scheduler.getRun(run.runId()).state());
    }

    @Test
    void testSafeUnknownClosesAutomaticallyAndPreservesHistory() {
        JobRun run = createRun(RecoveryMode.INCLUDING_UNCONFIRMED, 0);
        claim();
        clock.advance(Duration.ofSeconds(30));
        second.recoverExpired();

        JobRun next = scheduler.triggerJob(JOB, "next-scan", null);

        assertEquals(RunState.UNKNOWN, second.getRun(run.runId()).state());
        assertEquals(ShardState.UNKNOWN, second.shards(run.runId()).getFirst().state());
        assertEquals(List.of(AttemptState.EXPIRED), attemptStates(run));
        assertNotEquals(run.runId(), next.runId());
    }

    @Test
    void testLostAcknowledgementRecoversWithBusinessIdempotencyAndRejectsLateReport() {
        JobRun run = createRun(RecoveryMode.INCLUDING_UNCONFIRMED, 1);
        ExecutionAssignment lost = claim();
        jdbc.update("UPDATE design_recovery_row SET applied_count = 1 WHERE id = 1 AND applied_count = 0");
        clock.advance(Duration.ofSeconds(30));
        second.recoverExpired();
        clock.advance(Duration.ofSeconds(2));
        ExecutionAssignment recovered = claim();
        execute(recovered, successfulWrite());

        SchedulerException late = assertThrows(SchedulerException.class, () -> second.report(lost, ExecutionOutcome.SUCCEEDED, null, false));

        assertEquals(SchedulerError.EXECUTION_EXPIRED, late.getError());
        assertEquals(1, appliedWrites());
        assertEquals(lost.context().shardRunId(), recovered.context().shardRunId());
        assertEquals(2, recovered.context().attemptNumber());
        assertEquals(RunState.SUCCEEDED, second.getRun(run.runId()).state());
        assertEquals(List.of(AttemptState.EXPIRED, AttemptState.SUCCEEDED), attemptStates(run));
    }

    @Test
    void testUnknownReportReplayDoesNotSpendBudgetOrPostponeRetry() {
        JobRun run = createRun(RecoveryMode.INCLUDING_UNCONFIRMED, 1);
        ExecutionAssignment assignment = claim();
        scheduler.report(assignment, ExecutionOutcome.UNCONFIRMED, "下游结果未知", false);
        clock.advance(Duration.ofSeconds(1));

        second.report(assignment, ExecutionOutcome.UNCONFIRMED, "下游结果未知", false);
        SchedulerException conflict = assertThrows(SchedulerException.class, () -> second.report(assignment, ExecutionOutcome.FAILED, "已失败", true));

        assertEquals(SchedulerError.REQUEST_CONFLICT, conflict.getError());
        assertEquals(1, scheduler.shards(run.runId()).getFirst().retries());
        assertEquals(NOW.plusSeconds(2), scheduler.shards(run.runId()).getFirst().availableAt());
        assertEquals(List.of(AttemptState.UNCONFIRMED), attemptStates(run));
    }

    @Test
    void testConcurrentRecoveryReservesOneRetry() throws Exception {
        JobRun run = createRun(RecoveryMode.INCLUDING_UNCONFIRMED, 2);
        claim();
        clock.advance(Duration.ofSeconds(30));

        List<Integer> results = race(scheduler::recoverExpired, second::recoverExpired);

        assertEquals(1, results.stream().mapToInt(Integer::intValue).sum());
        assertEquals(1, scheduler.shards(run.runId()).getFirst().retries());
        assertEquals(1, second.attempts(run.runId()).size());
    }

    @Test
    void testLaterFailureDoesNotEraseUnconfirmedHistory() {
        JobRun run = createRun(RecoveryMode.INCLUDING_UNCONFIRMED, 1);
        claim();
        clock.advance(Duration.ofSeconds(30));
        second.recoverExpired();
        clock.advance(Duration.ofSeconds(2));

        execute(claim(), failingHandler());

        assertEquals(RunState.UNKNOWN, second.getRun(run.runId()).state());
        assertEquals(List.of(AttemptState.EXPIRED, AttemptState.FAILED), attemptStates(run));
    }

    @Test
    void testCancellationOfPendingRecoveryRetainsUnknownResult() {
        JobRun run = createRun(RecoveryMode.INCLUDING_UNCONFIRMED, 1);
        claim();
        clock.advance(Duration.ofSeconds(30));
        second.recoverExpired();

        scheduler.cancelRun(run.runId());

        assertEquals(RunState.UNKNOWN, second.getRun(run.runId()).state());
        assertTrue(scheduler.claim("sample", "worker-a", Map.of("scan", CAPABILITY), 1).isEmpty());
        assertEquals(List.of(AttemptState.EXPIRED), attemptStates(run));
    }

    @Test
    void testMultipleGracefulYieldsContinueBusinessWithoutConsumingRetryBudget() {
        JobRun run = createRun(RecoveryMode.NONE, 0);
        String shardId = scheduler.shards(run.runId()).getFirst().shardId();
        for (int turn = 0; turn < 2; turn++) {
            ExecutionAssignment assignment = claim();
            execute(assignment, WindDataflowJobHandlers.streaming(new PendingRows(() -> second.requestYield(assignment))));
        }

        ExecutionAssignment last = claim();
        execute(last, WindDataflowJobHandlers.streaming(new PendingRows(() -> { })));

        assertEquals(3, appliedWrites());
        assertEquals(3, last.context().attemptNumber());
        assertEquals(shardId, last.context().shardRunId());
        assertEquals(0, second.shards(run.runId()).getFirst().retries());
        assertEquals(List.of(AttemptState.YIELDED, AttemptState.YIELDED, AttemptState.SUCCEEDED), attemptStates(run));
        assertEquals(RunState.SUCCEEDED, second.getRun(run.runId()).state());
    }

    @Test
    void testFailureAfterYieldCanStillUseRetryBudget() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        ExecutionAssignment first = claim();
        execute(first, WindDataflowJobHandlers.streaming(new PendingRows(() -> second.requestYield(first))));
        execute(claim(), failingHandler());
        clock.advance(Duration.ofSeconds(2));

        execute(claim(), WindDataflowJobHandlers.streaming(new PendingRows(() -> { })));

        assertEquals(3, appliedWrites());
        assertEquals(1, second.shards(run.runId()).getFirst().retries());
        assertEquals(List.of(AttemptState.YIELDED, AttemptState.FAILED, AttemptState.SUCCEEDED), attemptStates(run));
    }

    @Test
    void testCancellationTakesPrecedenceOverYieldAtAtomicCompletion() {
        JobRun run = createRun(RecoveryMode.NONE, 0);
        ExecutionAssignment assignment = claim();
        execute(assignment, WindDataflowJobHandlers.streaming(new PendingRows(() -> {
            second.requestYield(assignment);
            second.cancelRun(run.runId());
        })));

        assertEquals(1, appliedWrites());
        assertEquals(List.of(AttemptState.CANCELLED), attemptStates(run));
        assertEquals(RunState.CANCELLED, second.getRun(run.runId()).state());
        assertTrue(scheduler.claim("sample", "worker-a", Map.of("scan", CAPABILITY), 1).isEmpty());
    }

    @Test
    void testYieldRequestWithoutAcknowledgementDoesNotAuthorizeContinuation() {
        JobRun run = createRun(RecoveryMode.NONE, 0);
        ExecutionAssignment assignment = claim();
        second.requestYield(assignment);
        clock.advance(Duration.ofSeconds(30));

        scheduler.recoverExpired();

        assertEquals(ShardState.BLOCKED, second.shards(run.runId()).getFirst().state());
        assertEquals(List.of(AttemptState.EXPIRED), attemptStates(run));
        assertTrue(scheduler.claim("sample", "worker-a", Map.of("scan", CAPABILITY), 1).isEmpty());
    }

    @Test
    void testNormalCompletionIsNotReclassifiedAsYield() {
        JobRun run = createRun(RecoveryMode.NONE, 0);
        ExecutionAssignment assignment = claim();

        execute(assignment, (parameters, execution) -> {
            jdbc.update("UPDATE design_recovery_row SET applied_count = 1 WHERE id = 1");
            second.requestYield(assignment);
        });

        assertEquals(RunState.SUCCEEDED, second.getRun(run.runId()).state());
        assertEquals(List.of(AttemptState.SUCCEEDED), attemptStates(run));
        assertEquals(1, appliedWrites());
    }

    @Test
    void testReportRollbackPreservesAttemptAndBudgetForReplay() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        ExecutionAssignment assignment = claim();
        jdbc.execute("ALTER TABLE simulation_record ADD CONSTRAINT reject_retry_ready CHECK (record_kind <> 'design_shard' OR record_value NOT LIKE '%\"state\":\"READY\"%')");
        try {
            assertThrows(RuntimeException.class, () -> scheduler.report(assignment, ExecutionOutcome.FAILED, "失败回报", true));
            assertEquals(List.of(AttemptState.ACTIVE), attemptStates(run));
            assertEquals(0, second.shards(run.runId()).getFirst().retries());
            assertEquals(ShardState.CLAIMED, second.shards(run.runId()).getFirst().state());
        } finally {
            jdbc.execute("ALTER TABLE simulation_record DROP CONSTRAINT reject_retry_ready");
        }

        second.report(assignment, ExecutionOutcome.FAILED, "失败回报", true);

        assertEquals(List.of(AttemptState.FAILED), attemptStates(run));
        assertEquals(1, scheduler.shards(run.runId()).getFirst().retries());
    }

    @Test
    void testCancellationRacingRecoveryCannotLeaveRunnableShard() throws Exception {
        JobRun run = createRun(RecoveryMode.INCLUDING_UNCONFIRMED, 1);
        claim();
        clock.advance(Duration.ofSeconds(30));

        race(scheduler::recoverExpired, () -> {
            second.cancelRun(run.runId());
            return 0;
        });

        assertEquals(RunState.UNKNOWN, scheduler.getRun(run.runId()).state());
        assertEquals(List.of(AttemptState.EXPIRED), attemptStates(run));
        assertTrue(second.claim("sample", "worker-b", Map.of("scan", CAPABILITY), 1).isEmpty());
    }

    @Test
    void testRunWaitsForOtherShardAndPreservesMixedFailure() {
        RecoveryPolicy policy = new RecoveryPolicy(RecoveryMode.NONE, 0, Duration.ZERO);
        scheduler.createJob(JOB, new JobSpec("scan", "input", new Sharding(2, Map.of()), policy));
        JobRun run = scheduler.triggerJob(JOB, "two-shards", null);
        List<ExecutionAssignment> assignments = scheduler.claim("sample", "worker-a", Map.of("scan", CAPABILITY), 2);
        execute(assignments.getFirst(), failingHandler());
        assertEquals(RunState.OPEN, scheduler.getRun(run.runId()).state());

        execute(assignments.getLast(), successfulWrite());

        assertEquals(RunState.FAILED, second.getRun(run.runId()).state());
        assertEquals(1, appliedWrites());
        assertEquals(Set.of(ShardState.FAILED, ShardState.SUCCEEDED), Set.copyOf(second.shards(run.runId()).stream().map(value -> value.state()).toList()));
    }

    @Test
    void testUnknownShardIsNotHiddenByAnotherFailedShard() {
        RecoveryPolicy policy = new RecoveryPolicy(RecoveryMode.INCLUDING_UNCONFIRMED, 0, Duration.ZERO);
        scheduler.createJob(JOB, new JobSpec("scan", "input", new Sharding(2, Map.of()), policy));
        JobRun run = scheduler.triggerJob(JOB, "mixed-result", null);
        List<ExecutionAssignment> assignments = scheduler.claim("sample", "worker-a", Map.of("scan", CAPABILITY), 2);
        execute(assignments.getFirst(), failingHandler());
        clock.advance(Duration.ofSeconds(30));

        second.recoverExpired();

        assertEquals(RunState.UNKNOWN, scheduler.getRun(run.runId()).state());
        assertEquals(Set.of(ShardState.FAILED, ShardState.UNKNOWN), Set.copyOf(second.shards(run.runId()).stream().map(value -> value.state()).toList()));
        assertEquals(Set.of(AttemptState.FAILED, AttemptState.EXPIRED), Set.copyOf(attemptStates(run)));
    }

    private JobRun createRun(RecoveryMode mode, int maxRetries) {
        RecoveryPolicy policy = new RecoveryPolicy(mode, maxRetries, Duration.ofSeconds(2));
        scheduler.createJob(JOB, new JobSpec("scan", "original-input", new Sharding(1, Map.of()), policy));
        return scheduler.triggerJob(JOB, "initial-run", null);
    }

    private ExecutionAssignment claim() {
        return scheduler.claim("sample", "worker-a", Map.of("scan", CAPABILITY), 1).getFirst();
    }

    private void execute(ExecutionAssignment assignment, WindJobHandler<String> handler) {
        scheduler.execute(assignment, new HandlerBinding<>(assignment.handlerKey(), CAPABILITY, Function.identity(), handler));
    }

    private WindJobHandler<String> successfulWrite() {
        return (parameters, execution) -> jdbc.update("UPDATE design_recovery_row SET applied_count = 1 WHERE id = 1 AND applied_count = 0");
    }

    private WindJobHandler<String> failingHandler() {
        return (parameters, execution) -> {
            throw new IllegalStateException("业务未完成");
        };
    }

    private int appliedWrites() {
        return jdbc.queryForObject("SELECT SUM(applied_count) FROM design_recovery_row", Integer.class);
    }

    private List<AttemptState> attemptStates(JobRun run) {
        return second.attempts(run.runId()).stream().map(value -> value.state()).toList();
    }

    private List<Integer> race(Callable<Integer> first, Callable<Integer> other) throws Exception {
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var firstResult = pool.submit(() -> awaitAndCall(first, ready, start));
            var otherResult = pool.submit(() -> awaitAndCall(other, ready, start));
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            return List.of(firstResult.get(10, TimeUnit.SECONDS), otherResult.get(10, TimeUnit.SECONDS));
        }
    }

    private int awaitAndCall(Callable<Integer> operation, CountDownLatch ready, CountDownLatch start) throws Exception {
        ready.countDown();
        if (!start.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("并发测试没有开始");
        }
        return operation.call();
    }

    private class PendingRows implements WindDataflowJobHandler<String, Integer> {

        private final Runnable afterBatch;

        private PendingRows(Runnable afterBatch) {
            this.afterBatch = afterBatch;
        }

        @Override
        public List<Integer> fetch(String parameters, WindJobExecution execution) {
            return jdbc.queryForList("SELECT id FROM design_recovery_row WHERE applied_count = 0 ORDER BY id LIMIT 1", Integer.class);
        }

        @Override
        public void process(String parameters, List<Integer> batch, WindJobExecution execution) {
            for (int id : batch) {
                jdbc.update("UPDATE design_recovery_row SET applied_count = applied_count + 1 WHERE id = ?", id);
            }
            afterBatch.run();
        }
    }
}
