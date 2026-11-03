package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;

import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ShardReportTests extends AbstractJdbcTests {

    @BeforeEach
    void declareHandlers() {
        declareTestHandler("scan");
    }

    @Test
    void testRetryableFailureIsRetriedAndReportReplayCannotChangeClassification() {
        var first = start(true, 2);
        var report = new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.FAILED, "failure", true);

        store.reportAttempt(report);
        peer.reportAttempt(report);

        assertEquals(JobWorkItemState.READY, store.findWorkItem(first.context().shardRunId()).state());
        var conflict = new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.FAILED, "failure", false);
        assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class, () -> peer.reportAttempt(conflict)).getError());
        var second = store.claimShards(new ClaimWorkRequest("billing", "worker", "second", testHandler("scan"), 1), Duration.ofSeconds(10)).getFirst();
        assertEquals(first.context().shardRunId(), second.context().shardRunId());
        assertEquals(2, second.context().attemptNumber());
    }

    @Test
    void testNonRetryableFailureFinishesEvenWhenPolicyAllowsRetry() {
        var first = start(true, 2);
        store.reportAttempt(new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.FAILED, "invalid"));
        assertEquals(JobWorkItemState.FAILED, store.findWorkItem(first.context().shardRunId()).state());
    }

    @Test
    void testUnknownAndCancelledExecutionPreserveRisk() {
        var first = start(false, 1);
        store.requestCancellation(first.context().runId());
        store.reportAttempt(new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "unknown"));
        var work = store.findWorkItem(first.context().shardRunId());
        assertEquals(JobWorkItemState.UNKNOWN, work.state());
        assertTrue(work.unresolvedExecution());
    }

    /** 兼容入口必须先重放已接受事实，即使旧版本和后继断言已经失效。 */
    @Test
    @SuppressWarnings("deprecation")
    void testLegacyReportReplayPreservesSuccessAfterCancellation() {
        var first = start(false, 1);
        var oldWork = store.findWorkItem(first.context().shardRunId());
        var run = store.findRun(first.context().runId());
        var report = new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, "done");
        store.requestCancellation(run.runId());
        store.reportAttempt(report);
        assertEquals(JobWorkItemState.SUCCEEDED, store.findWorkItem(oldWork.workItemId()).state());
        assertTrue(peer.completeAttempt(report, run.version(), oldWork.version(), JobWorkItemState.CANCELLED));
    }

    @Test
    void testExpiredAuthorityCannotReportAndUnrequestedStopIsRejected() {
        var first = start(true, 2);
        var stopped = new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.STOPPED, "stopped");
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class, () -> store.reportAttempt(stopped)).getError());
        clock.advance(Duration.ofSeconds(10));
        var success = new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, "done");
        assertEquals(SchedulerError.EXECUTION_EXPIRED, assertThrows(SchedulerException.class, () -> peer.reportAttempt(success)).getError());
        assertEquals(JobWorkItemState.CLAIMED, store.findWorkItem(first.context().shardRunId()).state());
    }

    @Test
    void testAttemptBudgetPreventsRetryEvenWhenFailureIsRetryable() {
        var first = start(true, 1);
        store.reportAttempt(new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.FAILED, "failure", true));
        assertEquals(JobWorkItemState.FAILED, store.findWorkItem(first.context().shardRunId()).state());
    }

    /** 旧入口的后继参数只作断言，不能把不可重试失败强制改成等待重试。 */
    @Test
    @SuppressWarnings("deprecation")
    void testLegacyEntrypointCannotOverrideNonRetryableFailure() {
        var first = start(true, 2);
        var work = store.findWorkItem(first.context().shardRunId());
        var run = store.findRun(first.context().runId());
        var report = new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.FAILED, "invalid");
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> store.completeAttempt(report, run.version(), work.version(), JobWorkItemState.READY)).getError());
        store.reportAttempt(report);
        assertEquals(JobWorkItemState.FAILED, store.findWorkItem(work.workItemId()).state());
    }

    @Test
    void testKnownFailureDoesNotEraseEarlierUnknownExecution() {
        var first = start(true, 2);
        clock.advance(Duration.ofSeconds(10));
        var work = store.findWorkItem(first.context().shardRunId());
        assertTrue(store.expireAttempt(first.context().attemptId(), "worker"));
        assertEquals(JobWorkItemState.READY, store.findWorkItem(work.workItemId()).state());
        var second = peer.claimShards(new ClaimWorkRequest("billing", "worker", "retry", testHandler("scan"), 1), Duration.ofSeconds(10)).getFirst();
        store.reportAttempt(new ReportExecutionRequest(second.context().attemptId(), "worker", ExecutionOutcome.FAILED, "failure"));
        var after = store.findWorkItem(work.workItemId());
        assertEquals(JobWorkItemState.UNKNOWN, after.state());
        assertTrue(after.unresolvedExecution());
        assertEquals(2, store.queryAttempts(work.workItemId(), 0, 10).size());
    }

    private ShardExecutionAssignment start(boolean safe, int maxAttempts) {
        JobKey key = new JobKey("billing", "report");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(maxAttempts, safe, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        store.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        return store.claimShards(new ClaimWorkRequest("billing", "worker", "first", testHandler("scan"), 1), Duration.ofSeconds(10)).getFirst();
    }
}
