package com.wind.tianshu;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ShardStartReleaseTests extends AbstractJdbcTests {

    private static final JobKey JOB = new JobKey("billing", "start-gated");

    private static final HandlerCapability CAPABILITY = new HandlerCapability("v1", RecoveryMode.NONE);

    @BeforeEach
    void prepareJob() {
        store.declareHandler(JOB.application(), "scan", CAPABILITY);
        var policy = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null);
        var definition = store.createJob(JOB, "scan", "input", policy, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        store.acceptShardRun(JOB, definition.version(), "trigger", NOW, null);
    }

    @Test
    void testUnstartedReleaseDoesNotConsumeAttemptBudget() {
        var first = claim("first", true);
        assertEquals(ExecutionAttemptState.GRANTED, store.findAttempt(first.context().attemptId()).state());
        store.releaseNotStarted(first.context().attemptId(), "worker", "release", "不兼容");
        peer.releaseNotStarted(first.context().attemptId(), "worker", "release", "不兼容");
        assertEquals(ExecutionAttemptState.REJECTED, store.findAttempt(first.context().attemptId()).state());
        assertEquals(JobWorkItemState.READY, store.findWorkItem(first.context().shardRunId()).state());
        var second = claim("second", true);
        assertEquals(first.context().shardRunId(), second.context().shardRunId());
        assertEquals(2, second.context().attemptNumber());
        store.startAttempt(second.context().attemptId(), "worker", "start");
        peer.startAttempt(second.context().attemptId(), "worker", "start");
        assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class,
                () -> peer.startAttempt(second.context().attemptId(), "worker", "different-start")).getError());
        store.reportAttempt(new ReportExecutionRequest(second.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null));
        assertEquals(JobWorkItemState.SUCCEEDED, store.findWorkItem(second.context().shardRunId()).state());
    }

    /** 开始许可前失联，旧授权回收后让已等待的同处理器任务先领取，原片保留尝试预算。 */
    @Test
    void testExpiredGrantYieldsToWaitingJobWithSameHandler() {
        JobKey other = new JobKey(JOB.application(), "waiting");
        var definition = store.createJob(other, "scan", "other", store.findJob(JOB).executionPolicy(),
                JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        store.acceptShardRun(other, definition.version(), "other", NOW, null);
        var original = claim("original", true);
        clock.advance(Duration.ofSeconds(10));
        assertTrue(peer.expireAttempt(original.context().attemptId(), "worker"));
        var waiting = claim("waiting", true);
        assertNotEquals(original.context().jobKey(), waiting.context().jobKey());
        var recovered = claim("recovered", true);
        assertEquals(original.context().shardRunId(), recovered.context().shardRunId());
        assertEquals(2, recovered.context().attemptNumber());
    }

    @Test
    void testStartAndReleaseAreMutuallyExclusive() throws Exception {
        var assignment = claim("claim", true);
        var ready = new CountDownLatch(2);
        var start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var starting = pool.submit(() -> { ready.countDown(); start.await(); return tryStart(assignment.context().attemptId()); });
            var releasing = pool.submit(() -> { ready.countDown(); start.await(); return tryRelease(assignment.context().attemptId()); });
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            assertTrue(starting.get(10, TimeUnit.SECONDS) ^ releasing.get(10, TimeUnit.SECONDS));
        }
    }

    @Test
    void testLegacyAuthorizationCannotBeReleasedAsNotStarted() {
        var assignment = claim("legacy", false);
        assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(assignment.context().attemptId()).state());
        assertThrows(SchedulerException.class,
                () -> store.releaseNotStarted(assignment.context().attemptId(), "worker", "release", "未开始"));
    }

    @Test
    void testReleaseAfterCancellationPreservesCancellation() {
        var assignment = claim("claim", true);
        store.requestCancellation(assignment.context().runId());
        store.releaseNotStarted(assignment.context().attemptId(), "worker", "release", "未开始");
        assertEquals(JobWorkItemState.CANCELLED, store.findWorkItem(assignment.context().shardRunId()).state());
    }

    @Test
    void testStartAndExpiryRacePreservesOutcome() throws Exception {
        var assignment = claim("race", true);
        var ready = new CountDownLatch(2);
        var gate = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var starting = pool.submit(() -> { ready.countDown(); gate.await(); return tryStart(assignment.context().attemptId()); });
            var expiring = pool.submit(() -> {
                ready.countDown();
                gate.await();
                clock.advance(Duration.ofSeconds(10));
                return peer.expireAttempt(assignment.context().attemptId(), "worker");
            });
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            gate.countDown();
            boolean accepted = starting.get(10, TimeUnit.SECONDS);
            assertTrue(expiring.get(10, TimeUnit.SECONDS));
            var work = store.findWorkItem(assignment.context().shardRunId());
            if (accepted) {
                assertEquals(ExecutionAttemptState.EXPIRED, store.findAttempt(assignment.context().attemptId()).state());
                assertTrue(work.unresolvedExecution());
            } else {
                assertEquals(ExecutionAttemptState.REJECTED, store.findAttempt(assignment.context().attemptId()).state());
                assertFalse(work.unresolvedExecution());
                assertEquals(JobWorkItemState.READY, work.state());
            }
        }
    }

    @Test
    void testReleaseReplayAndExpiredGrantCannotBeReused() {
        var first = claim("first", true);
        store.releaseNotStarted(first.context().attemptId(), "worker", "release", "未开始");
        peer.releaseNotStarted(first.context().attemptId(), "worker", "release", "未开始");
        assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class,
                () -> peer.releaseNotStarted(first.context().attemptId(), "worker", "release", "其他原因")).getError());
        assertThrows(SchedulerException.class, () -> peer.startAttempt(first.context().attemptId(), "worker", "late-start"));
        assertEquals(SchedulerError.EXECUTION_EXPIRED, assertThrows(SchedulerException.class, () -> claim("first", true)).getError());
        var second = claim("second", true);
        clock.advance(Duration.ofSeconds(10));
        assertEquals(SchedulerError.EXECUTION_EXPIRED, assertThrows(SchedulerException.class,
                () -> store.releaseNotStarted(second.context().attemptId(), "worker", "release", "未开始")).getError());
        assertTrue(store.expireAttempt(second.context().attemptId(), "worker"));
        assertEquals(ExecutionAttemptState.REJECTED, store.findAttempt(second.context().attemptId()).state());
        assertEquals(3, claim("third", true).context().attemptNumber());
    }

    @Test
    void testLegacyActiveExpiryRemainsUnknown() {
        var assignment = claim("legacy", false);
        clock.advance(Duration.ofSeconds(10));
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker"));
        assertEquals(ExecutionAttemptState.EXPIRED, store.findAttempt(assignment.context().attemptId()).state());
        var work = store.findWorkItem(assignment.context().shardRunId());
        assertEquals(JobWorkItemState.UNKNOWN, work.state());
        assertTrue(work.unresolvedExecution());
    }

    @Test
    void testReleaseDoesNotClearEarlierUnknownExecution() {
        var capability = new HandlerCapability("safe-v1", RecoveryMode.INCLUDING_UNCONFIRMED);
        JobKey key = new JobKey("billing", "earlier-unknown");
        store.declareHandler("billing", "safe", capability);
        var policy = new ExecutionPolicy(2, RecoveryMode.INCLUDING_UNCONFIRMED, Duration.ZERO, Duration.ofMinutes(1), null);
        var definition = store.createJob(key, "safe", "input", policy, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        var run = store.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        var firstRequest = new ClaimWorkRequest("billing", "worker", "safe-first", Map.of("safe", capability), 1, true);
        var first = store.claimShards(firstRequest, Duration.ofSeconds(10)).getFirst();
        store.startAttempt(first.context().attemptId(), "worker", "first-start");
        clock.advance(Duration.ofSeconds(10));
        assertTrue(store.expireAttempt(first.context().attemptId(), "worker"));
        var nextRequest = new ClaimWorkRequest("billing", "worker", "safe-second", Map.of("safe", capability), 1, true);
        var second = store.claimShards(nextRequest, Duration.ofSeconds(10)).getFirst();
        store.releaseNotStarted(second.context().attemptId(), "worker", "release", "不兼容");
        var work = store.findWorkItem(second.context().shardRunId());
        assertTrue(work.unresolvedExecution());
        assertEquals(JobWorkItemState.READY, work.state());
        assertEquals(run.runId(), second.context().runId());
    }

    private ShardExecutionAssignment claim(String id, boolean gated) {
        var request = new ClaimWorkRequest("billing", "worker", id, Map.of("scan", CAPABILITY), 1, gated);
        return store.claimShards(request, Duration.ofSeconds(10)).getFirst();
    }

    private boolean tryStart(String attemptId) {
        try {
            store.startAttempt(attemptId, "worker", "start");
            return true;
        } catch (SchedulerException expected) {
            assertTrue(expected.getError() == SchedulerError.STATE_CONFLICT || expected.getError() == SchedulerError.EXECUTION_EXPIRED);
            return false;
        }
    }

    private boolean tryRelease(String attemptId) {
        try {
            peer.releaseNotStarted(attemptId, "worker", "release", "未开始");
            return true;
        } catch (SchedulerException expected) {
            assertTrue(expected.getError() == SchedulerError.STATE_CONFLICT || expected.getError() == SchedulerError.EXECUTION_EXPIRED);
            return false;
        }
    }
}
