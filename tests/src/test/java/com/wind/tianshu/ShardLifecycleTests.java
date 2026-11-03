package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ShardLifecycleTests extends AbstractJdbcTests {

    @BeforeEach
    void declareHandlers() {
        declareTestHandler("scan");
    }

    @Test
    void testExpiredShardIsRetriedOnceAndRescanDoesNotPostponeIt() {
        var assignment = start(true, 2);
        clock.advance(Duration.ofSeconds(10));
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker"));
        var work = store.findWorkItem(assignment.context().shardRunId());
        assertEquals(JobWorkItemState.READY, work.state());
        assertTrue(work.unresolvedExecution());
        clock.advance(Duration.ofSeconds(1));
        assertFalse(peer.expireAttempt(assignment.context().attemptId(), "worker"));
        assertEquals(work.availableAt(), store.findWorkItem(work.workItemId()).availableAt());
    }

    @Test
    void testExpiredShardWithoutBudgetClosesUnknown() {
        var assignment = start(true, 1);
        clock.advance(Duration.ofSeconds(10));
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker"));
        var work = store.findWorkItem(assignment.context().shardRunId());
        assertEquals(JobWorkItemState.UNKNOWN, work.state());
        assertTrue(work.unresolvedExecution());
    }

    @Test
    void testRenewedLeaseCannotBeReclaimedAtOldExpiry() {
        var assignment = start(true, 2);
        clock.advance(Duration.ofSeconds(5));
        peer.renew(assignment.context().attemptId(), "worker", Duration.ofSeconds(10));
        clock.advance(Duration.ofSeconds(5));
        assertFalse(store.expireAttempt(assignment.context().attemptId(), "worker"));
        assertEquals(JobWorkItemState.CLAIMED, store.findWorkItem(assignment.context().shardRunId()).state());
    }

    @Test
    void testStopWaitingShardAfterCancellation() {
        JobKey key = new JobKey("billing", "stopped");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(2, true, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        var run = store.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        var work = store.queryWorkItems(run.runId(), null, 1).getFirst();
        store.requestCancellation(run.runId());
        assertTrue(peer.stopWorkItem(work.workItemId()));
        assertEquals(JobWorkItemState.CANCELLED, store.findWorkItem(work.workItemId()).state());
        assertFalse(store.stopWorkItem(work.workItemId()));
    }

    @Test
    void testCancellationDoesNotHideUnknownAttempt() {
        var assignment = start(true, 2);
        clock.advance(Duration.ofSeconds(10));
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker"));
        store.requestCancellation(assignment.context().runId());
        assertTrue(store.stopWorkItem(assignment.context().shardRunId()));
        var work = store.findWorkItem(assignment.context().shardRunId());
        assertEquals(JobWorkItemState.UNKNOWN, work.state());
        assertTrue(work.unresolvedExecution());
    }

    @Test
    void testRunDeadlineAtExpiryPreventsRetry() {
        JobKey key = new JobKey("billing", "deadline");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(2, true, Duration.ZERO, Duration.ofMinutes(1), Duration.ofSeconds(10)),
                JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        store.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        var assignment = store.claimShards(new ClaimWorkRequest("billing", "worker", "first", testHandler("scan"), 1), Duration.ofSeconds(10)).getFirst();
        clock.advance(Duration.ofSeconds(10));
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker"));
        assertEquals(JobWorkItemState.UNKNOWN, store.findWorkItem(assignment.context().shardRunId()).state());
    }

    /** 兼容回收仍原子核对版本及后继，拒绝后正式入口可按当前事实回收。 */
    @Test
    @SuppressWarnings("deprecation")
    void testLegacyExpiryChecksVersionsAndCannotOverrideSafeRecoveryDecision() {
        var assignment = start(true, 2);
        clock.advance(Duration.ofSeconds(10));
        var work = store.findWorkItem(assignment.context().shardRunId());
        var run = store.findRun(assignment.context().runId());
        assertFalse(store.expireAttempt(assignment.context().attemptId(), "worker", run.version() + 1, work.version(), JobWorkItemState.READY));
        assertFalse(store.expireAttempt(assignment.context().attemptId(), "worker", run.version(), work.version() + 1, JobWorkItemState.READY));
        assertEquals(work, store.findWorkItem(work.workItemId()));
        assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(assignment.context().attemptId()).state());
        var failure = assertThrows(SchedulerException.class,
                () -> store.expireAttempt(assignment.context().attemptId(), "worker", run.version(), work.version(), JobWorkItemState.BLOCKED));
        assertEquals(SchedulerError.STATE_CONFLICT, failure.getError());
        assertTrue(peer.expireAttempt(assignment.context().attemptId(), "worker"));
        assertEquals(JobWorkItemState.READY, store.findWorkItem(work.workItemId()).state());
    }

    @Test
    void testConcurrentExpiryOnlyCommitsOnce() throws Exception {
        var assignment = start(true, 2);
        clock.advance(Duration.ofSeconds(10));
        var ready = new CountDownLatch(2);
        var start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> { ready.countDown(); start.await(); return store.expireAttempt(assignment.context().attemptId(), "worker"); });
            var second = pool.submit(() -> { ready.countDown(); start.await(); return peer.expireAttempt(assignment.context().attemptId(), "worker"); });
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            assertTrue(first.get(10, TimeUnit.SECONDS) ^ second.get(10, TimeUnit.SECONDS));
        }
        assertEquals(1, store.queryAttempts(assignment.context().shardRunId(), 0, 10).size());
        assertEquals(JobWorkItemState.READY, store.findWorkItem(assignment.context().shardRunId()).state());
    }

    @Test
    void testExpiryFailureRollsBackAttemptAndWork() {
        var assignment = start(true, 2);
        clock.advance(Duration.ofSeconds(10));
        jdbc.execute("ALTER TABLE simulation_record ADD CONSTRAINT reject_expired CHECK (record_kind <> 'attempt' OR record_value NOT LIKE '%EXPIRED%')");
        try {
            assertThrows(RuntimeException.class, () -> store.expireAttempt(assignment.context().attemptId(), "worker"));
            assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(assignment.context().attemptId()).state());
            assertEquals(JobWorkItemState.CLAIMED, store.findWorkItem(assignment.context().shardRunId()).state());
        } finally {
            jdbc.execute("ALTER TABLE simulation_record DROP CONSTRAINT reject_expired");
        }
        assertTrue(peer.expireAttempt(assignment.context().attemptId(), "worker"));
    }

    @Test
    void testWorkUpdateFailureRollsBackAlreadyUpdatedAttempt() {
        var assignment = start(true, 2);
        clock.advance(Duration.ofSeconds(10));
        jdbc.execute("ALTER TABLE simulation_record ADD CONSTRAINT reject_ready_work CHECK (record_kind <> 'work' OR record_value NOT LIKE '%\"state\":\"READY\"%')");
        try {
            assertThrows(RuntimeException.class, () -> store.expireAttempt(assignment.context().attemptId(), "worker"));
            assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(assignment.context().attemptId()).state());
            assertEquals(JobWorkItemState.CLAIMED, store.findWorkItem(assignment.context().shardRunId()).state());
        } finally {
            jdbc.execute("ALTER TABLE simulation_record DROP CONSTRAINT reject_ready_work");
        }
        assertTrue(peer.expireAttempt(assignment.context().attemptId(), "worker"));
        assertEquals(ExecutionAttemptState.EXPIRED, store.findAttempt(assignment.context().attemptId()).state());
    }

    /** 旧入口保留版本条件及未停止时抛错；正式扫描仅在当前已有停止事实时推进。 */
    @Test
    @SuppressWarnings("deprecation")
    void testLegacyStopConditionsAndCurrentDeadlineDecision() {
        JobKey key = new JobKey("billing", "waiting-deadline");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(2, true, Duration.ZERO, Duration.ofMinutes(1), Duration.ofSeconds(10)),
                JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        var run = store.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        var work = store.queryWorkItems(run.runId(), null, 1).getFirst();
        assertFalse(store.stopWorkItem(work.workItemId()));
        assertFalse(store.stopWorkItem(work.workItemId(), run.version() + 1, work.version(), JobWorkItemState.FAILED));
        assertFalse(store.stopWorkItem(work.workItemId(), run.version(), work.version() + 1, JobWorkItemState.FAILED));
        assertEquals(work, store.findWorkItem(work.workItemId()));
        assertEquals(SchedulerError.STATE_CONFLICT,
                assertThrows(SchedulerException.class, () -> store.stopWorkItem(work.workItemId(), run.version(), work.version(), JobWorkItemState.FAILED)).getError());
        clock.advance(Duration.ofSeconds(10));
        assertTrue(peer.stopWorkItem(work.workItemId()));
        assertEquals(JobWorkItemState.FAILED, store.findWorkItem(work.workItemId()).state());
        assertTrue(store.queryAttempts(work.workItemId(), 0, 10).isEmpty());
    }

    @Test
    void testStopDoesNotHandleClaimedWork() {
        var assignment = start(true, 2);
        store.requestCancellation(assignment.context().runId());
        assertFalse(peer.stopWorkItem(assignment.context().shardRunId()));
        assertEquals(JobWorkItemState.CLAIMED, store.findWorkItem(assignment.context().shardRunId()).state());
        assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(assignment.context().attemptId()).state());
    }

    private ShardExecutionAssignment start(boolean safe, int maxAttempts) {
        JobKey key = new JobKey("billing", "lifecycle");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(maxAttempts, safe, Duration.ofSeconds(2), Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        store.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        return store.claimShards(new ClaimWorkRequest("billing", "worker", "first", testHandler("scan"), 1), Duration.ofSeconds(10)).getFirst();
    }
}
