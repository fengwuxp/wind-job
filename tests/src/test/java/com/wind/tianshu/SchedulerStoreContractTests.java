package com.wind.tianshu;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.AcceptJobRunRequest;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import com.wind.tianshu.spi.model.JobWorkInput;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 通过注入的 SchedulerStore 验证持久化执行契约；H2 是测试模拟存储，未接入真实 Worker 或生产适配器。
 * 并发场景使用两个实例和不同 JDBC 事务；时间由共同测试时钟控制，不依赖 sleep。
 *
 * @author wuxp
 * @since 2026-10-13
 */
@Execution(ExecutionMode.SAME_THREAD)
class SchedulerStoreContractTests extends AbstractJdbcTests {

    @BeforeEach
    void declareHandlers() {
        declareTestHandler("daily-report");
    }

    private static final JobKey JOB = new JobKey("billing", "daily-report");

    private static final Duration LEASE = Duration.ofSeconds(10);

    @Test
    void testCreateJobIsIdempotentWithoutOverwritingDefinition() {
        JobDefinition definition = seed(2, true, null);

        JobDefinition repeated = peer.createJob(JOB, definition.handlerKey(), definition.parameters(),
                definition.executionPolicy(), definition.state());

        assertEquals(definition, repeated);
        assertEquals(1L, repeated.version());
        assertEquals(1, count("job"));
    }

    @Test
    void testCreateJobRejectsDifferentContentAndKeepsExistingDefinition() {
        JobDefinition definition = seed(2, true, null);

        SchedulerException error = assertThrows(SchedulerException.class,
                () -> peer.createJob(JOB, "another-handler", "other-input", definition.executionPolicy(), JobDefinitionState.ENABLED));

        assertEquals(SchedulerError.REQUEST_CONFLICT, error.getError());
        assertEquals(definition, store.findJob(JOB));
        assertEquals(1, count("job"));
    }

    @Test
    void testConcurrentRegistrationCreatesOneDefinition() throws Exception {
        ExecutionPolicy policy = new ExecutionPolicy(2, true, Duration.ofSeconds(2), Duration.ofSeconds(45), null);

        List<JobDefinition> definitions = race(() -> store.createJob(JOB, "daily-report", "input", policy, JobDefinitionState.PAUSED),
                () -> peer.createJob(JOB, "daily-report", "input", policy, JobDefinitionState.PAUSED));

        assertEquals(definitions.getFirst(), definitions.getLast());
        assertEquals(JobDefinitionState.PAUSED, definitions.getFirst().state());
        assertEquals(1, count("job"));
    }

    @Test
    void testCreateJobCannotBypassRetirement() {
        JobDefinition definition = seed(2, true, null);
        JobDefinition retired = store.changeJobState(JOB, definition.version(), JobDefinitionState.RETIRED);

        SchedulerException error = assertThrows(SchedulerException.class, () -> seed(2, true, null));

        assertEquals(SchedulerError.REQUEST_CONFLICT, error.getError());
        assertEquals(retired, store.findJob(JOB));
    }

    @Test
    void testRepeatedRegistrationDoesNotResetStoredVersion() {
        JobDefinition definition = seed(2, true, null);
        JobDefinition paused = store.changeJobState(JOB, definition.version(), JobDefinitionState.PAUSED);
        JobDefinition resumed = store.changeJobState(JOB, paused.version(), JobDefinitionState.ENABLED);

        JobDefinition repeated = seed(2, true, null);

        assertEquals(resumed, repeated);
        assertEquals(3L, repeated.version());
        assertEquals(1, count("job"));
    }

    @Test
    void testSecondAdapterReadsCommittedRunAndInputs() {
        JobDefinition definition = seed(2, true, null);
        JobRun run = accept(definition, "manual:one", "range-a", "range-b");

        assertEquals(definition, peer.findJob(JOB));
        assertEquals(run, peer.findRun(run.runId()));
        assertEquals(2, peer.queryWorkItems(run.runId(), null, 10).size());
        assertEquals(Set.of("range-a", "range-b"), peer.queryWorkItems(run.runId(), null, 10).stream().map(JobWorkItem::workKey).collect(Collectors.toSet()));
    }

    @Test
    void testTriggerReplayReturnsOriginalRunAfterDefinitionChanges() {
        JobDefinition definition = seed(2, true, null);
        JobRun first = accept(definition, "manual:one", "range-a");
        JobDefinition paused = store.changeJobState(JOB, definition.version(), JobDefinitionState.PAUSED);

        JobRun replay = accept(paused, "manual:one", "recomputed-range");

        assertEquals(first, replay);
        assertEquals(1, count("run"));
        assertEquals("range-a", store.queryWorkItems(first.runId(), null, 10).getFirst().workKey());
    }

    @Test
    void testConcurrentSameTriggerCreatesOneRun() throws Exception {
        JobDefinition definition = seed(2, true, null);
        AcceptJobRunRequest request = request(definition, "manual:one", "range-a", "range-b");

        List<JobRun> results = race(() -> store.acceptRun(request), () -> peer.acceptRun(request));

        assertEquals(results.getFirst().runId(), results.getLast().runId());
        assertEquals(1, count("run"));
        assertEquals(2, count("work"));
    }

    @Test
    void testConcurrentWorkersCannotClaimSameWork() throws Exception {
        JobRun run = accept(seed(2, true, null), "manual:one", "range-a");

        List<List<ExecutionAssignment>> results = race(() -> store.claim(claim("worker-a", "claim-a"), LEASE),
                () -> peer.claim(claim("worker-b", "claim-b"), LEASE));

        assertEquals(1, results.stream().mapToInt(List::size).sum());
        JobWorkItem work = store.queryWorkItems(run.runId(), null, 10).getFirst();
        assertEquals(JobWorkItemState.CLAIMED, work.state());
        assertEquals(1, store.queryAttempts(work.workItemId(), 0, 10).size());
        assertEquals(work.currentAttemptId(), store.queryAttempts(work.workItemId(), 0, 10).getFirst().attemptId());
    }

    @Test
    void testClaimReplayDoesNotAllocateOrExtendLease() {
        accept(seed(2, true, null), "manual:one", "range-a", "range-b");
        ClaimWorkRequest request = claim("worker-a", "claim-a");
        List<ExecutionAssignment> first = store.claim(request, LEASE);
        clock.advance(Duration.ofSeconds(2));

        assertEquals(first, peer.claim(request, Duration.ofMinutes(1)));
        assertEquals(1, count("attempt"));
        assertEquals(NOW.plusSeconds(10), first.getFirst().leaseExpiresAt());
    }

    @Test
    void testConflictingClaimRequestIsRejected() {
        accept(seed(2, true, null), "manual:one", "range-a", "range-b");
        store.claim(claim("worker-a", "claim-a"), LEASE);
        ClaimWorkRequest conflict = new ClaimWorkRequest("billing", "worker-a", "claim-a", testHandler("daily-report"), 2);

        SchedulerException error = assertThrows(SchedulerException.class, () -> peer.claim(conflict, LEASE));

        assertEquals(SchedulerError.REQUEST_CONFLICT, error.getError());
        assertEquals(1, count("attempt"));
    }

    @Test
    void testEmptyPollingDoesNotPersistReceiptAndCanFindNewWork() {
        ClaimWorkRequest request = claim("worker-a", "claim-empty");
        assertTrue(store.claim(request, LEASE).isEmpty());
        assertEquals(0, count("claim"));
        accept(seed(2, true, null), "manual:one", "range-a");

        assertEquals(1, peer.claim(request, LEASE).size());
        assertEquals(1, count("claim"));
    }

    @Test
    void testCapabilityAndApplicationScopeFilterClaims() {
        JobRun run = accept(seed(2, true, null), "manual:one", "range-a");

        assertTrue(store.claim(new ClaimWorkRequest("other-app", "worker-a", "foreign", testHandler("daily-report"), 1), LEASE).isEmpty());
        assertTrue(store.claim(new ClaimWorkRequest("billing", "worker-a", "unsupported", Set.of("other-handler"), 1), LEASE).isEmpty());
        assertEquals(JobWorkItemState.READY, store.queryWorkItems(run.runId(), null, 1).getFirst().state());
        assertEquals(0, count("attempt"));
    }

    @Test
    void testRenewalPreventsReclaimBasedOnOldExpiry() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        clock.advance(Duration.ofSeconds(5));
        LeaseRenewal renewal = store.renew(assignment.context().attemptId(), "worker-a", Duration.ofSeconds(20));
        clock.advance(Duration.ofSeconds(5));

        assertFalse(peer.expireAttempt(assignment.context().attemptId(), "worker-a"));
        assertEquals(NOW.plusSeconds(25), renewal.leaseExpiresAt());
        assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(assignment.context().attemptId()).state());
    }

    @Test
    void testRenewalDoesNotExtendAttemptDeadlineOrReviveExpiredLease() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        clock.advance(Duration.ofSeconds(5));

        assertEquals(assignment.deadlineAt(), store.renew(assignment.context().attemptId(), "worker-a", Duration.ofHours(1)).leaseExpiresAt());
        clock.set(assignment.deadlineAt());
        SchedulerException error = assertThrows(SchedulerException.class, () -> peer.renew(assignment.context().attemptId(), "worker-a", LEASE));
        assertEquals(SchedulerError.EXECUTION_EXPIRED, error.getError());
    }

    @Test
    void testFailedWorkWaitsThenRetriesWithStableIdentity() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment first = oneClaim("worker-a", "claim-a");
        report(first, "worker-a", ExecutionOutcome.FAILED, true);
        assertEquals(JobWorkItemState.READY, work(first).state());
        assertTrue(peer.claim(claim("worker-b", "too-early"), LEASE).isEmpty());
        clock.advance(Duration.ofSeconds(2));

        ExecutionAssignment retry = peer.claim(claim("worker-b", "retry"), LEASE).getFirst();

        assertEquals(first.context().workItemId(), retry.context().workItemId());
        assertNotEquals(first.context().attemptId(), retry.context().attemptId());
        assertEquals(2, retry.context().attemptNumber());
        assertEquals(ExecutionAttemptState.FAILED, store.findAttempt(first.context().attemptId()).state());
    }

    @Test
    void testRetryDelayStartsAtSubmissionAfterDecisionTimeAdvances() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        clock.advance(Duration.ofMillis(1));

        report(assignment, "worker-a", ExecutionOutcome.FAILED, true);
        assertEquals(JobWorkItemState.READY, work(assignment).state());
        assertEquals(clock.instant().plusSeconds(2), work(assignment).availableAt());
        assertEquals(ExecutionAttemptState.FAILED, store.findAttempt(assignment.context().attemptId()).state());
    }

    @Test
    void testRecoveryDelayStartsAtExpirySubmission() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        clock.advance(LEASE.plusMillis(1));

        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.READY, work(assignment).state());

        Instant recordedAt = store.findAttempt(assignment.context().attemptId()).finishedAt();
        assertEquals(clock.instant(), recordedAt);
        assertEquals(recordedAt.plusSeconds(2), work(assignment).availableAt());
        assertTrue(work(assignment).unresolvedExecution());
    }

    @Test
    void testAnotherWorkerCannotRenewOrReportAttempt() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");

        SchedulerException renewError = assertThrows(SchedulerException.class,
                () -> peer.renew(assignment.context().attemptId(), "worker-b", LEASE));
        SchedulerException reportError = assertThrows(SchedulerException.class,
                () -> report(assignment, "worker-b", ExecutionOutcome.SUCCEEDED, false));

        assertEquals(SchedulerError.EXECUTION_EXPIRED, renewError.getError());
        assertEquals(SchedulerError.EXECUTION_EXPIRED, reportError.getError());
        assertEquals(assignment.context().attemptId(), work(assignment).currentAttemptId());
        assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(assignment.context().attemptId()).state());
    }

    @Test
    void testRecoveryChecksRecordedOwnerAfterTokenRemoval() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        clock.advance(LEASE);

        assertFalse(store.expireAttempt(assignment.context().attemptId(), "worker-b"));
        assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(assignment.context().attemptId()).state());
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.READY, work(assignment).state());
        assertEquals(ExecutionAttemptState.EXPIRED, store.findAttempt(assignment.context().attemptId()).state());
    }

    @Test
    void testSuccessfulWorkIsNotReclaimedDuringRecovery() {
        JobRun run = accept(seed(2, true, null), "manual:one", "range-a", "range-b");
        List<ExecutionAssignment> batch = store.claim(new ClaimWorkRequest("billing", "worker-a", "batch", testHandler("daily-report"), 2), LEASE);
        ExecutionAssignment success = batch.getFirst();
        ExecutionAssignment lost = batch.getLast();
        report(success, "worker-a", ExecutionOutcome.SUCCEEDED, false);
        assertEquals(JobWorkItemState.SUCCEEDED, work(success).state());
        assertFalse(store.closeRun(run.runId(), run.version()));
        clock.advance(LEASE);
        assertTrue(store.expireAttempt(lost.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.READY, work(lost).state());
        clock.advance(Duration.ofSeconds(2));

        List<ExecutionAssignment> recovered = peer.claim(new ClaimWorkRequest("billing", "worker-b", "recovery", testHandler("daily-report"), 2), LEASE);

        assertEquals(1, recovered.size());
        assertEquals(lost.context().workItemId(), recovered.getFirst().context().workItemId());
        assertEquals(JobWorkItemState.SUCCEEDED, work(success).state());
        assertEquals(1, store.queryAttempts(success.context().workItemId(), 0, 10).size());
    }

    @Test
    void testExpiredOwnerCannotOverwriteNewAttempt() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment old = oneClaim("worker-a", "claim-a");
        clock.advance(LEASE);
        assertTrue(store.expireAttempt(old.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.READY, work(old).state());
        clock.advance(Duration.ofSeconds(2));
        ExecutionAssignment replacement = peer.claim(claim("worker-b", "new-owner"), LEASE).getFirst();

        SchedulerException error = assertThrows(SchedulerException.class,
                () -> report(old, "worker-a", ExecutionOutcome.SUCCEEDED, false));

        assertEquals(SchedulerError.EXECUTION_EXPIRED, error.getError());
        assertEquals(replacement.context().attemptId(), work(old).currentAttemptId());
        assertEquals(ExecutionAttemptState.EXPIRED, store.findAttempt(old.context().attemptId()).state());
    }

    /** 兼容旧回报：重放先于过期授权及已变化的运行、工作版本检查。 */
    @Test
    @SuppressWarnings("deprecation")
    void testLegacyCompletionReplaySucceedsAfterLeaseExpiryAndClosure() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        JobRun beforeRun = run(assignment);
        JobWorkItem beforeWork = work(assignment);
        ReportExecutionRequest report = new ReportExecutionRequest(assignment.context().attemptId(), "worker-a", ExecutionOutcome.SUCCEEDED, "done");
        assertTrue(store.completeAttempt(report, beforeRun.version(), beforeWork.version(), JobWorkItemState.SUCCEEDED));
        assertTrue(store.closeRun(beforeRun.runId(), beforeRun.version()));
        clock.advance(Duration.ofMinutes(2));

        assertTrue(peer.completeAttempt(report, beforeRun.version(), beforeWork.version(), JobWorkItemState.SUCCEEDED));
        assertEquals(JobRunState.SUCCEEDED, run(assignment).state());
        assertEquals(1, count("report"));
        assertEquals(1, count("attempt"));
    }

    @Test
    void testConflictingCompletionCannotChangeConfirmedResult() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        report(assignment, "worker-a", ExecutionOutcome.SUCCEEDED, false);
        assertEquals(JobWorkItemState.SUCCEEDED, work(assignment).state());

        SchedulerException error = assertThrows(SchedulerException.class,
                () -> report(assignment, "worker-a", ExecutionOutcome.FAILED, false));

        assertEquals(SchedulerError.REQUEST_CONFLICT, error.getError());
        assertEquals(JobWorkItemState.SUCCEEDED, work(assignment).state());
    }

    @Test
    void testCancellationStopsUnclaimedWorkAndClosesRun() {
        JobRun run = accept(seed(2, true, null), "manual:one", "range-a");
        JobRun cancelled = store.requestCancellation(run.runId());
        JobWorkItem work = store.queryWorkItems(run.runId(), null, 1).getFirst();

        assertTrue(peer.claim(claim("worker-a", "after-cancel"), LEASE).isEmpty());
        assertEquals(cancelled, peer.requestCancellation(run.runId()));
        assertTrue(store.stopWorkItem(work.workItemId()));
        assertEquals(JobWorkItemState.CANCELLED, store.findWorkItem(work.workItemId()).state());
        assertTrue(store.closeRun(run.runId(), cancelled.version()));
        assertEquals(JobRunState.CANCELLED, store.findRun(run.runId()).state());
        assertEquals(0, count("attempt"));
    }

    /** 兼容旧停止入口：拒绝调用者用 CANCELLED 掩盖未知历史，新入口自行决定 BLOCKED。 */
    @Test
    @SuppressWarnings("deprecation")
    void testLegacyStopRejectsCancellationThatHidesUnknownHistory() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        clock.advance(LEASE);
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.READY, work(assignment).state());
        JobRun cancelled = store.requestCancellation(run(assignment).runId());
        JobWorkItem waiting = work(assignment);

        SchedulerException error = assertThrows(SchedulerException.class,
                () -> store.stopWorkItem(waiting.workItemId(), cancelled.version(), waiting.version(), JobWorkItemState.CANCELLED));
        assertEquals(SchedulerError.STATE_CONFLICT, error.getError());
        assertTrue(store.stopWorkItem(waiting.workItemId()));
        assertEquals(JobWorkItemState.BLOCKED, store.findWorkItem(waiting.workItemId()).state());
        assertFalse(store.closeRun(cancelled.runId(), cancelled.version()));
        assertTrue(work(assignment).unresolvedExecution());

        JobWorkItem abandoned = store.resolveWorkItem(resolution(work(assignment), "abandon-1", WorkItemResolutionAction.ABANDON));
        assertEquals(JobWorkItemState.ABANDONED, abandoned.state());
        assertTrue(abandoned.unresolvedExecution());
        assertTrue(store.closeRun(cancelled.runId(), cancelled.version()));
        assertEquals(JobRunState.ABANDONED, store.findRun(cancelled.runId()).state());
    }

    /** 兼容旧版本前提：取消改变运行版本后先返回 false，使用新版本仍保留真实成功。 */
    @Test
    @SuppressWarnings("deprecation")
    void testLegacyCompletionRequiresFreshRunVersionAndPreservesSuccess() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        JobRun oldRun = run(assignment);
        JobWorkItem beforeWork = work(assignment);
        JobRun cancelled = store.requestCancellation(oldRun.runId());
        ReportExecutionRequest report = new ReportExecutionRequest(assignment.context().attemptId(), "worker-a", ExecutionOutcome.SUCCEEDED, "done");

        assertTrue(store.renew(assignment.context().attemptId(), "worker-a", LEASE).stopRequested());
        assertFalse(peer.completeAttempt(report, oldRun.version(), beforeWork.version(), JobWorkItemState.SUCCEEDED));
        assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(assignment.context().attemptId()).state());
        assertTrue(peer.completeAttempt(report, cancelled.version(), beforeWork.version(), JobWorkItemState.SUCCEEDED));
        assertTrue(store.closeRun(oldRun.runId(), cancelled.version()));
        assertEquals(JobRunState.SUCCEEDED, run(assignment).state());
        assertNotNull(run(assignment).cancelRequestedAt());
    }

    @Test
    void testCooperativeStopIsDifferentFromCancellationRequest() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        JobRun cancelled = store.requestCancellation(run(assignment).runId());

        assertEquals(JobWorkItemState.CLAIMED, work(assignment).state());
        assertFalse(store.closeRun(cancelled.runId(), cancelled.version()));
        report(assignment, "worker-a", ExecutionOutcome.STOPPED, false);
        assertEquals(JobWorkItemState.CANCELLED, work(assignment).state());
        assertTrue(store.closeRun(cancelled.runId(), cancelled.version()));
        assertEquals(JobRunState.CANCELLED, run(assignment).state());
    }

    /** 兼容旧过期入口：拒绝超预算的 READY 后继，正式恢复与人工重试仍受预算约束。 */
    @Test
    @SuppressWarnings("deprecation")
    void testLegacyExpiryRejectsRetryBeyondBudgetAndHumanRetry() {
        accept(seed(1, true, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        clock.advance(LEASE);

        JobRun run = run(assignment);
        JobWorkItem work = work(assignment);
        SchedulerException automatic = assertThrows(SchedulerException.class,
                () -> store.expireAttempt(assignment.context().attemptId(), "worker-a", run.version(), work.version(), JobWorkItemState.READY));
        assertEquals(SchedulerError.STATE_CONFLICT, automatic.getError());
        assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(assignment.context().attemptId()).state());
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.BLOCKED, work(assignment).state());
        SchedulerException manual = assertThrows(SchedulerException.class,
                () -> store.resolveWorkItem(resolution(work(assignment), "retry-1", WorkItemResolutionAction.RETRY)));
        assertEquals(SchedulerError.STATE_CONFLICT, manual.getError());
        assertEquals(1, store.queryAttempts(assignment.context().workItemId(), 0, 10).size());
        assertEquals(JobWorkItemState.BLOCKED, work(assignment).state());
    }

    @Test
    void testHumanConfirmationIsIdempotentAndPreservesExpiredAttempt() {
        accept(seed(2, false, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        clock.advance(LEASE);
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.BLOCKED, work(assignment).state());
        ResolveWorkItemRequest request = resolution(work(assignment), "verify-1", WorkItemResolutionAction.CONFIRM_SUCCEEDED);

        JobWorkItem resolved = store.resolveWorkItem(request);

        assertEquals(resolved, peer.resolveWorkItem(request));
        assertEquals(JobWorkItemState.SUCCEEDED, resolved.state());
        assertTrue(resolved.unresolvedExecution());
        assertEquals(ExecutionAttemptState.EXPIRED, store.findAttempt(assignment.context().attemptId()).state());
        assertEquals(1, count("resolution"));
        assertTrue(store.closeRun(run(assignment).runId(), run(assignment).version()));
        assertThrows(SchedulerException.class, () -> accept(store.findJob(JOB), "manual:next", "range-b"));
        JobWorkItem safe = store.resolveWorkItem(resolution(resolved, "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE));
        assertEquals(JobWorkItemState.SUCCEEDED, safe.state());
        assertFalse(safe.unresolvedExecution());
        assertNotNull(accept(store.findJob(JOB), "manual:next", "range-b"));
    }

    @Test
    void testUnknownExecutionRemainsBlockingAfterAbandon() {
        JobDefinition definition = seed(2, false, null);
        JobRun original = accept(definition, "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        clock.advance(LEASE);
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.BLOCKED, work(assignment).state());
        store.resolveWorkItem(resolution(work(assignment), "abandon", WorkItemResolutionAction.ABANDON));
        assertTrue(store.closeRun(original.runId(), original.version()));

        SchedulerException blocked = assertThrows(SchedulerException.class, () -> accept(definition, "manual:two", "range-b"));
        assertEquals(SchedulerError.STATE_CONFLICT, blocked.getError());
        assertEquals(original.runId(), accept(definition, "manual:one", "range-a").runId());
        assertEquals(1, count("run"));
    }

    @Test
    void testTerminalWorkCanClearExecutionRiskWithEvidence() {
        JobDefinition definition = seed(2, false, null);
        JobRun original = accept(definition, "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        clock.advance(LEASE);
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.BLOCKED, work(assignment).state());
        JobWorkItem abandoned = store.resolveWorkItem(resolution(work(assignment), "abandon", WorkItemResolutionAction.ABANDON));
        assertTrue(store.closeRun(original.runId(), original.version()));
        ResolveWorkItemRequest request = resolution(abandoned, "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE);

        JobWorkItem resolved = peer.resolveWorkItem(request);

        assertEquals(JobWorkItemState.ABANDONED, resolved.state());
        assertFalse(resolved.unresolvedExecution());
        assertEquals(resolved, store.resolveWorkItem(request));
        assertEquals(JobRunState.ABANDONED, store.findRun(original.runId()).state());
        assertEquals(ExecutionAttemptState.EXPIRED, store.findAttempt(assignment.context().attemptId()).state());
        assertNotNull(accept(definition, "manual:two", "range-b"));
    }

    @Test
    void testDifferentTriggersCannotOverlapAndReplayStillReturnsOriginal() {
        JobDefinition definition = seed(2, true, null);
        JobRun original = accept(definition, "manual:one", "range-a");
        assertThrows(SchedulerException.class, () -> accept(definition, "manual:two", "range-b"));
        assertEquals(original.runId(), accept(definition, "manual:one", "range-a").runId());
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        report(assignment, "worker-a", ExecutionOutcome.SUCCEEDED, false);
        assertEquals(JobWorkItemState.SUCCEEDED, work(assignment).state());
        assertTrue(store.closeRun(original.runId(), original.version()));
        assertNotNull(accept(definition, "manual:two", "range-b"));
    }

    @Test
    void testRiskConfirmationPreservesBlockedStateAndRequiresEvidence() {
        accept(seed(2, false, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        JobWorkItem active = work(assignment);
        assertThrows(SchedulerException.class,
                () -> store.resolveWorkItem(resolution(active, "active", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE)));
        clock.advance(LEASE);
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.BLOCKED, work(assignment).state());
        JobWorkItem blocked = work(assignment);
        ResolveWorkItemRequest emptyEvidence = new ResolveWorkItemRequest(blocked.workItemId(), blocked.version(), "empty",
                WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE, "reason", "", "operator");
        assertThrows(SchedulerException.class, () -> store.resolveWorkItem(emptyEvidence));
        ResolveWorkItemRequest confirmation = resolution(blocked, "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE);

        JobWorkItem resolved = peer.resolveWorkItem(confirmation);

        assertEquals(JobWorkItemState.BLOCKED, resolved.state());
        assertFalse(resolved.unresolvedExecution());
        assertEquals(resolved, store.resolveWorkItem(confirmation));
        assertThrows(SchedulerException.class, () -> store.resolveWorkItem(resolution(resolved, "again", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE)));
        assertThrows(SchedulerException.class, () -> store.resolveWorkItem(new ResolveWorkItemRequest(blocked.workItemId(), blocked.version(), "safe",
                WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE, "changed", "evidence:case-1", "test-operator")));
        assertEquals(JobWorkItemState.SUCCEEDED,
                store.resolveWorkItem(resolution(resolved, "business", WorkItemResolutionAction.CONFIRM_SUCCEEDED)).state());
    }

    @Test
    void testConcurrentDifferentTriggersAcceptOnlyOneRun() throws Exception {
        JobDefinition definition = seed(2, true, null);
        List<Boolean> results = race(() -> tryAccept(store, definition, "manual:one"), () -> tryAccept(peer, definition, "manual:two"));
        assertEquals(1, results.stream().filter(Boolean::booleanValue).count());
        assertEquals(1, count("run"));
        assertEquals(1, count("work"));
    }

    @Test
    void testEveryWorkRiskMustBeConfirmedBeforeNewRun() {
        JobDefinition definition = seed(2, false, null);
        JobRun original = accept(definition, "manual:one", "range-a", "range-b");
        ExecutionAssignment first = oneClaim("worker-a", "claim-a");
        ExecutionAssignment second = oneClaim("worker-b", "claim-b");
        clock.advance(LEASE);
        assertTrue(store.expireAttempt(first.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.BLOCKED, work(first).state());
        assertTrue(store.expireAttempt(second.context().attemptId(), "worker-b"));
        assertEquals(JobWorkItemState.BLOCKED, work(second).state());
        JobWorkItem firstAbandoned = store.resolveWorkItem(resolution(work(first), "abandon-a", WorkItemResolutionAction.ABANDON));
        JobWorkItem secondAbandoned = store.resolveWorkItem(resolution(work(second), "abandon-b", WorkItemResolutionAction.ABANDON));
        assertTrue(store.closeRun(original.runId(), original.version()));

        store.resolveWorkItem(resolution(firstAbandoned, "safe-a", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE));
        assertThrows(SchedulerException.class, () -> accept(definition, "manual:two", "range-c"));
        assertTrue(store.findWorkItem(secondAbandoned.workItemId()).unresolvedExecution());
        store.resolveWorkItem(resolution(secondAbandoned, "safe-b", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE));
        assertNotNull(accept(definition, "manual:two", "range-c"));
        assertEquals(ExecutionAttemptState.EXPIRED, store.findAttempt(first.context().attemptId()).state());
        assertEquals(ExecutionAttemptState.EXPIRED, store.findAttempt(second.context().attemptId()).state());
    }

    @Test
    void testConcurrentRiskConfirmationsRequireCurrentWorkVersion() throws Exception {
        accept(seed(2, false, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        clock.advance(LEASE);
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.BLOCKED, work(assignment).state());
        JobWorkItem abandoned = store.resolveWorkItem(resolution(work(assignment), "abandon", WorkItemResolutionAction.ABANDON));

        List<Boolean> results = race(
                () -> tryResolve(store, resolution(abandoned, "safe-a", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE)),
                () -> tryResolve(peer, resolution(abandoned, "safe-b", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE)));

        assertEquals(1, results.stream().filter(Boolean::booleanValue).count());
        assertFalse(store.findWorkItem(abandoned.workItemId()).unresolvedExecution());
        assertEquals(2, count("resolution"));
    }

    @Test
    void testRiskConfirmationRejectsActiveRetryAuthorization() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment first = oneClaim("worker-a", "claim-a");
        clock.advance(LEASE);
        assertTrue(store.expireAttempt(first.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.READY, work(first).state());
        clock.advance(Duration.ofSeconds(2));
        ExecutionAssignment retry = oneClaim("worker-b", "claim-b");
        JobWorkItem active = work(retry);
        assertTrue(active.unresolvedExecution());

        assertThrows(SchedulerException.class,
                () -> store.resolveWorkItem(resolution(active, "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE)));
        assertEquals(JobWorkItemState.CLAIMED, work(retry).state());
        assertTrue(work(retry).unresolvedExecution());
        assertNotNull(store.renew(retry.context().attemptId(), "worker-b", LEASE));
    }

    @Test
    void testConfirmedBusinessFailureDoesNotClearOldExecutionRisk() {
        JobDefinition definition = seed(2, false, null);
        accept(definition, "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        clock.advance(LEASE);
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.BLOCKED, work(assignment).state());

        JobWorkItem result = store.resolveWorkItem(resolution(work(assignment), "confirm-failed", WorkItemResolutionAction.CONFIRM_FAILED));
        assertEquals(JobWorkItemState.FAILED, result.state());
        assertTrue(result.unresolvedExecution());
        assertThrows(SchedulerException.class, () -> accept(definition, "manual:two", "range-b"));
        assertTrue(store.closeRun(run(assignment).runId(), run(assignment).version()));
        JobWorkItem safe = store.resolveWorkItem(resolution(result, "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE));
        assertEquals(JobWorkItemState.FAILED, safe.state());
        assertFalse(safe.unresolvedExecution());
        assertNotNull(accept(definition, "manual:two", "range-b"));
    }

    @Test
    void testExpiredUnscannedOldExecutionBlocksNewAcceptanceAndClaim() {
        JobDefinition definition = seed(2, false, null);
        accept(definition, "manual:one", "range-a");
        oneClaim("worker-a", "claim-a");
        insertHistoricalOpenRun(definition);
        clock.advance(LEASE);

        assertThrows(SchedulerException.class, () -> accept(definition, "manual:three", "range-c"));
        assertTrue(peer.claim(claim("worker-b", "claim-b"), LEASE).isEmpty());
        assertEquals(2, count("run"));
        assertEquals(1, count("attempt"));
    }

    @Test
    void testClaimReplayRejectsHistoricalNewRunAfterOldExecutionExpires() {
        JobDefinition definition = seed(2, false, null);
        JobRun original = accept(definition, "manual:one", "range-a");
        oneClaim("worker-a", "claim-a");
        clock.advance(Duration.ofSeconds(5));
        insertHistoricalOpenRun(definition);
        ClaimWorkRequest request = claim("worker-b", "claim-b");
        List<ExecutionAssignment> granted = peer.claim(request, LEASE);
        assertEquals(1, granted.size());
        assertNotEquals(original.runId(), granted.getFirst().context().runId());
        assertEquals(granted, store.claim(request, LEASE));

        clock.advance(Duration.ofSeconds(5));
        SchedulerException failure = assertThrows(SchedulerException.class, () -> store.claim(request, LEASE));
        assertEquals(SchedulerError.STATE_CONFLICT, failure.getError());
        assertEquals(2, count("attempt"));
        assertEquals(original.runId(), accept(definition, "manual:one", "range-a").runId());
    }

    @Test
    void testSafeOldRunRequiresRiskConfirmationBeforeNewRun() {
        JobDefinition definition = seed(2, true, null);
        JobRun original = accept(definition, "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        clock.advance(LEASE);
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker-a"));
        assertEquals(JobWorkItemState.READY, work(assignment).state());
        clock.advance(Duration.ofSeconds(2));
        ExecutionAssignment retry = oneClaim("worker-b", "claim-b");
        report(retry, "worker-b", ExecutionOutcome.SUCCEEDED, false);
        assertEquals(JobWorkItemState.SUCCEEDED, work(retry).state());
        assertTrue(store.closeRun(run(retry).runId(), run(retry).version()));

        assertEquals(original.runId(), accept(definition, "manual:one", "range-a").runId());
        assertThrows(SchedulerException.class, () -> accept(definition, "manual:two", "range-b"));
        JobWorkItem resolved = store.resolveWorkItem(resolution(work(retry), "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE));
        assertFalse(resolved.unresolvedExecution());
        assertNotNull(accept(definition, "manual:two", "range-b"));
    }

    @Test
    void testSafeOldExpiredUnscannedExecutionBlocksHistoricalNewRunClaim() {
        JobDefinition definition = seed(2, true, null);
        accept(definition, "manual:one", "range-a");
        oneClaim("worker-a", "claim-a");
        insertHistoricalOpenRun(definition);
        clock.advance(LEASE);

        assertTrue(peer.claim(claim("worker-b", "claim-b"), LEASE).isEmpty());
        assertEquals(1, count("attempt"));
    }

    @Test
    void testUnknownExecutionDoesNotBlockAnotherJob() {
        JobDefinition definition = seed(2, false, null);
        accept(definition, "manual:one", "range-a");
        oneClaim("worker-a", "claim-a");
        JobKey otherKey = new JobKey("billing", "other-report");
        JobDefinition other = store.createJob(otherKey, "daily-report", "other-input", definition.executionPolicy(), JobDefinitionState.ENABLED);
        JobRun otherRun = accept(other, "manual:other", "range-b");
        clock.advance(LEASE);

        List<ExecutionAssignment> assignments = peer.claim(claim("worker-b", "claim-b"), LEASE);
        assertEquals(1, assignments.size());
        assertEquals(otherRun.runId(), assignments.getFirst().context().runId());
    }

    @Test
    void testBothAdaptersRejectConcurrentNewRunsForUnknownExecution() throws Exception {
        JobDefinition definition = seed(2, false, null);
        accept(definition, "manual:one", "range-a");
        oneClaim("worker-a", "claim-a");
        clock.advance(LEASE);

        List<SchedulerError> errors = race(
                () -> assertThrows(SchedulerException.class, () -> store.acceptRun(request(definition, "manual:two", "range-b"))).getError(),
                () -> assertThrows(SchedulerException.class, () -> peer.acceptRun(request(definition, "manual:three", "range-c"))).getError());
        assertEquals(List.of(SchedulerError.STATE_CONFLICT, SchedulerError.STATE_CONFLICT), errors);
        assertEquals(1, count("run"));
    }

    @Test
    void testReportedUnknownCanBeResolvedForBoundedManualRetry() {
        accept(seed(2, false, null), "manual:one", "range-a");
        ExecutionAssignment first = oneClaim("worker-a", "claim-a");
        report(first, "worker-a", ExecutionOutcome.UNCONFIRMED, false);
        assertEquals(JobWorkItemState.BLOCKED, work(first).state());
        assertFalse(store.closeRun(run(first).runId(), run(first).version()));

        JobWorkItem ready = store.resolveWorkItem(resolution(work(first), "verified-retry", WorkItemResolutionAction.RETRY));
        assertTrue(ready.unresolvedExecution());
        clock.advance(Duration.ofSeconds(2));
        ExecutionAssignment retry = peer.claim(claim("worker-b", "manual-retry"), LEASE).getFirst();
        assertEquals(first.context().workItemId(), retry.context().workItemId());
        assertEquals(2, retry.context().attemptNumber());
        report(retry, "worker-b", ExecutionOutcome.SUCCEEDED, false);
        assertEquals(JobWorkItemState.SUCCEEDED, work(retry).state());
        assertTrue(store.closeRun(run(first).runId(), run(first).version()));
        assertEquals(ExecutionAttemptState.UNCONFIRMED, store.findAttempt(first.context().attemptId()).state());
        assertEquals(JobRunState.SUCCEEDED, run(first).state());
    }

    @Test
    void testQueueDeadlineEndsUnstartedWorkWithoutInventingAttempt() {
        JobRun run = accept(seed(2, true, Duration.ofSeconds(20)), "manual:one", "range-a");
        clock.advance(Duration.ofSeconds(20));
        JobWorkItem work = store.queryWorkItems(run.runId(), null, 1).getFirst();

        assertTrue(store.claim(claim("worker-a", "after-deadline"), LEASE).isEmpty());
        assertTrue(store.stopWorkItem(work.workItemId()));
        assertEquals(JobWorkItemState.FAILED, store.findWorkItem(work.workItemId()).state());
        assertTrue(store.closeRun(run.runId(), run.version()));
        assertEquals(JobRunState.FAILED, store.findRun(run.runId()).state());
        assertEquals(0, count("attempt"));
    }

    @Test
    void testAcceptanceFailureRollsBackRunWorkAndTrigger() {
        JobDefinition definition = seed(2, true, null);
        jdbc.execute("ALTER TABLE simulation_record ADD CONSTRAINT reject_work CHECK (record_kind <> 'work' OR record_value NOT LIKE '%reject-work%')");
        AcceptJobRunRequest request = new AcceptJobRunRequest(definition, "manual:one", NOW,
                List.of(new JobWorkInput("first-work", "ok"), new JobWorkInput("reject-work", "rejected")));

        SchedulerException error = assertThrows(SchedulerException.class, () -> store.acceptRun(request));

        assertEquals(SchedulerError.UNAVAILABLE, error.getError());
        assertEquals(0, count("run"));
        assertEquals(0, count("work"));
        assertEquals(0, count("trigger"));
    }

    @Test
    void testCompletionFailureRollsBackAttemptAndWorkTogether() {
        accept(seed(2, true, null), "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "claim-a");
        jdbc.execute("ALTER TABLE simulation_record ADD CONSTRAINT reject_success CHECK (record_kind <> 'work' OR record_value NOT LIKE '%SUCCEEDED%')");

        SchedulerException error = assertThrows(SchedulerException.class,
                () -> report(assignment, "worker-a", ExecutionOutcome.SUCCEEDED, false));

        assertEquals(SchedulerError.UNAVAILABLE, error.getError());
        assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(assignment.context().attemptId()).state());
        assertEquals(JobWorkItemState.CLAIMED, work(assignment).state());
        assertEquals(0, count("report"));
        jdbc.execute("ALTER TABLE simulation_record DROP CONSTRAINT reject_success");
        report(assignment, "worker-a", ExecutionOutcome.SUCCEEDED, false);
        assertEquals(JobWorkItemState.SUCCEEDED, work(assignment).state());
    }

    @Test
    void testPausedDefinitionBlocksNewRunButExistingRunCanContinue() {
        JobDefinition definition = seed(2, true, null);
        JobRun run = accept(definition, "manual:one", "range-a");
        JobDefinition paused = store.changeJobState(JOB, definition.version(), JobDefinitionState.PAUSED);

        SchedulerException error = assertThrows(SchedulerException.class, () -> accept(paused, "manual:two", "range-b"));
        assertEquals(SchedulerError.STATE_CONFLICT, error.getError());
        assertEquals(run.runId(), oneClaim("worker-a", "claim-existing").context().runId());
        JobDefinition retired = store.changeJobState(JOB, paused.version(), JobDefinitionState.RETIRED);
        assertThrows(SchedulerException.class, () -> store.changeJobState(JOB, retired.version(), JobDefinitionState.ENABLED));
    }

    @Test
    void testRunAndWorkHistoryPaginationHasNoDuplicates() {
        JobDefinition definition = seed(2, true, null);
        JobRun original = accept(definition, "manual:one", "range-a");
        ExecutionAssignment assignment = oneClaim("worker-a", "history-claim");
        report(assignment, "worker-a", ExecutionOutcome.SUCCEEDED, false);
        assertEquals(JobWorkItemState.SUCCEEDED, work(assignment).state());
        assertTrue(store.closeRun(original.runId(), original.version()));
        accept(definition, "manual:two", "range-b");
        List<JobRun> first = store.queryRuns(JOB, null, 1);
        List<JobRun> second = store.queryRuns(JOB, first.getFirst().runId(), 1);

        assertEquals(1, first.size());
        assertEquals(1, second.size());
        assertNotEquals(first.getFirst().runId(), second.getFirst().runId());
        assertTrue(store.queryRuns(JOB, second.getFirst().runId(), 1).isEmpty());
        assertEquals(1, store.queryOpenRuns(null, 10).size());
        JobWorkItem work = store.queryWorkItems(first.getFirst().runId(), null, 1).getFirst();
        assertTrue(store.queryWorkItems(first.getFirst().runId(), work.workItemId(), 1).isEmpty());
        assertNull(store.findRun("absent"));
    }

    private JobDefinition seed(int maxAttempts, boolean replaySafe, @Nullable Duration runTimeout) {
        ExecutionPolicy policy = new ExecutionPolicy(maxAttempts, replaySafe, Duration.ofSeconds(2), Duration.ofSeconds(45), runTimeout);
        return store.createJob(JOB, "daily-report", "global-input", policy, JobDefinitionState.ENABLED);
    }

    private void insertHistoricalOpenRun(JobDefinition definition) {
        String runId = UUID.randomUUID().toString();
        JobRun run = new JobRun(runId, definition.key(), definition.version(), definition.handlerKey(), definition.parameters(),
                definition.executionPolicy(), "legacy:two", NOW, NOW, JobRunState.OPEN, null, 1L, null, definition.handlerCapability());
        JobWorkItem work = new JobWorkItem(UUID.randomUUID().toString(), runId, "range-b", "input:range-b",
                JobWorkItemState.READY, null, false, NOW, 1L);
        jdbc.update("INSERT INTO simulation_record (record_kind, record_key, record_value) VALUES (?, ?, ?)", "run", runId, mapper.writeValueAsString(run));
        jdbc.update("INSERT INTO simulation_record (record_kind, record_key, record_value) VALUES (?, ?, ?)", "work", work.workItemId(), mapper.writeValueAsString(work));
    }


    private int count(String kind) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record WHERE record_kind = ?", Integer.class, kind);
    }

    private JobRun accept(JobDefinition definition, String triggerId, String... workKeys) {
        return store.acceptRun(request(definition, triggerId, workKeys));
    }

    private boolean tryAccept(SchedulerStore target, JobDefinition definition, String triggerId) {
        try {
            target.acceptRun(request(definition, triggerId, "range-a"));
            return true;
        } catch (SchedulerException failure) {
            assertEquals(SchedulerError.STATE_CONFLICT, failure.getError());
            return false;
        }
    }

    private boolean tryResolve(SchedulerStore target, ResolveWorkItemRequest request) {
        try {
            target.resolveWorkItem(request);
            return true;
        } catch (SchedulerException failure) {
            assertEquals(SchedulerError.STATE_CONFLICT, failure.getError());
            return false;
        }
    }

    private AcceptJobRunRequest request(JobDefinition definition, String triggerId, String... workKeys) {
        List<JobWorkInput> inputs = Arrays.stream(workKeys).map(key -> new JobWorkInput(key, "input:" + key)).toList();
        return new AcceptJobRunRequest(definition, triggerId, NOW, inputs);
    }

    private ClaimWorkRequest claim(String workerId, String requestId) {
        return new ClaimWorkRequest("billing", workerId, requestId, testHandler("daily-report"), 1);
    }

    private ExecutionAssignment oneClaim(String workerId, String requestId) {
        return store.claim(claim(workerId, requestId), LEASE).getFirst();
    }

    private JobWorkItem work(ExecutionAssignment assignment) {
        return store.findWorkItem(assignment.context().workItemId());
    }

    private JobRun run(ExecutionAssignment assignment) {
        return store.findRun(assignment.context().runId());
    }

    private void report(ExecutionAssignment assignment, String workerId, ExecutionOutcome outcome, boolean retryable) {
        store.reportAttempt(new ReportExecutionRequest(assignment.context().attemptId(), workerId, outcome, "done", retryable));
    }

    private ResolveWorkItemRequest resolution(JobWorkItem work, String requestId, WorkItemResolutionAction action) {
        return new ResolveWorkItemRequest(work.workItemId(), work.version(), requestId, action, "已人工核实", "evidence:case-1", "test-operator");
    }

    private static <T> List<T> race(Supplier<T> first, Supplier<T> second) throws Exception {
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            Future<T> left = executor.submit(() -> {
                ready.countDown();
                if (!start.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("并发起点未释放");
                }
                return first.get();
            });
            Future<T> right = executor.submit(() -> {
                ready.countDown();
                if (!start.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("并发起点未释放");
                }
                return second.get();
            });
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            return List.of(left.get(10, TimeUnit.SECONDS), right.get(10, TimeUnit.SECONDS));
        }
    }
}
