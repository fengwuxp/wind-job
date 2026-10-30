package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.spi.model.AcceptJobRunRequest;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.JobWorkInput;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobLifecycleContractTests {

    private static final Instant AVAILABLE_AT = Instant.parse("2026-10-13T00:00:00Z");

    @Test
    void testRunRemainsOpenUntilWorkSetIsComplete() {
        assertEquals(JobRunState.OPEN, JobRunState.aggregate(List.of(JobWorkItemState.SUCCEEDED), false));
        assertEquals(JobRunState.OPEN, JobRunState.aggregate(List.of(), false));
    }

    @Test
    void testFailureDoesNotCloseRunWithOutstandingWork() {
        for (JobWorkItemState outstanding : List.of(JobWorkItemState.READY, JobWorkItemState.CLAIMED, JobWorkItemState.BLOCKED)) {
            assertEquals(JobRunState.OPEN, JobRunState.aggregate(List.of(JobWorkItemState.FAILED, outstanding), true));
        }
    }

    @Test
    void testRunPreservesAbandonmentWhenOtherWorkFailed() {
        assertEquals(JobRunState.ABANDONED,
                JobRunState.aggregate(List.of(JobWorkItemState.SUCCEEDED, JobWorkItemState.FAILED, JobWorkItemState.ABANDONED), true));
    }

    @Test
    void testRunPreservesFailureWhenOtherWorkWasCancelled() {
        assertEquals(JobRunState.FAILED,
                JobRunState.aggregate(List.of(JobWorkItemState.FAILED, JobWorkItemState.CANCELLED), true));
    }

    @Test
    void testRunReportsCancellationAlongsideSuccessfulWork() {
        assertEquals(JobRunState.CANCELLED,
                JobRunState.aggregate(List.of(JobWorkItemState.SUCCEEDED, JobWorkItemState.CANCELLED), true));
    }

    @Test
    void testRunReportsSuccessFromConfirmedWork() {
        assertEquals(JobRunState.SUCCEEDED,
                JobRunState.aggregate(List.of(JobWorkItemState.SUCCEEDED, JobWorkItemState.SUCCEEDED), true));
    }

    @Test
    void testUnknownHistorySurvivesRetryWaiting() {
        JobWorkItem work = new JobWorkItem("work-1", "run-1", "account-range", "{}",
                JobWorkItemState.READY, null, true, AVAILABLE_AT, 2L);

        assertEquals(JobWorkItemState.READY, work.state());
        assertTrue(work.unresolvedExecution());
        assertFalse(work.state().isTerminal());
    }

    @Test
    void testCancellationCannotHideUnconfirmedHistory() {
        assertThrows(IllegalArgumentException.class, () -> new JobWorkItem("work-1", "run-1", "account-range", "{}",
                JobWorkItemState.CANCELLED, null, true, AVAILABLE_AT, 3L));
    }

    @Test
    void testConfirmedFailureCanRetainUnconfirmedExecution() {
        JobWorkItem work = new JobWorkItem("work-1", "run-1", "account-range", "{}",
                JobWorkItemState.FAILED, null, true, AVAILABLE_AT, 3L);
        assertTrue(work.unresolvedExecution());
    }

    @Test
    void testAbandonmentRetainsUnconfirmedHistory() {
        JobWorkItem work = new JobWorkItem("work-1", "run-1", "account-range", "{}",
                JobWorkItemState.ABANDONED, null, true, AVAILABLE_AT, 3L);

        assertTrue(work.unresolvedExecution());
        assertTrue(work.state().isTerminal());
    }

    @Test
    void testTerminalWorkCannotRetainCurrentExecutionAuthority() {
        assertThrows(IllegalArgumentException.class, () -> new JobWorkItem("work-1", "run-1", "account-range", "{}",
                JobWorkItemState.SUCCEEDED, "attempt-1", false, AVAILABLE_AT, 3L));
    }

    @Test
    void testClaimedWorkRequiresCurrentExecutionAuthority() {
        assertThrows(IllegalArgumentException.class, () -> new JobWorkItem("work-1", "run-1", "account-range", "{}",
                JobWorkItemState.CLAIMED, null, false, AVAILABLE_AT, 1L));
    }

    @Test
    void testClaimCapabilitiesRemainStableAcrossRequestReplay() {
        Set<String> capabilities = new HashSet<>(Set.of("daily-report"));
        ClaimWorkRequest request = new ClaimWorkRequest("billing", "worker-1", "claim-1", capabilities, 1);
        capabilities.add("archive");

        assertEquals(Set.of("daily-report"), request.handlerKeys());
        assertThrows(UnsupportedOperationException.class, () -> request.handlerKeys().add("archive"));
    }

    @Test
    void testExecutionPolicyRequiresAnInitialAttempt() {
        assertThrows(IllegalArgumentException.class,
                () -> new ExecutionPolicy(0, false, Duration.ZERO, Duration.ofMinutes(1), null));
    }

    @Test
    void testExecutionPolicyRequiresBoundedAttemptDuration() {
        assertThrows(IllegalArgumentException.class,
                () -> new ExecutionPolicy(1, false, Duration.ZERO, Duration.ZERO, null));
    }

    @Test
    void testExecutionPolicyRejectsNegativeRetryDelay() {
        assertThrows(IllegalArgumentException.class,
                () -> new ExecutionPolicy(2, true, Duration.ofSeconds(-1), Duration.ofMinutes(1), null));
    }

    @Test
    void testAcceptedWorkScopeCannotBeChangedByCaller() {
        List<JobWorkInput> inputs = new ArrayList<>(List.of(new JobWorkInput("range-a", "{}")));
        AcceptJobRunRequest request = new AcceptJobRunRequest(definition(), "manual:request-1", AVAILABLE_AT, inputs);
        inputs.add(new JobWorkInput("range-b", "{}"));

        assertEquals(List.of(new JobWorkInput("range-a", "{}")), request.workItems());
        assertThrows(UnsupportedOperationException.class, () -> request.workItems().clear());
    }

    @Test
    void testDuplicateWorkIdentityCannotBeAccepted() {
        List<JobWorkInput> inputs = List.of(new JobWorkInput("range-a", "first"), new JobWorkInput("range-a", "second"));

        assertThrows(IllegalArgumentException.class,
                () -> new AcceptJobRunRequest(definition(), "manual:request-1", AVAILABLE_AT, inputs));
    }

    private static JobDefinition definition() {
        ExecutionPolicy policy = new ExecutionPolicy(2, true, Duration.ZERO, Duration.ofMinutes(1), null);
        return new JobDefinition(new JobKey("billing", "daily-report"), "daily-report", "{}", policy, JobDefinitionState.ENABLED, 1L);
    }
}
