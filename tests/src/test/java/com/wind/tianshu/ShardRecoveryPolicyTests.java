package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import tools.jackson.databind.node.ObjectNode;

import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ShardRecoveryPolicyTests extends AbstractJdbcTests {

    @BeforeEach
    void declareHandlers() {
        declareTestHandler("scan");
    }

    @Test
    void testKnownFailureCanRetryWithoutAllowingUnknownOverlap() {
        var first = start(RecoveryMode.AFTER_FAILURE);
        var report = new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.FAILED, "failed", true);
        store.reportAttempt(report);
        peer.reportAttempt(report);

        assertEquals(JobWorkItemState.READY, store.findWorkItem(first.context().shardRunId()).state());
        var retry = claim("retry");
        assertEquals(first.context().shardRunId(), retry.context().shardRunId());
        assertEquals(2, retry.context().attemptNumber());
    }

    @Test
    void testExpiredUnknownDoesNotRetryAfterFailureOnly() {
        var first = start(RecoveryMode.AFTER_FAILURE);
        clock.advance(Duration.ofSeconds(10));
        assertTrue(store.expireAttempt(first.context().attemptId(), "worker"));
        var work = store.findWorkItem(first.context().shardRunId());
        assertEquals(JobWorkItemState.BLOCKED, work.state());
        assertTrue(work.unresolvedExecution());
    }

    @Test
    void testUnconfirmedReportDoesNotRetryAfterFailureOnly() {
        var first = start(RecoveryMode.AFTER_FAILURE);
        store.reportAttempt(new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "unknown"));
        var work = store.findWorkItem(first.context().shardRunId());
        assertEquals(JobWorkItemState.BLOCKED, work.state());
        assertTrue(work.unresolvedExecution());
    }

    @Test
    void testKnownFailureDoesNotRetryWithEarlierUnknownExecution() {
        var first = start(RecoveryMode.AFTER_FAILURE);
        clock.advance(Duration.ofSeconds(10));
        assertTrue(store.expireAttempt(first.context().attemptId(), "worker"));
        var blocked = store.findWorkItem(first.context().shardRunId());
        store.resolveWorkItem(new ResolveWorkItemRequest(blocked.workItemId(), blocked.version(), "manual", WorkItemResolutionAction.RETRY,
                "核实可安全重试", "evidence", "operator"));
        var retry = claim("retry");

        store.reportAttempt(new ReportExecutionRequest(retry.context().attemptId(), "worker", ExecutionOutcome.FAILED, "failed", true));

        var work = store.findWorkItem(first.context().shardRunId());
        assertEquals(JobWorkItemState.BLOCKED, work.state());
        assertTrue(work.unresolvedExecution());
    }

    @Test
    void testLegacyStoredPoliciesWithoutRecoveryModeRetainTheirOldSafety() {
        for (boolean safe : new boolean[]{false, true}) {
            JobKey key = new JobKey("billing", "legacy-" + safe);
            var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(2, safe, Duration.ZERO, Duration.ofMinutes(1), null),
                    JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
            String json = mapper.writeValueAsString(definition);
            ObjectNode node = (ObjectNode) mapper.readTree(json);
            ((ObjectNode) node.get("executionPolicy")).remove("recoveryMode");
            assertEquals(1, jdbc.update("UPDATE simulation_record SET record_value = ? WHERE record_kind = 'job' AND record_value = ?",
                    mapper.writeValueAsString(node), json));

            assertEquals(safe ? RecoveryMode.INCLUDING_UNCONFIRMED : RecoveryMode.NONE, store.findJob(key).executionPolicy().recoveryMode());
        }
    }

    @Test
    void testAfterFailureDoesNotBypassCancellation() {
        var first = start(RecoveryMode.AFTER_FAILURE);
        store.requestCancellation(first.context().runId());
        store.reportAttempt(new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.FAILED, "failed", true));
        assertEquals(JobWorkItemState.FAILED, store.findWorkItem(first.context().shardRunId()).state());
    }

    @Test
    void testNoneDoesNotRetryConfirmedFailure() {
        var first = start(RecoveryMode.NONE);
        store.reportAttempt(new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.FAILED, "failed", true));
        assertEquals(JobWorkItemState.FAILED, store.findWorkItem(first.context().shardRunId()).state());
    }

    @Test
    void testIncludingUnconfirmedCanRecoverExpiredExecution() {
        var first = start(RecoveryMode.INCLUDING_UNCONFIRMED);
        clock.advance(Duration.ofSeconds(10));
        assertTrue(store.expireAttempt(first.context().attemptId(), "worker"));
        var work = store.findWorkItem(first.context().shardRunId());
        assertEquals(JobWorkItemState.READY, work.state());
        assertTrue(work.unresolvedExecution());
    }

    @Test
    void testAfterFailureRespectsAttemptBudget() {
        JobKey key = new JobKey("billing", "budget");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(1, RecoveryMode.AFTER_FAILURE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        store.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        var first = claim("first");
        store.reportAttempt(new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.FAILED, "failed", true));
        assertEquals(JobWorkItemState.FAILED, store.findWorkItem(first.context().shardRunId()).state());
    }

    @Test
    void testConflictingLegacyAndNewSafetyDeclarationsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> new ExecutionPolicy(2, true, Duration.ZERO, Duration.ofMinutes(1), null, RecoveryMode.AFTER_FAILURE));
    }

    private ShardExecutionAssignment start(RecoveryMode mode) {
        JobKey key = new JobKey("billing", "recovery");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(3, mode, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        store.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        return claim("first");
    }

    private ShardExecutionAssignment claim(String requestId) {
        return store.claimShards(new ClaimWorkRequest("billing", "worker", requestId, testHandler("scan"), 1), Duration.ofSeconds(10)).getFirst();
    }
}
