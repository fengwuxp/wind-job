package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.ObjectNode;

import java.time.Duration;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HandlerCapabilityStoreTests extends AbstractJdbcTests {

    private static final JobKey JOB = new JobKey("billing", "capability");

    private static final HandlerCapability CAPABILITY = new HandlerCapability("v1", RecoveryMode.AFTER_FAILURE);

    @Test
    void testDeclaredCapabilityBoundsConfigurationAndApplication() {
        store.declareHandler("other", "scan", CAPABILITY);
        assertThrows(SchedulerException.class, () -> create(RecoveryMode.AFTER_FAILURE));
        store.declareHandler("billing", "scan", CAPABILITY);
        assertThrows(SchedulerException.class, () -> create(RecoveryMode.INCLUDING_UNCONFIRMED));
        var definition = create(RecoveryMode.AFTER_FAILURE);
        assertEquals(CAPABILITY, definition.handlerCapability());
    }

    @Test
    void testVersionedBindingRequiredForClaimAndReplay() {
        store.declareHandler("billing", "scan", CAPABILITY);
        var definition = create(RecoveryMode.AFTER_FAILURE);
        var run = store.acceptShardRun(JOB, definition.version(), "trigger", NOW, null);
        assertEquals(CAPABILITY, run.handlerCapability());
        assertTrue(store.claimShards(new ClaimWorkRequest("billing", "old", "old", Set.of("scan"), 1), Duration.ofSeconds(10)).isEmpty());
        var incompatible = new HandlerCapability("v2", RecoveryMode.AFTER_FAILURE);
        assertTrue(store.claimShards(request("bad", "bad", incompatible), Duration.ofSeconds(10)).isEmpty());
        var request = request("worker", "claim", CAPABILITY);
        var batch = store.claimShards(request, Duration.ofSeconds(10));
        assertFalse(batch.isEmpty());
        assertEquals(CAPABILITY, batch.getFirst().handlerCapability());
        assertEquals(batch.getFirst().context().attemptId(), peer.claimShards(request, Duration.ofSeconds(10)).getFirst().context().attemptId());
        var conflict = new HandlerCapability("v1", RecoveryMode.NONE);
        assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class,
                () -> peer.claimShards(request("worker", "claim", conflict), Duration.ofSeconds(10))).getError());
    }

    @Test
    void testDeclarationsAreStableWithinApplicationAndHandler() {
        store.declareHandler("billing", "scan", CAPABILITY);
        peer.declareHandler("billing", "scan", CAPABILITY);
        var changed = new HandlerCapability("v1", RecoveryMode.INCLUDING_UNCONFIRMED);
        assertThrows(SchedulerException.class, () -> peer.declareHandler("billing", "scan", changed));
    }

    @Test
    void testUnversionedClientCanRunOnlyConservativeLegacyWork() {
        var definition = create(RecoveryMode.NONE);
        store.acceptShardRun(JOB, definition.version(), "trigger", NOW, null);
        var old = new ClaimWorkRequest("billing", "old", "first", Set.of("scan"), 1);
        var assignment = store.claimShards(old, Duration.ofSeconds(10)).getFirst();
        clock.advance(Duration.ofSeconds(10));
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "old"));
        var work = store.findWorkItem(assignment.context().shardRunId());
        store.resolveWorkItem(new ResolveWorkItemRequest(work.workItemId(), work.version(), "manual", WorkItemResolutionAction.RETRY,
                "人工检查", "evidence", "operator"));
        assertTrue(store.claimShards(new ClaimWorkRequest("billing", "old", "retry", Set.of("scan"), 1), Duration.ofSeconds(10)).isEmpty());
    }

    @Test
    void testNewRunBindsDeclaredCapabilityWithoutChangingExistingDefinitionOrRun() {
        var definition = create(RecoveryMode.NONE);
        var oldRun = store.acceptShardRun(JOB, definition.version(), "old-trigger", NOW, null);
        store.declareHandler("billing", "scan", CAPABILITY);
        var old = store.claimShards(new ClaimWorkRequest("billing", "old", "old-claim", Set.of("scan"), 1), Duration.ofSeconds(10)).getFirst();
        store.reportAttempt(new ReportExecutionRequest(old.context().attemptId(), "old", ExecutionOutcome.SUCCEEDED, null));
        assertTrue(store.closeRun(oldRun.runId(), oldRun.version()));

        var newRun = peer.acceptShardRun(JOB, definition.version(), "new-trigger", NOW, null);

        assertNull(store.findJob(JOB).handlerCapability());
        assertNull(store.findRun(oldRun.runId()).handlerCapability());
        assertEquals(CAPABILITY, newRun.handlerCapability());
        assertEquals(CAPABILITY, store.claimShards(request("worker", "new-claim", CAPABILITY), Duration.ofSeconds(10)).getFirst().handlerCapability());
    }

    @Test
    void testLegacyDefinitionCannotBindDeclarationBelowItsRecoveryPolicy() {
        var definition = create(RecoveryMode.NONE);
        String json = jdbc.queryForObject("SELECT record_value FROM simulation_record WHERE record_kind = 'job'", String.class);
        ObjectNode node = (ObjectNode) mapper.readTree(json);
        var policy = new ExecutionPolicy(2, RecoveryMode.AFTER_FAILURE, Duration.ZERO, Duration.ofMinutes(1), null);
        node.set("executionPolicy", mapper.valueToTree(policy));
        assertEquals(1, jdbc.update("UPDATE simulation_record SET record_value = ? WHERE record_kind = 'job'", mapper.writeValueAsString(node)));
        store.declareHandler("billing", "scan", new HandlerCapability("v1", RecoveryMode.NONE));

        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> peer.acceptShardRun(JOB, definition.version(), "trigger", NOW, null)).getError());
        assertTrue(store.queryRuns(JOB, null, 10).isEmpty());
    }

    @Test
    void testClaimReplayRejectsLegacyHighRecoveryWithoutCapability() {
        var capability = new HandlerCapability("v1", RecoveryMode.INCLUDING_UNCONFIRMED);
        store.declareHandler("billing", "scan", capability);
        var definition = create(RecoveryMode.INCLUDING_UNCONFIRMED);
        var run = store.acceptShardRun(JOB, definition.version(), "trigger", NOW, null);
        var original = request("worker", "claim", capability);
        store.claimShards(original, Duration.ofSeconds(10));

        String runJson = jdbc.queryForObject("SELECT record_value FROM simulation_record WHERE record_kind = 'run' AND record_key = ?", String.class, run.runId());
        ObjectNode runNode = (ObjectNode) mapper.readTree(runJson);
        runNode.remove("handlerCapability");
        jdbc.update("UPDATE simulation_record SET record_value = ? WHERE record_kind = 'run' AND record_key = ?", mapper.writeValueAsString(runNode), run.runId());
        String receiptJson = jdbc.queryForObject("SELECT record_value FROM simulation_record WHERE record_kind = 'claim'", String.class);
        ObjectNode receipt = (ObjectNode) mapper.readTree(receiptJson);
        ((ObjectNode) receipt.get("request")).remove("handlerCapabilities");
        jdbc.update("UPDATE simulation_record SET record_value = ? WHERE record_kind = 'claim'", mapper.writeValueAsString(receipt));

        var oldRequest = new ClaimWorkRequest("billing", "worker", "claim", Set.of("scan"), 1);
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> peer.claimShards(oldRequest, Duration.ofSeconds(10))).getError());
        assertEquals(1, store.queryAttempts(store.queryWorkItems(run.runId(), null, 1).getFirst().workItemId(), 0, 10).size());
    }

    private com.wind.tianshu.model.JobDefinition create(RecoveryMode mode) {
        var policy = new ExecutionPolicy(2, mode, Duration.ZERO, Duration.ofMinutes(1), null);
        return store.createJob(JOB, "scan", "input", policy, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
    }

    private ClaimWorkRequest request(String worker, String id, HandlerCapability capability) {
        return new ClaimWorkRequest("billing", worker, id, Map.of("scan", capability), 1);
    }
}
