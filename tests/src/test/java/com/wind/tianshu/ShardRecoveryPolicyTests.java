package com.wind.tianshu;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobWorkItem;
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
import java.util.List;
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

    /** 未知过期不消耗剩余预算重试，正式分片结束本轮并保留待核实事实。 */
    @Test
    void testExpiredUnknownDoesNotRetryAfterFailureOnly() {
        var first = start(RecoveryMode.AFTER_FAILURE);
        clock.advance(Duration.ofSeconds(10));
        assertTrue(store.expireAttempt(first.context().attemptId(), "worker"));
        var work = store.findWorkItem(first.context().shardRunId());
        assertEquals(JobWorkItemState.UNKNOWN, work.state());
        assertTrue(work.unresolvedExecution());
        assertTrue(store.claimShards(new ClaimWorkRequest("billing", "worker", "retry", testHandler("scan"), 1), Duration.ofSeconds(10)).isEmpty());
        assertEquals(1, store.queryAttempts(work.workItemId(), 0, 10).size());
        assertTrue(store.closeRun(work.runId(), store.findRun(work.runId()).version()));
        assertEquals(JobRunState.UNKNOWN, store.findRun(work.runId()).state());
    }

    /** 明确回报未知也结束本轮，UNKNOWN 不能通过人工 RETRY 重新打开。 */
    @Test
    void testUnconfirmedReportDoesNotRetryAfterFailureOnly() {
        var first = start(RecoveryMode.AFTER_FAILURE);
        store.reportAttempt(new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "unknown"));
        var work = store.findWorkItem(first.context().shardRunId());
        assertEquals(JobWorkItemState.UNKNOWN, work.state());
        assertTrue(work.unresolvedExecution());
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> store.resolveWorkItem(new ResolveWorkItemRequest(work.workItemId(), work.version(), "manual", WorkItemResolutionAction.RETRY,
                        "尝试重开", "evidence", "operator"))).getError());
        assertEquals(work, store.findWorkItem(work.workItemId()));
    }

    /** 升级前 BLOCKED 经人工重试后明确失败，旧未知仍存在；AFTER_FAILURE 不得据此自动再试。 */
    @Test
    void testKnownFailureDoesNotRetryWithEarlierUnknownExecution() {
        JobWorkItem blocked = insertPreviouslyBlockedRun();
        assertEquals(JobWorkItemState.BLOCKED, blocked.state());
        var ready = store.resolveWorkItem(new ResolveWorkItemRequest(blocked.workItemId(), blocked.version(), "manual", WorkItemResolutionAction.RETRY,
                "核实可安全重试", "evidence", "operator"));
        assertEquals(JobWorkItemState.READY, ready.state());
        assertTrue(ready.unresolvedExecution());
        var retry = claim("retry");
        assertEquals(blocked.workItemId(), retry.context().shardRunId());
        assertEquals(2, retry.context().attemptNumber());

        store.reportAttempt(new ReportExecutionRequest(retry.context().attemptId(), "worker", ExecutionOutcome.FAILED, "failed", true));

        var work = store.findWorkItem(blocked.workItemId());
        assertEquals(JobWorkItemState.UNKNOWN, work.state());
        assertTrue(work.unresolvedExecution());
        assertTrue(store.claimShards(new ClaimWorkRequest("billing", "worker", "automatic-retry", testHandler("scan"), 1), Duration.ofSeconds(10)).isEmpty());
        assertEquals(List.of(ExecutionAttemptState.EXPIRED, ExecutionAttemptState.FAILED),
                store.queryAttempts(work.workItemId(), 0, 10).stream().map(attempt -> attempt.state()).toList());
        assertTrue(store.closeRun(work.runId(), store.findRun(work.runId()).version()));
        assertEquals(JobRunState.UNKNOWN, store.findRun(work.runId()).state());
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

    /**
     * 升级前 AFTER_FAILURE 失联会保存 BLOCKED；该完整历史快照是迁移兼容输入。
     * 新流程不再产生此后继，不能先执行新规则再改其结果来准备人工恢复。
     */
    private JobWorkItem insertPreviouslyBlockedRun() {
        store.createJob(new JobKey("billing", "recovery"), "scan", "input",
                new ExecutionPolicy(3, RecoveryMode.AFTER_FAILURE, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        String run = """
                {"runId":"historical-run","jobKey":{"application":"billing","name":"recovery"},
                 "definitionVersion":1,"handlerKey":"scan","parameters":"input",
                 "executionPolicy":{"maxAttempts":3,"replaySafe":false,"retryDelay":"PT0S","attemptTimeout":"PT1M",
                                    "runTimeout":null,"recoveryMode":"AFTER_FAILURE"},
                 "triggerId":"historical-trigger","scheduledAt":"2026-10-12T00:00:00Z","acceptedAt":"2026-10-12T00:00:00Z",
                 "state":"OPEN","cancelRequestedAt":null,"version":1,"sharding":{"count":1,"parameters":{}},
                 "handlerCapability":{"contractId":"test-v1","maxRecovery":"INCLUDING_UNCONFIRMED"}}
                """;
        String work = """
                {"workItemId":"historical-work","runId":"historical-run","workKey":"0","parameters":"input",
                 "state":"BLOCKED","currentAttemptId":null,"unresolvedExecution":true,"availableAt":"2026-10-12T00:00:00Z",
                 "version":3,"shard":{"index":0,"count":1,"parameter":null}}
                """;
        String attempt = """
                {"attemptId":"historical-attempt","workItemId":"historical-work","attemptNumber":1,"workerId":"old-worker",
                 "state":"EXPIRED","claimedAt":"2026-10-12T00:00:00Z","leaseExpiresAt":"2026-10-12T00:00:10Z",
                 "deadlineAt":"2026-10-12T00:01:00Z","finishedAt":"2026-10-12T00:00:10Z","detail":"授权到期"}
                """;
        jdbc.update("INSERT INTO simulation_record VALUES ('run', 'historical-run', ?)", run);
        jdbc.update("INSERT INTO simulation_record VALUES ('work', 'historical-work', ?)", work);
        jdbc.update("INSERT INTO simulation_record VALUES ('attempt', 'historical-attempt', ?)", attempt);
        return store.findWorkItem("historical-work");
    }
}
