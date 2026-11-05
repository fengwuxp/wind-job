package com.wind.tianshu;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import com.wind.tianshu.spi.model.AcceptJobRunRequest;
import com.wind.tianshu.spi.model.JobWorkInput;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * UNKNOWN 结束的是本轮调度，不确认业务结果或旧执行已经退出。
 *
 * @author wuxp
 * @since 2026-10-30
 */
class UnknownRunClosureTests extends AbstractJdbcTests {

    private static final JobKey KEY = new JobKey("billing", "unknown-closure");

    private static final Duration LEASE = Duration.ofSeconds(10);

    /** 已有业务写入但完成回报丢失，预算耗尽后可收尾；核实风险不能改写历史结果。 */
    @Test
    void testExpiredLastAttemptClosesUnknownAndRiskConfirmationDoesNotRewriteHistory() {
        declareTestHandler("scan");
        var server = new WindJobServer(store, clock, LEASE);
        server.createJob(KEY, "scan", "input", new ExecutionPolicy(1, true, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        var run = server.triggerJob(KEY, "first", null);
        var request = new ClaimWorkRequest(KEY.application(), "worker", "claim", testHandler("scan"), 1, true);
        var grant = server.claimShards(request).getFirst();
        server.startAttempt(grant.context().attemptId(), "worker", "start");
        jdbc.execute("CREATE TABLE unknown_closure_effect (id INTEGER PRIMARY KEY, applied INTEGER NOT NULL)");
        jdbc.update("INSERT INTO unknown_closure_effect VALUES (1, 1)");
        clock.advance(LEASE);
        var restarted = new WindJobServer(peer, clock, LEASE);
        restarted.reconcileOpenRuns(null, 10);

        var closed = restarted.findRun(run.runId());
        var work = restarted.queryWorkItems(run.runId(), null, 10).getFirst();
        var attempt = restarted.queryAttempts(work.workItemId(), 0, 10).getFirst();
        assertEquals(JobRunState.UNKNOWN, closed.state());
        assertEquals(JobWorkItemState.UNKNOWN, work.state());
        assertTrue(work.state().isTerminal());
        assertTrue(work.unresolvedExecution());
        assertEquals(ExecutionAttemptState.EXPIRED, attempt.state());
        assertEquals(1, jdbc.queryForObject("SELECT applied FROM unknown_closure_effect WHERE id = 1", Integer.class));
        restarted.reconcileOpenRuns(null, 10);
        assertEquals(closed, restarted.findRun(run.runId()));
        assertEquals(work, restarted.queryWorkItems(run.runId(), null, 10).getFirst());
        var next = restarted.triggerJob(KEY, "next", null);
        assertNotNull(next);
        assertThrows(SchedulerException.class, () -> restarted.report(new ReportExecutionRequest(attempt.attemptId(), "worker", ExecutionOutcome.SUCCEEDED, "迟到")));
        assertThrows(SchedulerException.class, () -> restarted.resolveWorkItem(new ResolveWorkItemRequest(work.workItemId(), work.version(), "retry",
                WorkItemResolutionAction.RETRY, "重试", "依据", "operator")));

        var confirmation = new ResolveWorkItemRequest(work.workItemId(), work.version(), "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE,
                "已停止旧实例并核实下游", "case-1", "operator");
        var confirmed = restarted.resolveWorkItem(confirmation);
        assertFalse(confirmed.unresolvedExecution());
        assertEquals(JobWorkItemState.UNKNOWN, confirmed.state());
        assertEquals(confirmed, restarted.resolveWorkItem(confirmation));
        assertEquals(closed, restarted.findRun(run.runId()));
        assertEquals(attempt, restarted.queryAttempts(work.workItemId(), 0, 10).getFirst());
        assertNotNull(restarted.triggerJob(KEY, "next", null));
        assertEquals(JobRunState.OPEN, restarted.queryRuns(KEY, null, 10).stream().filter(value -> !value.runId().equals(run.runId())).findFirst().orElseThrow().state());
    }

    /** 未确认回报在最后预算处结束本轮，重放不改结果及风险。 */
    @Test
    void testLastUnconfirmedReportClosesAndReplays() {
        var server = new WindJobServer(store, clock, LEASE);
        var run = createRun(server, 1, null, 1, RecoveryMode.INCLUDING_UNCONFIRMED);
        var grant = claimStarted(server, "first");
        var report = new ReportExecutionRequest(grant.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "下游结果未知");
        server.report(report);
        var work = server.queryWorkItems(run.runId(), null, 10).getFirst();
        assertEquals(JobWorkItemState.UNKNOWN, work.state());
        assertEquals(JobRunState.UNKNOWN, server.findRun(run.runId()).state());
        assertTrue(work.unresolvedExecution());
        assertEquals(ExecutionAttemptState.UNCONFIRMED, store.findAttempt(grant.context().attemptId()).state());
        clock.advance(Duration.ofMinutes(2));
        server.report(report);
        assertEquals(work, server.queryWorkItems(run.runId(), null, 10).getFirst());
        assertEquals(1, server.queryAttempts(work.workItemId(), 0, 10).size());
    }

    /** 预算尚有余额但运行已超期，失联结果不能伪装成明确失败。 */
    @Test
    void testRunDeadlineStopsUnknownEvenWithBudgetRemaining() {
        var server = new WindJobServer(store, clock, LEASE);
        var run = createRun(server, 3, Duration.ofSeconds(5), 1, RecoveryMode.INCLUDING_UNCONFIRMED);
        var grant = claimStarted(server, "first");
        clock.advance(Duration.ofSeconds(5));
        server.reconcileOpenRuns(null, 10);
        assertEquals(JobRunState.UNKNOWN, server.findRun(run.runId()).state());
        assertTrue(store.findWorkItem(grant.context().shardRunId()).unresolvedExecution());
        assertEquals(1, server.queryAttempts(grant.context().shardRunId(), 0, 10).size());
    }

    /** READY 已含旧未知，取消只能结束本轮调度，不能确认业务取消成功。 */
    @Test
    void testCancellationOfWaitingRetryClosesUnknown() {
        var server = new WindJobServer(store, clock, LEASE);
        var run = createRun(server, 3, null, 1, RecoveryMode.INCLUDING_UNCONFIRMED);
        var first = claimStarted(server, "first");
        clock.advance(LEASE);
        server.reconcileOpenRuns(null, 10);
        assertEquals(JobWorkItemState.READY, store.findWorkItem(first.context().shardRunId()).state());
        server.cancelRun(run.runId());
        assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
        server.reconcileOpenRuns(null, 10);
        assertEquals(JobRunState.UNKNOWN, server.findRun(run.runId()).state());
        assertEquals(JobWorkItemState.UNKNOWN, store.findWorkItem(first.context().shardRunId()).state());
        assertTrue(store.findWorkItem(first.context().shardRunId()).unresolvedExecution());
    }

    /** 当前重试未开始的释放不能消除更早的未知执行，取消后仍以 UNKNOWN 收尾。 */
    @Test
    void testUnstartedRetryReleaseKeepsEarlierUnknownResult() {
        var server = new WindJobServer(store, clock, LEASE);
        var run = createRun(server, 3, null, 1, RecoveryMode.INCLUDING_UNCONFIRMED);
        var first = claimStarted(server, "first");
        clock.advance(LEASE);
        server.reconcileOpenRuns(null, 10);
        var retry = server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "retry", testHandler("scan"), 1, true)).getFirst();
        server.cancelRun(run.runId());
        assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
        server.releaseNotStarted(retry.context().attemptId(), "worker", "release", "收到取消且未请求开始");
        server.reconcileOpenRuns(null, 10);
        assertEquals(JobRunState.UNKNOWN, server.findRun(run.runId()).state());
        assertTrue(store.findWorkItem(first.context().shardRunId()).unresolvedExecution());
        assertEquals(List.of(ExecutionAttemptState.EXPIRED, ExecutionAttemptState.REJECTED),
                server.queryAttempts(first.context().shardRunId(), 0, 10).stream().map(value -> value.state()).toList());
    }

    /** 已发许可的重试协作退出仍须保留前次未知；退出确认仅描述当前尝试。 */
    @Test
    void testStoppedRetryReportKeepsEarlierUnknownResult() {
        var server = new WindJobServer(store, clock, LEASE);
        var run = createRun(server, 3, null, 1, RecoveryMode.INCLUDING_UNCONFIRMED);
        var first = claimStarted(server, "first");
        clock.advance(LEASE);
        server.reconcileOpenRuns(null, 10);
        var retry = claimStarted(server, "retry");
        server.cancelRun(run.runId());
        server.report(new ReportExecutionRequest(retry.context().attemptId(), "worker", ExecutionOutcome.STOPPED, "当前尝试已退出"));
        assertEquals(JobRunState.UNKNOWN, server.findRun(run.runId()).state());
        assertTrue(store.findWorkItem(first.context().shardRunId()).unresolvedExecution());
        assertEquals(ExecutionAttemptState.CANCELLED, store.findAttempt(retry.context().attemptId()).state());
    }

    /** 混合结果只在全部片结束后汇总 UNKNOWN；JSON 往返不能丢失该事实。 */
    @Test
    void testMixedShardResultsWaitForEveryShardBeforeClosingUnknown() {
        var server = new WindJobServer(store, clock, LEASE);
        var run = createRun(server, 1, null, 3, RecoveryMode.INCLUDING_UNCONFIRMED);
        var grants = server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "batch", testHandler("scan"), 3, true));
        for (var grant : grants) {
            server.startAttempt(grant.context().attemptId(), "worker", "start-" + grant.context().shardIndex());
        }
        server.report(new ReportExecutionRequest(grants.get(0).context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "未知"));
        server.report(new ReportExecutionRequest(grants.get(1).context().attemptId(), "worker", ExecutionOutcome.FAILED, "失败"));
        assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
        server.report(new ReportExecutionRequest(grants.get(2).context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, "成功"));
        var closed = server.findRun(run.runId());
        var unknown = store.findWorkItem(grants.getFirst().context().shardRunId());
        assertEquals(JobRunState.UNKNOWN, closed.state());
        assertEquals(closed, mapper.readValue(mapper.writeValueAsString(closed), JobRun.class));
        assertEquals(unknown, mapper.readValue(mapper.writeValueAsString(unknown), JobWorkItem.class));
        assertEquals(JobWorkItemState.FAILED, store.findWorkItem(grants.get(1).context().shardRunId()).state());
        assertEquals(JobWorkItemState.SUCCEEDED, store.findWorkItem(grants.get(2).context().shardRunId()).state());
    }

    /** 不允许未知恢复时结束本轮而不重试，未知事实仍保留。 */
    @Test
    void testFailureOnlyPolicyEndsUnknownWithoutRetryingThisRun() {
        var server = new WindJobServer(store, clock, LEASE);
        var run = createRun(server, 1, null, 1, RecoveryMode.AFTER_FAILURE);
        var grant = claimStarted(server, "first");
        server.report(new ReportExecutionRequest(grant.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "未知"));
        assertEquals(JobRunState.UNKNOWN, server.findRun(run.runId()).state());
        assertEquals(JobWorkItemState.UNKNOWN, store.findWorkItem(grant.context().shardRunId()).state());
    }

    /** 不可重试失败即使仍有预算也结束本轮，不能抹去更早未知。 */
    @Test
    void testNonRetryableFailureEndsThisRunAndKeepsEarlierUnknown() {
        var server = new WindJobServer(store, clock, LEASE);
        var run = createRun(server, 3, null, 1, RecoveryMode.INCLUDING_UNCONFIRMED);
        var first = claimStarted(server, "first");
        clock.advance(LEASE);
        server.reconcileOpenRuns(null, 10);
        var retry = claimStarted(server, "retry");
        server.report(new ReportExecutionRequest(retry.context().attemptId(), "worker", ExecutionOutcome.FAILED, "不可重试", false));
        assertEquals(JobRunState.UNKNOWN, server.findRun(run.runId()).state());
        assertEquals(JobWorkItemState.UNKNOWN, store.findWorkItem(first.context().shardRunId()).state());
        assertTrue(store.findWorkItem(first.context().shardRunId()).unresolvedExecution());
    }

    /** 本次从未取得开始许可且没有历史未知时，期限到达不制造 UNKNOWN。 */
    @Test
    void testNeverStartedGrantAtDeadlineDoesNotInventUnknownResult() {
        var server = new WindJobServer(store, clock, LEASE);
        var run = createRun(server, 3, Duration.ofSeconds(5), 1, RecoveryMode.INCLUDING_UNCONFIRMED);
        var grant = server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "grant", testHandler("scan"), 1, true)).getFirst();
        clock.advance(Duration.ofSeconds(5));
        server.reconcileOpenRuns(null, 10);
        assertEquals(JobRunState.FAILED, server.findRun(run.runId()).state());
        assertFalse(store.findWorkItem(grant.context().shardRunId()).unresolvedExecution());
        assertEquals(ExecutionAttemptState.REJECTED, store.findAttempt(grant.context().attemptId()).state());
    }

    /** 旧任意工作协议保持原语义，不把其历史隐式迁成正式分片运行。 */
    @Test
    void testLegacyArbitraryWorkKeepsBlockedRecovery() {
        declareTestHandler("scan");
        var definition = store.createJob(KEY, "scan", "input", new ExecutionPolicy(1, true, Duration.ZERO, Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = store.acceptRun(new AcceptJobRunRequest(definition, "old", NOW, List.of(new JobWorkInput("legacy", "input"))));
        var assignment = store.claim(new ClaimWorkRequest(KEY.application(), "worker", "claim", testHandler("scan"), 1), LEASE).getFirst();
        clock.advance(LEASE);
        new WindJobServer(peer, clock, LEASE).reconcileOpenRuns(null, 10);
        assertEquals(JobRunState.OPEN, store.findRun(run.runId()).state());
        assertEquals(JobWorkItemState.BLOCKED, store.findWorkItem(assignment.context().workItemId()).state());
    }

    /** 模拟适配同样保留原 UNKNOWN；风险核实交错时，改判须新依据且旧请求不能覆盖新结论。 */
    @Test
    void testBusinessConfirmationAndCorrectionPreserveUnknownHistory() {
        var server = new WindJobServer(store, clock, LEASE);
        var run = createRun(server, 1, null, 1, RecoveryMode.NONE);
        var grant = claimStarted(server, "first");
        server.report(new ReportExecutionRequest(grant.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "结果未知"));
        var closed = server.findRun(run.runId());
        var original = store.findWorkItem(grant.context().shardRunId());
        var attempt = store.findAttempt(grant.context().attemptId());
        var first = new ResolveWorkItemRequest(original.workItemId(), original.version(), "success", WorkItemResolutionAction.CONFIRM_SUCCEEDED,
                "核对业务记录", "case-1#v1", "operator");
        var confirmed = server.resolveWorkItem(first);
        var safe = server.resolveWorkItem(new ResolveWorkItemRequest(confirmed.workItemId(), confirmed.version(), "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE,
                "隔离旧执行", "isolation-1", "operator"));
        var rejected = new ResolveWorkItemRequest(safe.workItemId(), safe.version(), "bad-correction", WorkItemResolutionAction.CONFIRM_FAILED,
                "重新核对", "case-1#v1", "operator");
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class, () -> server.resolveWorkItem(rejected)).getError());
        var correction = new ResolveWorkItemRequest(safe.workItemId(), safe.version(), "correction", WorkItemResolutionAction.CONFIRM_FAILED,
                "发现新的业务依据", "case-1#v2", "operator");
        var corrected = server.resolveWorkItem(correction);
        assertEquals(JobWorkItemState.UNKNOWN, corrected.state());
        assertFalse(corrected.unresolvedExecution());
        assertEquals(original.version() + 3, corrected.version());
        assertEquals(confirmed, server.resolveWorkItem(first));
        assertEquals(corrected, peer.findWorkItem(original.workItemId()));
        var lastPage = server.queryWorkItemResolutions(original.workItemId(), safe.version(), 1);
        assertEquals(1, lastPage.size());
        assertEquals(correction, lastPage.getFirst().request());
        assertEquals(corrected, lastPage.getFirst().result());
        assertEquals(3, server.queryWorkItemResolutions(original.workItemId(), 0, 10).size());
        assertEquals(closed, server.findRun(run.runId()));
        assertEquals(attempt, store.findAttempt(grant.context().attemptId()));
    }

    /** 回执插入失败时，后验核实及版本一并回滚；原请求在存储恢复后可以重新接受。 */
    @Test
    void testBusinessConfirmationRollbackPreservesOriginalUnknownFacts() {
        var server = new WindJobServer(store, clock, LEASE);
        var run = createRun(server, 1, null, 1, RecoveryMode.NONE);
        var grant = claimStarted(server, "first");
        server.report(new ReportExecutionRequest(grant.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "结果未知"));
        var closed = server.findRun(run.runId());
        var original = store.findWorkItem(grant.context().shardRunId());
        var request = new ResolveWorkItemRequest(original.workItemId(), original.version(), "confirm", WorkItemResolutionAction.CONFIRM_SUCCEEDED,
                "核对业务记录", "case-1", "operator");
        jdbc.execute("ALTER TABLE simulation_record ADD CONSTRAINT reject_business_resolution CHECK (record_kind <> 'resolution')");
        try {
            assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class, () -> server.resolveWorkItem(request)).getError());
            assertEquals(original, peer.findWorkItem(original.workItemId()));
            assertTrue(server.queryWorkItemResolutions(original.workItemId(), 0, 10).isEmpty());
            assertEquals(closed, server.findRun(run.runId()));
        } finally {
            jdbc.execute("ALTER TABLE simulation_record DROP CONSTRAINT reject_business_resolution");
        }
        var confirmed = server.resolveWorkItem(request);
        assertEquals(JobWorkItemState.UNKNOWN, confirmed.state());
        assertEquals(original.version() + 1, confirmed.version());
        assertEquals(1, server.queryWorkItemResolutions(original.workItemId(), 0, 10).size());
    }

    private JobRun createRun(WindJobServer server, int attempts, Duration timeout, int shards, RecoveryMode mode) {
        declareTestHandler("scan");
        server.createJob(KEY, "scan", "input", new ExecutionPolicy(attempts, mode, Duration.ZERO, Duration.ofMinutes(1), timeout),
                JobDefinitionState.ENABLED, new Sharding(shards, Map.of()));
        return server.triggerJob(KEY, "first", null);
    }

    private ShardExecutionAssignment claimStarted(WindJobServer server, String id) {
        var grant = server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", id, testHandler("scan"), 1, true)).getFirst();
        server.startAttempt(grant.context().attemptId(), "worker", "start-" + id);
        return grant;
    }

}
