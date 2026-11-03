package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.MisfirePolicy;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.RunTriggerType;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.model.request.UpdateJobRequest;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.ObjectNode;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 固定分片的同轮互斥、未知收尾及后续周期验收，使用真实 Server/Worker 和测试 H2 Store。
 * 业务条件更新只说明样例的重复处理保护，不承诺跨系统副作用恰好一次。
 *
 * @author wuxp
 * @since 2026-11-01
 */
class NextCycleSchedulingTests extends AbstractJdbcTests {

    private static final JobKey KEY = new JobKey("billing", "next-cycle");

    private static final Duration LEASE = Duration.ofSeconds(10);

    private static final JobSchedule SCHEDULE = new JobSchedule("0 * * * * *", "UTC", MisfirePolicy.FIRE_ONCE);

    private WindJobServer server;

    private HandlerCapability capability;

    @BeforeEach
    void prepareServer() {
        server = new WindJobServer(store, clock, LEASE);
    }

    /** NONE 执行部分写入后失联，下一 cron 的真实 Worker 只处理剩余行，旧未知事实不被成功覆盖。 */
    @Test
    void testNoneExpiryAllowsNextCronWorkerToProcessRemainingRows() throws Exception {
        createScheduledJob(RecoveryMode.NONE, 3);
        jdbc.execute("DROP TABLE IF EXISTS next_cycle_business");
        jdbc.execute("CREATE TABLE next_cycle_business (id INTEGER PRIMARY KEY, business_scope VARCHAR(32), processed INTEGER NOT NULL)");
        for (int id = 0; id < 4; id++) {
            jdbc.update("INSERT INTO next_cycle_business VALUES (?, 'old-input', 0)", id);
        }
        jdbc.update("INSERT INTO next_cycle_business VALUES (4, 'another-input', 0)");
        JobRun first = server.triggerJob(KEY, "first", null);
        var lost = claimStarted("lost");
        jdbc.update("UPDATE next_cycle_business SET processed = processed + 1 WHERE id < 2 AND processed = 0");
        clock.advance(LEASE);
        var restarted = new WindJobServer(peer, clock, LEASE);
        restarted.reconcileOpenRuns(null, 10);

        JobRun closed = restarted.findRun(first.runId());
        JobWorkItem unknown = store.findWorkItem(lost.context().shardRunId());
        var expired = store.findAttempt(lost.context().attemptId());
        assertEquals(JobRunState.UNKNOWN, closed.state());
        assertEquals(JobWorkItemState.UNKNOWN, unknown.state());
        assertTrue(unknown.unresolvedExecution());
        assertEquals(ExecutionAttemptState.EXPIRED, expired.state());
        assertEquals(List.of(1, 1, 0, 0, 0), jdbc.queryForList("SELECT processed FROM next_cycle_business ORDER BY id", Integer.class));

        clock.set(NOW.plusSeconds(60));
        restarted.scanScheduledJobs(null, 10);
        assertEquals(2, restarted.queryRuns(KEY, null, 10).size());
        JobRun next = restarted.queryRuns(KEY, null, 10).stream().filter(run -> !run.runId().equals(first.runId())).findFirst().orElseThrow();
        assertEquals(RunTriggerType.SCHEDULED, next.trigger());
        assertEquals(NOW.plusSeconds(60), next.scheduledAt());
        HandlerBinding<String> binding = new HandlerBinding<>("scan", capability, value -> value, (scope, execution) -> {
            execution.checkActive();
            jdbc.update("UPDATE next_cycle_business SET processed = processed + 1 WHERE business_scope = ? AND processed = 0", scope);
        });
        var worker = new WindJobWorker(restarted, KEY.application(), "next-worker", List.of(binding), 1,
                Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            await(() -> restarted.findRun(next.runId()).state() == JobRunState.SUCCEEDED);
            assertEquals(List.of(1, 1, 1, 1, 0), jdbc.queryForList("SELECT processed FROM next_cycle_business ORDER BY id", Integer.class));
            assertEquals(closed, restarted.findRun(first.runId()));
            assertEquals(unknown, store.findWorkItem(unknown.workItemId()));
            assertEquals(List.of(expired), restarted.queryAttempts(unknown.workItemId(), 0, 10));
            JobWorkItem completed = restarted.queryWorkItems(next.runId(), null, 10).getFirst();
            assertEquals(JobWorkItemState.SUCCEEDED, completed.state());
            assertFalse(completed.unresolvedExecution());
            assertEquals(1, restarted.queryAttempts(completed.workItemId(), 0, 10).size());
        } finally {
            worker.shutdown(Duration.ofSeconds(1));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    /** AFTER_FAILURE 仍有预算时也不能重试未知结果；下一周期获得自己的首次尝试。 */
    @Test
    void testFailureOnlyUnknownStopsThisRunAndAllowsNextCycle() {
        createScheduledJob(RecoveryMode.AFTER_FAILURE, 3);
        JobRun first = server.triggerJob(KEY, "first", null);
        var lost = claimStarted("first");
        server.report(new ReportExecutionRequest(lost.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "业务结果未知"));

        assertEquals(JobRunState.UNKNOWN, server.findRun(first.runId()).state());
        assertEquals(JobWorkItemState.UNKNOWN, store.findWorkItem(lost.context().shardRunId()).state());
        assertTrue(server.claimShards(claimRequest("no-same-run-retry")).isEmpty());
        clock.set(NOW.plusSeconds(60));
        server.scanScheduledJobs(null, 10);
        var next = claimStarted("next");
        assertNotEquals(first.runId(), next.context().runId());
        assertEquals(1, next.context().attemptNumber());
        server.report(new ReportExecutionRequest(next.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null));
        assertEquals(JobRunState.SUCCEEDED, server.findRun(next.context().runId()).state());
        assertEquals(List.of(ExecutionAttemptState.UNCONFIRMED), server.queryAttempts(lost.context().shardRunId(), 0, 10)
                .stream().map(attempt -> attempt.state()).toList());
        assertTrue(store.findWorkItem(lost.context().shardRunId()).unresolvedExecution());
    }

    /** INCLUDING_UNCONFIRMED 的预算用于同一轮；READY 仍互斥，取消收尾后才允许补偿周期。 */
    @Test
    void testUnknownRecoveryKeepsRunExclusiveUntilItStops() {
        createScheduledJob(RecoveryMode.INCLUDING_UNCONFIRMED, 3);
        JobRun first = server.triggerJob(KEY, "first", null);
        var lost = claimStarted("first");
        clock.advance(LEASE);
        server.reconcileOpenRuns(null, 10);
        assertEquals(JobWorkItemState.READY, store.findWorkItem(lost.context().shardRunId()).state());
        var retry = claimStarted("retry");
        assertEquals(first.runId(), retry.context().runId());
        assertEquals(lost.context().shardRunId(), retry.context().shardRunId());
        assertEquals(2, retry.context().attemptNumber());
        server.report(new ReportExecutionRequest(retry.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "仍未知"));
        assertEquals(JobWorkItemState.READY, store.findWorkItem(lost.context().shardRunId()).state());
        assertEquals(JobRunState.OPEN, server.findRun(first.runId()).state());
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> server.triggerJob(KEY, "too-early", null)).getError());
        clock.set(NOW.plusSeconds(60));
        server.scanScheduledJobs(null, 10);
        assertEquals(1, server.queryRuns(KEY, null, 10).size());

        server.cancelRun(first.runId());
        server.reconcileOpenRuns(null, 10);
        assertEquals(JobRunState.UNKNOWN, server.findRun(first.runId()).state());
        assertTrue(store.findWorkItem(lost.context().shardRunId()).unresolvedExecution());
        server.scanScheduledJobs(null, 10);
        assertEquals(2, server.queryRuns(KEY, null, 10).size());
        assertEquals(2, server.queryAttempts(lost.context().shardRunId(), 0, 10).size());
    }

    /** 有效授权与尚未扫描的过期授权都不能绕过 OPEN；扫描恢复并收尾后才释放下一轮。 */
    @Test
    void testActiveAndUnreconciledExpiredAttemptsBlockNewRuns() {
        server = new WindJobServer(store, clock, Duration.ofMinutes(2));
        createScheduledJob(RecoveryMode.NONE, 1);
        JobRun first = server.triggerJob(KEY, "first", null);
        var active = claimStarted("first");
        clock.set(NOW.plusSeconds(60));
        server.scanScheduledJobs(null, 10);
        assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(active.context().attemptId()).state());
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> server.triggerJob(KEY, "while-active", null)).getError());
        assertEquals(1, server.queryRuns(KEY, null, 10).size());

        clock.set(NOW.plusSeconds(120));
        server.scanScheduledJobs(null, 10);
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> server.triggerJob(KEY, "before-expiry-scan", null)).getError());
        assertEquals(JobRunState.OPEN, server.findRun(first.runId()).state());
        assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(active.context().attemptId()).state());
        assertEquals(1, server.queryRuns(KEY, null, 10).size());

        server.reconcileOpenRuns(null, 10);
        assertEquals(JobRunState.UNKNOWN, server.findRun(first.runId()).state());
        server.scanScheduledJobs(null, 10);
        assertEquals(2, server.queryRuns(KEY, null, 10).size());
    }

    /** UNKNOWN 收尾后，两个 Store 的手动/计划竞争只建立一轮；受理回执及重复扫描不增加运行。 */
    @Test
    void testManualAndScheduledAcceptanceCompeteAtomicallyAndReplay() throws Exception {
        JobDefinition definition = createScheduledJob(RecoveryMode.INCLUDING_UNCONFIRMED, 1);
        JobRun first = server.triggerJob(KEY, "first", null);
        var lost = claimStarted("first");
        server.report(new ReportExecutionRequest(lost.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "未知"));
        assertEquals(JobRunState.UNKNOWN, server.findRun(first.runId()).state());
        clock.set(NOW.plusSeconds(60));
        var other = new WindJobServer(peer, clock, LEASE);
        var ready = new CountDownLatch(2);
        var go = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var manualFuture = pool.submit(() -> {
                ready.countDown();
                go.await();
                try {
                    return other.triggerJob(KEY, "competing-manual", null);
                } catch (SchedulerException failure) {
                    assertEquals(SchedulerError.STATE_CONFLICT, failure.getError());
                    return null;
                }
            });
            var scheduledFuture = pool.submit(() -> {
                ready.countDown();
                go.await();
                return store.acceptScheduledRun(KEY, definition.version());
            });
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            go.countDown();
            JobRun manual = manualFuture.get(5, TimeUnit.SECONDS);
            JobRun scheduled = scheduledFuture.get(5, TimeUnit.SECONDS);
            if (manual != null) {
                assertNull(scheduled);
                assertEquals(manual, other.triggerJob(KEY, "competing-manual", null));
            } else {
                assertNotNull(scheduled);
                assertEquals(RunTriggerType.SCHEDULED, scheduled.trigger());
                assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                        () -> other.triggerJob(KEY, "competing-manual", null)).getError());
            }
            server.scanScheduledJobs(null, 10);
            other.scanScheduledJobs(null, 10);
            assertEquals(2, server.queryRuns(KEY, null, 10).size());
            assertEquals(1, server.queryRuns(KEY, null, 10).stream().filter(run -> run.state() == JobRunState.OPEN).count());
            assertEquals(first.runId(), other.triggerJob(KEY, "first", null).runId());
            assertTrue(store.findWorkItem(lost.context().shardRunId()).unresolvedExecution());
        } finally {
            go.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    /** 下一轮成功后拒绝旧尝试迟到回报，旧 UNKNOWN、EXPIRED 和新结果均不可被改写。 */
    @Test
    void testLateOldReportCannotRewriteEitherRun() {
        createScheduledJob(RecoveryMode.INCLUDING_UNCONFIRMED, 1);
        JobRun first = server.triggerJob(KEY, "first", null);
        var lost = claimStarted("first");
        clock.advance(LEASE);
        server.reconcileOpenRuns(null, 10);
        JobRun closed = server.findRun(first.runId());
        JobWorkItem unknown = store.findWorkItem(lost.context().shardRunId());
        var expired = store.findAttempt(lost.context().attemptId());
        JobRun next = server.triggerJob(KEY, "next", null);
        var nextGrant = server.claimShards(claimRequest("next")).getFirst();
        assertEquals(List.of(nextGrant), server.claimShards(claimRequest("next")));
        server.startAttempt(nextGrant.context().attemptId(), "worker", "start-next");
        assertEquals(next.runId(), nextGrant.context().runId());
        server.report(new ReportExecutionRequest(nextGrant.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null));
        JobRun succeeded = server.findRun(next.runId());
        JobWorkItem completed = store.findWorkItem(nextGrant.context().shardRunId());

        assertEquals(JobRunState.UNKNOWN, closed.state());
        assertEquals(JobRunState.SUCCEEDED, succeeded.state());
        assertEquals(SchedulerError.EXECUTION_EXPIRED, assertThrows(SchedulerException.class,
                () -> server.report(new ReportExecutionRequest(lost.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, "旧节点迟到"))).getError());
        assertEquals(closed, server.findRun(first.runId()));
        assertEquals(unknown, store.findWorkItem(unknown.workItemId()));
        assertEquals(expired, store.findAttempt(expired.attemptId()));
        assertEquals(succeeded, server.findRun(next.runId()));
        assertEquals(completed, store.findWorkItem(completed.workItemId()));
    }

    /** 终态未知经 JSON 回读、处理器契约与参数配置变更后仍只是历史，不成为新的跨轮许可判断。 */
    @Test
    void testClosedUnknownSurvivesJsonAndConfigurationChangesWithoutVetoingNextRun() {
        JobDefinition definition = createScheduledJob(RecoveryMode.INCLUDING_UNCONFIRMED, 1);
        JobRun first = server.triggerJob(KEY, "first", null);
        var lost = claimStarted("first");
        server.report(new ReportExecutionRequest(lost.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "未知"));
        JobRun closed = server.findRun(first.runId());
        JobWorkItem unknown = store.findWorkItem(lost.context().shardRunId());
        assertEquals(closed, mapper.readValue(mapper.writeValueAsString(closed), JobRun.class));
        assertEquals(unknown, mapper.readValue(mapper.writeValueAsString(unknown), JobWorkItem.class));
        var nextCapability = new HandlerCapability("scan-v2", RecoveryMode.NONE);
        server.declareHandler(KEY.application(), "scan-v2", nextCapability);
        var nextSpec = new JobSpec("scan-v2", "changed-input", policy(RecoveryMode.NONE, 1), new Sharding(2, Map.of()), SCHEDULE);
        JobDefinition updated = server.updateJob(new UpdateJobRequest(KEY, definition.version(), "change", nextSpec, "operator", "修改后续任务"));
        var restarted = new WindJobServer(peer, clock, LEASE);
        clock.set(NOW.plusSeconds(60));
        restarted.scanScheduledJobs(null, 10);

        assertEquals(2, restarted.queryRuns(KEY, null, 10).size());
        JobRun next = restarted.queryRuns(KEY, null, 10).stream().filter(run -> !run.runId().equals(first.runId())).findFirst().orElseThrow();
        assertEquals(updated.version(), next.definitionVersion());
        assertEquals("scan-v2", next.handlerKey());
        assertEquals(nextCapability, next.handlerCapability());
        assertEquals("changed-input", next.parameters());
        assertEquals(2, next.sharding().count());
        assertEquals(closed, restarted.findRun(first.runId()));
        assertEquals(unknown, peer.findWorkItem(unknown.workItemId()));
        assertTrue(unknown.unresolvedExecution());
        assertEquals(1, restarted.queryAttempts(unknown.workItemId(), 0, 10).size());
    }

    /** 预存的旧正式分片 BLOCKED 保持 OPEN，扫描不能自动迁移；有据人工处置仍是恢复出口。 */
    @Test
    void testStoredBlockedSnapshotIsNotAutomaticallyMigrated() {
        createScheduledJob(RecoveryMode.NONE, 1);
        insertOldBlockedSnapshot();
        var restarted = new WindJobServer(peer, clock, LEASE);
        JobRun oldRun = restarted.findRun("old-blocked-run");
        JobWorkItem oldWork = peer.findWorkItem("old-blocked-work");
        var oldAttempt = peer.findAttempt("old-expired-attempt");
        assertEquals(JobRunState.OPEN, oldRun.state());
        assertEquals(RecoveryMode.NONE, oldRun.executionPolicy().recoveryMode());
        assertNotNull(oldRun.sharding());
        assertEquals(JobWorkItemState.BLOCKED, oldWork.state());
        assertTrue(oldWork.unresolvedExecution());
        clock.set(NOW.plusSeconds(60));
        restarted.reconcileOpenRuns(null, 10);
        restarted.scanScheduledJobs(null, 10);
        restarted.reconcileOpenRuns(null, 10);

        assertEquals(oldRun, restarted.findRun(oldRun.runId()));
        assertEquals(oldWork, peer.findWorkItem(oldWork.workItemId()));
        assertEquals(List.of(oldAttempt), restarted.queryAttempts(oldWork.workItemId(), 0, 10));
        assertEquals(1, restarted.queryRuns(KEY, null, 10).size());
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> restarted.triggerJob(KEY, "blocked", null)).getError());

        var resolution = new ResolveWorkItemRequest(oldWork.workItemId(), oldWork.version(), "confirm-failure",
                WorkItemResolutionAction.CONFIRM_FAILED, "已核实业务未完成", "case-old-blocked", "operator");
        JobWorkItem resolved = restarted.resolveWorkItem(resolution);
        assertEquals(JobWorkItemState.FAILED, resolved.state());
        assertEquals(resolved, restarted.resolveWorkItem(resolution));
        restarted.reconcileOpenRuns(null, 10);
        assertEquals(JobRunState.FAILED, restarted.findRun(oldRun.runId()).state());
        assertEquals(oldAttempt, peer.findAttempt(oldAttempt.attemptId()));
    }

    /** 同轮恢复成功也可能保留更早未知；SUCCEEDED 历史不能再封锁下一轮。 */
    @Test
    void testSuccessfulRecoveryWithEarlierUnknownAllowsAnotherRun() {
        createScheduledJob(RecoveryMode.INCLUDING_UNCONFIRMED, 3);
        var first = server.triggerJob(KEY, "first", null);
        var lost = claimStarted("first");
        clock.advance(LEASE);
        server.reconcileOpenRuns(null, 10);
        var recovered = claimStarted("recovered");
        server.report(new ReportExecutionRequest(recovered.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, "完成"));
        var history = store.findWorkItem(lost.context().shardRunId());
        assertEquals(JobRunState.SUCCEEDED, server.findRun(first.runId()).state());
        assertTrue(history.unresolvedExecution());
        var next = server.triggerJob(KEY, "next", null);
        var grant = claimStarted("next");
        assertEquals(next.runId(), grant.context().runId());
        server.report(new ReportExecutionRequest(grant.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, "完成"));
        assertEquals(JobRunState.SUCCEEDED, server.findRun(next.runId()).state());
        assertEquals(history, store.findWorkItem(history.workItemId()));
    }

    /** 一片未知不代表整轮结束，另一片仍持有授权时继续阻挡后续轮次。 */
    @Test
    void testUnknownShardDoesNotReleaseRunWithAnotherAuthorizedShard() {
        var job = createScheduledJob(RecoveryMode.NONE, 1);
        server.updateJob(new UpdateJobRequest(KEY, job.version(), "shards",
                new JobSpec("scan", "old-input", policy(RecoveryMode.NONE, 1), new Sharding(2, Map.of()), SCHEDULE), "operator", "两片"));
        var first = server.triggerJob(KEY, "first", null);
        var grants = server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "batch", Map.of("scan", capability), 2, true));
        var unknown = grants.getFirst();
        var remaining = grants.getLast();
        server.startAttempt(unknown.context().attemptId(), "worker", "first-start");
        server.report(new ReportExecutionRequest(unknown.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "未知"));
        assertEquals(JobRunState.OPEN, server.findRun(first.runId()).state());
        assertEquals(ExecutionAttemptState.GRANTED, store.findAttempt(remaining.context().attemptId()).state());
        assertThrows(SchedulerException.class, () -> server.triggerJob(KEY, "next", null));
        server.startAttempt(remaining.context().attemptId(), "worker", "second-start");
        server.report(new ReportExecutionRequest(remaining.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, "完成"));
        assertEquals(JobRunState.UNKNOWN, server.findRun(first.runId()).state());
        assertNotNull(server.triggerJob(KEY, "next", null));
    }

    /** 导入的旧任意工作历史仍按旧协议核实，不能因为当前定义已是固定分片便追认迁移。 */
    @Test
    void testEndedArbitraryWorkHistoryStillRequiresLegacyRiskConfirmation() {
        createScheduledJob(RecoveryMode.NONE, 1);
        insertOldBlockedSnapshot();
        var oldRunJson = (ObjectNode) mapper.valueToTree(server.findRun("old-blocked-run"));
        oldRunJson.remove("sharding");
        oldRunJson.put("state", "ABANDONED");
        var oldWorkJson = (ObjectNode) mapper.valueToTree(store.findWorkItem("old-blocked-work"));
        oldWorkJson.remove("shard");
        oldWorkJson.put("state", "ABANDONED");
        jdbc.update("UPDATE simulation_record SET record_value = ? WHERE record_kind = 'run' AND record_key = 'old-blocked-run'", oldRunJson.toString());
        jdbc.update("UPDATE simulation_record SET record_value = ? WHERE record_kind = 'work' AND record_key = 'old-blocked-work'", oldWorkJson.toString());
        var oldRun = server.findRun("old-blocked-run");
        var oldWork = store.findWorkItem("old-blocked-work");
        assertNull(oldRun.sharding());
        assertThrows(SchedulerException.class, () -> server.triggerJob(KEY, "next", null));
        server.resolveWorkItem(new ResolveWorkItemRequest(oldWork.workItemId(), oldWork.version(), "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE,
                "核实旧协议执行已结束且无冲突", "legacy-case", "operator"));
        assertNotNull(server.triggerJob(KEY, "next", null));
        assertEquals(oldRun, server.findRun(oldRun.runId()));
        assertEquals(JobWorkItemState.ABANDONED, store.findWorkItem(oldWork.workItemId()).state());
        assertEquals(ExecutionAttemptState.EXPIRED, store.findAttempt("old-expired-attempt").state());
    }

    private JobDefinition createScheduledJob(RecoveryMode mode, int attempts) {
        capability = new HandlerCapability("scan-v1", mode);
        server.declareHandler(KEY.application(), "scan", capability);
        return server.createJob(KEY, new JobSpec("scan", "old-input", policy(mode, attempts), new Sharding(1, Map.of()), SCHEDULE),
                JobDefinitionState.ENABLED);
    }

    private ExecutionPolicy policy(RecoveryMode mode, int attempts) {
        return new ExecutionPolicy(attempts, mode, Duration.ZERO, Duration.ofMinutes(5), null);
    }

    private ClaimWorkRequest claimRequest(String requestId) {
        return new ClaimWorkRequest(KEY.application(), "worker", requestId, Map.of("scan", capability), 1, true);
    }

    private ShardExecutionAssignment claimStarted(String requestId) {
        var assignment = server.claimShards(claimRequest(requestId)).getFirst();
        server.startAttempt(assignment.context().attemptId(), "worker", "start-" + requestId);
        return assignment;
    }

    private void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertTrue(condition.getAsBoolean(), "下一周期 Worker 未在期限内完成");
    }

    /** 旧 JSON 缺 recoveryMode、schedule 和 trigger；只作为升级前输入，不预填新规则的输出。 */
    private void insertOldBlockedSnapshot() {
        String run = """
                {"runId":"old-blocked-run","jobKey":{"application":"billing","name":"next-cycle"},
                 "definitionVersion":1,"handlerKey":"scan","parameters":"old-input",
                 "executionPolicy":{"maxAttempts":1,"replaySafe":false,"retryDelay":"PT0S","attemptTimeout":"PT5M","runTimeout":null},
                 "triggerId":"old-request","scheduledAt":"2026-10-12T00:00:00Z","acceptedAt":"2026-10-12T00:00:00Z",
                 "state":"OPEN","cancelRequestedAt":null,"version":1,"sharding":{"count":1,"parameters":{}},
                 "handlerCapability":{"contractId":"scan-v1","maxRecovery":"NONE"}}
                """;
        String work = """
                {"workItemId":"old-blocked-work","runId":"old-blocked-run","workKey":"0","parameters":"old-input",
                 "state":"BLOCKED","currentAttemptId":null,"unresolvedExecution":true,"availableAt":"2026-10-12T00:00:00Z",
                 "version":3,"shard":{"index":0,"count":1,"parameter":null}}
                """;
        String attempt = """
                {"attemptId":"old-expired-attempt","workItemId":"old-blocked-work","attemptNumber":1,"workerId":"old-worker",
                 "state":"EXPIRED","claimedAt":"2026-10-12T00:00:00Z","leaseExpiresAt":"2026-10-12T00:00:10Z",
                 "deadlineAt":"2026-10-12T00:05:00Z","finishedAt":"2026-10-12T00:00:10Z","detail":"授权到期","startRequestId":"old-start"}
                """;
        jdbc.update("INSERT INTO simulation_record VALUES ('run', 'old-blocked-run', ?)", run);
        jdbc.update("INSERT INTO simulation_record VALUES ('work', 'old-blocked-work', ?)", work);
        jdbc.update("INSERT INTO simulation_record VALUES ('attempt', 'old-expired-attempt', ?)", attempt);
    }
}
