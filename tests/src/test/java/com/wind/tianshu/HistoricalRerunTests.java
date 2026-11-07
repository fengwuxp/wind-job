package com.wind.tianshu;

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
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Shard;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.RerunJobRequest;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.model.request.UpdateJobRequest;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.AcceptJobRunRequest;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.JobWorkInput;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * H2 模拟适配的重跑边界；状态通过公开受理、回报和核实形成。
 * SQL 仅用于核对零部分受理，以及明确标注的坏快照和事务失败注入。
 *
 * @author wuxp
 * @since 2026-11-06
 */
class HistoricalRerunTests extends AbstractJdbcTests {

    private static final JobKey KEY = new JobKey("billing", "historical-rerun");
    private static final Duration LEASE = Duration.ofSeconds(10);
    private static final ExecutionPolicy POLICY = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null);

    /** 当前定义改变后仍按直接来源选择，新的工作和尝试不覆盖旧历史。 */
    @Test
    void testSelectedRerunKeepsSourceSnapshotAndHistory() {
        JobRun source = completedSource(4, POLICY, ExecutionOutcome.SUCCEEDED);
        List<JobWorkItem> originalWorks = store.queryWorkItems(source.runId(), null, 10);
        var originalAttempts = originalWorks.stream().flatMap(work -> store.queryAttempts(work.workItemId(), 0, 10).stream()).toList();
        declareTestHandler("new-scan");
        var updated = store.updateJob(new UpdateJobRequest(KEY, 1, "expand",
                new JobSpec("new-scan", "business-date=2026-11-06", POLICY, new Sharding(8, Map.of()), null), "operator", "扩展后续任务"));
        clock.advance(Duration.ofDays(1));
        RerunJobRequest request = request(source, updated.version(), Map.of(1, work(source, 1).version(), 3, work(source, 3).version()), "selected");

        JobRun rerun = store.acceptRerun(request);

        assertNotEquals(source.runId(), rerun.runId());
        assertEquals(source.runId(), rerun.sourceRunId());
        assertEquals(RunTriggerType.RERUN, rerun.trigger());
        assertEquals(source.parameters(), rerun.parameters());
        assertEquals(source.handlerKey(), rerun.handlerKey());
        assertEquals(source.handlerCapability(), rerun.handlerCapability());
        assertEquals(source.executionPolicy(), rerun.executionPolicy());
        assertEquals(source.definitionVersion(), rerun.definitionVersion());
        assertEquals(source.scheduledAt(), rerun.scheduledAt());
        assertEquals(clock.instant(), rerun.acceptedAt());
        List<JobWorkItem> selected = store.queryWorkItems(rerun.runId(), null, 10);
        assertEquals(Set.of(1, 3), selected.stream().map(value -> value.shard().index()).collect(Collectors.toSet()));
        for (JobWorkItem value : selected) {
            assertEquals(JobWorkItemState.READY, value.state());
            assertEquals(work(source, value.shard().index()).shard(), value.shard());
            assertEquals(source.parameters(), value.parameters());
            assertFalse(value.unresolvedExecution());
            assertTrue(store.queryAttempts(value.workItemId(), 0, 10).isEmpty());
        }
        assertEquals(source, store.findRun(source.runId()));
        assertEquals(originalWorks, store.queryWorkItems(source.runId(), null, 10));
        assertEquals(originalAttempts, originalWorks.stream().flatMap(value -> store.queryAttempts(value.workItemId(), 0, 10).stream()).toList());
        assertEquals(request, store.findRunRerun(rerun.runId()).request());
        assertEquals(rerun.acceptedAt(), store.findRunRerun(rerun.runId()).recordedAt());
    }

    /** 完成并暂停后仍重放首次 OPEN 快照；选择 Map 顺序不影响身份，任何请求字段变化均冲突。 */
    @Test
    void testReplayAfterCompletionAndPauseReturnsOriginalAcceptance() {
        JobRun source = completedSource(4, POLICY, ExecutionOutcome.SUCCEEDED);
        Map<Integer, Long> selection = new LinkedHashMap<>();
        selection.put(1, work(source, 1).version());
        selection.put(3, work(source, 3).version());
        RerunJobRequest request = request(source, 1, selection, "replay");
        JobRun accepted = store.acceptRerun(request);
        finish(accepted, ExecutionOutcome.SUCCEEDED);
        server().pauseJob(KEY, 1);
        Map<Integer, Long> reversed = new LinkedHashMap<>();
        reversed.put(3, selection.get(3));
        reversed.put(1, selection.get(1));

        assertEquals(accepted, store.acceptRerun(request(source, 1, reversed, "replay")));
        assertEquals(JobRunState.OPEN, accepted.state());
        assertEquals(JobRunState.SUCCEEDED, store.findRun(accepted.runId()).state());
        List<RerunJobRequest> conflicts = List.of(
                request(source, 2, selection, "replay"),
                request(source, 1, Map.of(1, selection.get(1)), "replay"),
                request(source, 1, Map.of(1, selection.get(1) + 1, 3, selection.get(3)), "replay"),
                new RerunJobRequest(KEY, accepted.runId(), 1, selection, "replay", "operator", "重跑旧业务日期"),
                new RerunJobRequest(KEY, source.runId(), 1, selection, "replay", "other-operator", "重跑旧业务日期"),
                new RerunJobRequest(KEY, source.runId(), 1, selection, "replay", "operator", "修改原因"));
        for (RerunJobRequest conflict : conflicts) {
            assertRejected(conflict, SchedulerError.REQUEST_CONFLICT);
        }
        assertRejected(request(source, 2, selection, "new-after-pause"), SchedulerError.STATE_CONFLICT);
        assertEquals(accepted, store.findRunRerun(accepted.runId()).run());
    }

    /** UNKNOWN 只解除风险不能重跑；补业务确认后接受，源 UNKNOWN 和尝试不改写。 */
    @Test
    void testUnknownRequiresBusinessConfirmationAfterExecutionIsSafe() {
        JobRun source = completedSource(1, POLICY, ExecutionOutcome.UNCONFIRMED);
        JobWorkItem original = work(source, 0);
        var attempts = store.queryAttempts(original.workItemId(), 0, 10);
        JobWorkItem safe = resolve(original, "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE);
        assertRejected(request(source, 1, Map.of(0, safe.version()), "safe-only"), SchedulerError.STATE_CONFLICT);

        JobWorkItem confirmed = resolve(safe, "success", WorkItemResolutionAction.CONFIRM_SUCCEEDED);
        JobRun rerun = store.acceptRerun(request(source, 1, Map.of(0, confirmed.version()), "both"));

        assertEquals(source.runId(), rerun.sourceRunId());
        assertEquals(JobWorkItemState.UNKNOWN, store.findWorkItem(original.workItemId()).state());
        assertEquals(source, store.findRun(source.runId()));
        assertEquals(attempts, store.queryAttempts(original.workItemId(), 0, 10));
        assertEquals(2, store.queryWorkItemResolutions(original.workItemId(), 0, 10).size());
    }

    /** 只确认业务结果仍然拒绝；更正推进版本后旧选择拒绝，已受理原请求不追溯撤销。 */
    @Test
    void testUnknownRequiresSafeExecutionAndCurrentConfirmationVersion() {
        JobRun source = completedSource(1, POLICY, ExecutionOutcome.UNCONFIRMED);
        JobWorkItem confirmed = resolve(work(source, 0), "failure", WorkItemResolutionAction.CONFIRM_FAILED);
        assertRejected(request(source, 1, Map.of(0, confirmed.version()), "business-only"), SchedulerError.STATE_CONFLICT);
        JobWorkItem safe = resolve(confirmed, "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE);
        RerunJobRequest stale = request(source, 1, Map.of(0, safe.version()), "stale");
        JobWorkItem corrected = resolve(safe, "success-new-evidence", WorkItemResolutionAction.CONFIRM_SUCCEEDED);
        assertRejected(stale, SchedulerError.STATE_CONFLICT);
        RerunJobRequest acceptedRequest = request(source, 1, Map.of(0, corrected.version()), "accepted");
        JobRun accepted = store.acceptRerun(acceptedRequest);
        JobWorkItem correctedAgain = resolve(corrected, "failure-new-evidence", WorkItemResolutionAction.CONFIRM_FAILED);

        assertEquals(accepted, store.acceptRerun(acceptedRequest));
        assertEquals(correctedAgain, store.findWorkItem(confirmed.workItemId()));
        assertEquals(4, store.queryWorkItemResolutions(confirmed.workItemId(), 0, 10).size());
    }

    /** 后续尝试成功不能消除前次失联执行风险，成功片也必须先隔离旧执行。 */
    @Test
    void testSucceededShardWithEarlierUnknownExecutionCannotRerun() {
        ExecutionPolicy retry = new ExecutionPolicy(2, RecoveryMode.INCLUDING_UNCONFIRMED, Duration.ZERO, Duration.ofMinutes(1), null);
        declareTestHandler("scan");
        store.createJob(KEY, "scan", "old-date", retry, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        JobRun source = server().triggerJob(KEY, "source", null);
        var first = server().claimShards(claim("lost", 1)).getFirst();
        server().startAttempt(first.context().attemptId(), "worker", "start-lost");
        clock.advance(LEASE);
        server().reconcileOpenRuns(null, 10);
        finish(source, ExecutionOutcome.SUCCEEDED);
        JobWorkItem succeeded = work(source, 0);
        assertEquals(JobWorkItemState.SUCCEEDED, succeeded.state());
        assertTrue(succeeded.unresolvedExecution());
        assertEquals(2, store.queryAttempts(succeeded.workItemId(), 0, 10).size());

        assertRejected(request(source, 1, Map.of(0, succeeded.version()), "unsafe-success"), SchedulerError.STATE_CONFLICT);
        JobWorkItem safe = resolve(succeeded, "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE);
        assertNotNull(store.acceptRerun(request(source, 1, Map.of(0, safe.version()), "safe-success")));
    }

    /** 部分重跑的再次重跑只能选直接来源实际拥有的片，不能扩回最初完整范围。 */
    @Test
    void testRerunningSparseRunDoesNotExpandOriginalShardRange() {
        JobRun source = completedSource(4, POLICY, ExecutionOutcome.SUCCEEDED);
        JobRun first = store.acceptRerun(request(source, 1, Map.of(1, work(source, 1).version(), 3, work(source, 3).version()), "first"));
        finish(first, ExecutionOutcome.SUCCEEDED);
        assertRejected(request(first, 1, Map.of(0, work(source, 0).version()), "missing"), SchedulerError.STATE_CONFLICT);
        JobRun second = store.acceptRerun(request(first, 1, Map.of(1, work(first, 1).version(), 3, work(first, 3).version()), "second"));

        assertEquals(first.runId(), second.sourceRunId());
        assertEquals(4, second.sharding().count());
        assertEquals(Set.of(1, 3), store.queryWorkItems(second.runId(), null, 10).stream().map(value -> value.shard().index()).collect(Collectors.toSet()));
    }

    /** 不接受其它任务的来源、旧任意工作或当前仍在执行的来源。 */
    @Test
    void testForeignLegacyAndOpenSourcesCannotCreateRerunFacts() {
        JobRun source = completedSource(1, POLICY, ExecutionOutcome.SUCCEEDED);
        JobKey other = new JobKey("billing", "other-job");
        store.createJob(other, "scan", "input", POLICY, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        assertRejected(new RerunJobRequest(other, source.runId(), 1, Map.of(0, work(source, 0).version()), "foreign", "operator", "错误来源"), SchedulerError.NOT_FOUND);
        JobKey legacyKey = new JobKey("billing", "legacy-job");
        var legacy = store.createJob(legacyKey, "scan", "old", POLICY, JobDefinitionState.ENABLED);
        JobRun old = store.acceptRun(new AcceptJobRunRequest(legacy, "legacy", NOW, List.of(new JobWorkInput("0", "old"))));
        var grant = store.claim(new ClaimWorkRequest("billing", "legacy-worker", "legacy-claim", testHandler("scan"), 1), LEASE).getFirst();
        store.reportAttempt(new ReportExecutionRequest(grant.context().attemptId(), "legacy-worker", ExecutionOutcome.SUCCEEDED, null));
        assertTrue(store.closeRun(old.runId(), store.findRun(old.runId()).version()));
        assertRejected(new RerunJobRequest(legacyKey, old.runId(), 1, Map.of(0, 1L), "legacy-rerun", "operator", "禁止推测旧片号"), SchedulerError.STATE_CONFLICT);
        JobRun open = server().triggerJob(KEY, "open", null);
        assertRejected(request(open, 1, Map.of(0, work(open, 0).version()), "open-rerun"), SchedulerError.STATE_CONFLICT);
    }

    /** 显式注入源工作坏快照，不能用来源配置默默修正工作参数、总片数或片参数。 */
    @Test
    void testInconsistentSourceWorkSnapshotsAreRejectedWithoutPartialFacts() {
        JobRun source = completedSource(4, POLICY, ExecutionOutcome.SUCCEEDED);
        JobWorkItem original = work(source, 1);
        List<JobWorkItem> corruptions = List.of(
                corruptedWork(original, "wrong-date", original.shard()),
                corruptedWork(original, original.parameters(), new Shard(1, 8, original.shard().parameter())),
                corruptedWork(original, original.parameters(), new Shard(1, 4, "wrong-region")));
        for (JobWorkItem corruption : corruptions) {
            jdbc.update("UPDATE simulation_record SET record_value = ? WHERE record_kind = 'work' AND record_key = ?",
                    mapper.writeValueAsString(corruption), original.workItemId());
            assertRejected(request(source, 1, Map.of(1, original.version()), "corrupt"), SchedulerError.STATE_CONFLICT);
        }
    }

    /** 审计写入失败须回滚新 Run 和全部工作；修复存储后原请求可以正常受理。 */
    @Test
    void testAuditFailureRollsBackAllRerunFacts() {
        JobRun source = completedSource(4, POLICY, ExecutionOutcome.SUCCEEDED);
        RerunJobRequest request = request(source, 1, Map.of(1, work(source, 1).version(), 3, work(source, 3).version()), "rollback");
        jdbc.execute("ALTER TABLE simulation_record ADD CONSTRAINT reject_rerun CHECK (record_kind <> 'rerun')");
        try {
            assertRejected(request, SchedulerError.UNAVAILABLE);
        } finally {
            jdbc.execute("ALTER TABLE simulation_record DROP CONSTRAINT reject_rerun");
        }
        JobRun accepted = store.acceptRerun(request);
        assertEquals(2, store.queryWorkItems(accepted.runId(), null, 10).size());
        assertEquals(request, store.findRunRerun(accepted.runId()).request());
    }

    /** 定时受理与重跑争同一个任务原子边界，只能建立一个新运行；失败者不留下回执。 */
    @Test
    void testScheduledAcceptanceAndRerunHaveOneWinner() throws Exception {
        JobRun source = completedSource(1, POLICY, ExecutionOutcome.SUCCEEDED);
        JobSchedule schedule = new JobSchedule("0 * * * * *", "UTC", MisfirePolicy.FIRE_ONCE);
        var updated = store.updateJob(new UpdateJobRequest(KEY, 1, "schedule",
                new JobSpec("scan", "new-date", POLICY, new Sharding(1, Map.of()), schedule), "operator", "开启后续计划"));
        clock.advance(Duration.ofMinutes(1));
        RerunJobRequest request = request(source, updated.version(), Map.of(0, work(source, 0).version()), "race");
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var rerunFuture = executor.submit(() -> {
                ready.countDown();
                assertTrue(start.await(5, TimeUnit.SECONDS));
                try {
                    return peer.acceptRerun(request);
                } catch (SchedulerException failure) {
                    assertEquals(SchedulerError.STATE_CONFLICT, failure.getError());
                    return null;
                }
            });
            var scheduledFuture = executor.submit(() -> {
                ready.countDown();
                assertTrue(start.await(5, TimeUnit.SECONDS));
                return store.acceptScheduledRun(KEY, updated.version());
            });
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            JobRun rerun = rerunFuture.get(5, TimeUnit.SECONDS);
            JobRun scheduled = scheduledFuture.get(5, TimeUnit.SECONDS);
            if (rerun == null) {
                assertNotNull(scheduled);
                assertNull(store.findRunRerun(scheduled.runId()));
                assertEquals(0, countRecords("rerun"));
            } else {
                assertNull(scheduled);
                assertEquals(rerun, store.acceptRerun(request));
                assertEquals(1, countRecords("rerun"));
            }
            assertEquals(2, store.queryRuns(KEY, null, 10).size());
            assertEquals(2, countRecords("work"));
        }
    }

    /** 无效片号和空选择在入口拒绝，越界、过期定义与工作版本不能产生受理事实。 */
    @Test
    void testInvalidAndStaleSelectionsAreRejected() {
        JobRun source = completedSource(1, POLICY, ExecutionOutcome.SUCCEEDED);
        assertThrows(IllegalArgumentException.class, () -> request(source, 1, Map.of(), "empty"));
        assertThrows(IllegalArgumentException.class, () -> request(source, 1, Map.of(-1, 1L), "negative"));
        assertThrows(IllegalArgumentException.class, () -> request(source, 1, Map.of(0, 0L), "invalid-version"));
        assertRejected(request(source, 1, Map.of(1, 1L), "outside"), SchedulerError.STATE_CONFLICT);
        assertRejected(request(source, 2, Map.of(0, work(source, 0).version()), "definition-stale"), SchedulerError.STATE_CONFLICT);
        assertRejected(request(source, 1, Map.of(0, work(source, 0).version() - 1), "work-stale"), SchedulerError.STATE_CONFLICT);
    }

    private JobRun completedSource(int shards, ExecutionPolicy policy, ExecutionOutcome outcome) {
        declareTestHandler("scan");
        Map<Integer, String> parameters = Map.of();
        if (shards == 4) {
            parameters = Map.of(1, "west", 3, "east");
        }
        store.createJob(KEY, "scan", "default-date", policy, JobDefinitionState.ENABLED, new Sharding(shards, parameters));
        JobRun source = store.acceptShardRun(KEY, 1, "source", NOW.minus(Duration.ofDays(1)), "business-date=2026-11-05");
        finish(source, outcome);
        return store.findRun(source.runId());
    }

    private void finish(JobRun run, ExecutionOutcome outcome) {
        var assignments = server().claimShards(claim("finish-" + run.runId(), 10));
        assertFalse(assignments.isEmpty());
        for (var assignment : assignments) {
            assertEquals(run.runId(), assignment.context().runId());
            server().startAttempt(assignment.context().attemptId(), "worker", "start-" + assignment.context().attemptId());
            server().report(new ReportExecutionRequest(assignment.context().attemptId(), "worker", outcome, null));
        }
        assertNotEquals(JobRunState.OPEN, store.findRun(run.runId()).state());
    }

    private WindJobServer server() {
        return new WindJobServer(store, clock, LEASE);
    }

    private ClaimWorkRequest claim(String requestId, int capacity) {
        return new ClaimWorkRequest(KEY.application(), "worker", requestId, testHandler("scan"), capacity, true);
    }

    private JobWorkItem work(JobRun run, int index) {
        return store.queryWorkItems(run.runId(), null, 10).stream().filter(value -> value.shard().index() == index).findFirst().orElseThrow();
    }

    private RerunJobRequest request(JobRun source, long definitionVersion, Map<Integer, Long> selected, String requestId) {
        return new RerunJobRequest(KEY, source.runId(), definitionVersion, selected, requestId, "operator", "重跑旧业务日期");
    }

    private JobWorkItem resolve(JobWorkItem work, String requestId, WorkItemResolutionAction action) {
        return store.resolveWorkItem(new ResolveWorkItemRequest(work.workItemId(), work.version(), requestId, action,
                "核对历史执行", "evidence-" + requestId, "operator"));
    }

    private void assertRejected(RerunJobRequest request, SchedulerError expected) {
        Map<String, Integer> before = Map.of("run", countRecords("run"), "work", countRecords("work"), "rerun", countRecords("rerun"));
        var runs = store.queryRuns(request.jobKey(), null, 20);
        assertEquals(expected, assertThrows(SchedulerException.class, () -> store.acceptRerun(request)).getError());
        assertEquals(runs, peer.queryRuns(request.jobKey(), null, 20));
        before.forEach((kind, count) -> assertEquals(count, countRecords(kind), "拒绝后不得新增 " + kind));
    }

    private int countRecords(String kind) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record WHERE record_kind = ?", Integer.class, kind);
    }

    private JobWorkItem corruptedWork(JobWorkItem original, String parameters, Shard shard) {
        return new JobWorkItem(original.workItemId(), original.runId(), original.workKey(), parameters, original.state(),
                original.currentAttemptId(), original.unresolvedExecution(), original.availableAt(), original.version(), shard);
    }
}
