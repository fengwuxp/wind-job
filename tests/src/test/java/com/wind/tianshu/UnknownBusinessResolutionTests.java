package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.exception.WindJobFailureException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.WorkItemResolution;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.AcceptJobRunRequest;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.JobWorkInput;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 正式文件 Store 的后验业务核实；使用公开调度链路形成 UNKNOWN，不预填终态或核实记录。
 * 核实结论与调度历史、旧执行风险分别验证，关闭重开不替代设备掉电验收。
 *
 * @author wuxp
 * @since 2026-11-05
 */
class UnknownBusinessResolutionTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final JobKey KEY = new JobKey("billing", "unknown-business");
    private static final HandlerCapability CAPABILITY = new HandlerCapability("unknown-business-v1", RecoveryMode.NONE);
    private static final ExecutionPolicy POLICY = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(2), null);
    private static final Duration LEASE = Duration.ofSeconds(30);

    @TempDir
    Path directory;

    /** 业务已写入但执行者无法确认时，后验成功记录跨重开保留，原 UNKNOWN 与尝试均不改写。 */
    @Test
    void testBusinessConfirmationSurvivesReopenWithoutRewritingExecution() throws Exception {
        Path database = directory.resolve("scheduler");
        Path business = directory.resolve("processed.txt");
        JobRun closed;
        JobWorkItem original;
        ExecutionAttempt attempt;
        WorkItemResolution resolution;
        try (EmbeddedSchedulerStore store = create(database)) {
            WindJobServer server = server(store);
            HandlerBinding<String> binding = new HandlerBinding<>("scan", CAPABILITY, value -> value, (input, execution) -> {
                Files.writeString(business, execution.context().runId() + ":" + input);
                throw new WindJobFailureException(WindJobFailureException.Kind.UNCONFIRMED, "外部完成确认不可用");
            });
            WindJobWorker worker = new WindJobWorker(server, KEY.application(), "worker", List.of(binding), 1,
                    Duration.ofMillis(30), Duration.ofSeconds(1), Duration.ofMillis(100));
            JobRun run;
            try {
                worker.start();
                server.createJob(KEY, "scan", "business-input", POLICY, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
                run = server.triggerJob(KEY, "first", null);
                await(() -> server.findRun(run.runId()).state() == JobRunState.UNKNOWN);
            } finally {
                worker.shutdown(Duration.ofSeconds(2));
                assertTrue(worker.awaitTermination(Duration.ofSeconds(10)));
            }
            closed = server.findRun(run.runId());
            original = server.queryWorkItems(run.runId(), null, 10).getFirst();
            attempt = server.queryAttempts(original.workItemId(), 0, 10).getFirst();
            assertEquals(run.runId() + ":business-input", Files.readString(business));
            assertEquals(ExecutionAttemptState.UNCONFIRMED, attempt.state());

            JobWorkItem result = server.resolveWorkItem(request(original, "verified", WorkItemResolutionAction.CONFIRM_SUCCEEDED, "business-row-1"));
            assertEquals(JobWorkItemState.UNKNOWN, result.state());
            assertTrue(result.unresolvedExecution());
            assertEquals(original.version() + 1, result.version());
            resolution = server.queryWorkItemResolutions(original.workItemId(), 0, 10).getFirst();
            assertEquals(WorkItemResolutionAction.CONFIRM_SUCCEEDED, resolution.request().action());
            assertEquals(result, resolution.result());
            assertEquals(closed, server.findRun(run.runId()));
            assertEquals(List.of(attempt), server.queryAttempts(original.workItemId(), 0, 10));
        }
        try (EmbeddedSchedulerStore reopened = open(database)) {
            assertEquals(resolution.result(), reopened.resolveWorkItem(resolution.request()));
            assertEquals(List.of(resolution), reopened.queryWorkItemResolutions(original.workItemId(), 0, 10));
            assertEquals(closed, reopened.findRun(closed.runId()));
            assertEquals(List.of(attempt), reopened.queryAttempts(original.workItemId(), 0, 10));
            assertEquals(closed.runId() + ":business-input", Files.readString(business));
        }
    }

    /** 确认、风险解除与更正按版本留痕；改判须新依据，旧请求重放不能覆盖新的确认。 */
    @Test
    void testCorrectionAfterRiskConfirmationKeepsOrderedHistoryAndOriginalReplay() {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            WindJobServer server = server(store);
            JobRun run = unknownRun(server);
            JobWorkItem work = server.queryWorkItems(run.runId(), null, 10).getFirst();
            List<ExecutionAttempt> attempts = server.queryAttempts(work.workItemId(), 0, 10);
            ResolveWorkItemRequest first = request(work, "first", WorkItemResolutionAction.CONFIRM_SUCCEEDED, "case-1#v1");
            JobWorkItem confirmed = server.resolveWorkItem(first);
            JobWorkItem safe = server.resolveWorkItem(request(confirmed, "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE, "isolation-1"));
            List<WorkItemResolution> before = server.queryWorkItemResolutions(work.workItemId(), 0, 10);

            assertError(SchedulerError.STATE_CONFLICT,
                    () -> server.resolveWorkItem(request(safe, "bad-correction", WorkItemResolutionAction.CONFIRM_FAILED, "case-1#v1")));
            assertEquals(safe, server.findWorkItem(work.workItemId()));
            assertEquals(before, server.queryWorkItemResolutions(work.workItemId(), 0, 10));
            JobWorkItem corrected = server.resolveWorkItem(request(safe, "correction", WorkItemResolutionAction.CONFIRM_FAILED, "case-1#v2"));
            JobWorkItem reconfirmed = server.resolveWorkItem(request(corrected, "reconfirm", WorkItemResolutionAction.CONFIRM_FAILED, "case-1#v2"));
            assertFalse(reconfirmed.unresolvedExecution());
            assertEquals(JobWorkItemState.UNKNOWN, reconfirmed.state());
            assertEquals(confirmed, server.resolveWorkItem(first));
            assertEquals(reconfirmed, server.findWorkItem(work.workItemId()));

            List<WorkItemResolution> history = new ArrayList<>();
            long after = 0;
            while (true) {
                var page = server.queryWorkItemResolutions(work.workItemId(), after, 1);
                if (page.isEmpty()) {
                    break;
                }
                history.add(page.getFirst());
                assertTrue(history.size() <= 4, "排他游标不能返回旧记录");
                after = page.getFirst().result().version();
            }
            assertEquals(List.of(WorkItemResolutionAction.CONFIRM_SUCCEEDED, WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE,
                    WorkItemResolutionAction.CONFIRM_FAILED, WorkItemResolutionAction.CONFIRM_FAILED), history.stream().map(value -> value.request().action()).toList());
            assertEquals(before, history.subList(0, 2));
            assertEquals(run, server.findRun(run.runId()));
            assertEquals(attempts, server.queryAttempts(work.workItemId(), 0, 10));
        }
    }

    /** 已接受请求按完整内容重放；过期版本和缺失依据明确拒绝，UNKNOWN 不可重试或重新放弃。 */
    @Test
    void testConflictingAndStaleRequestsCannotChangeConfirmedHistory() {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            WindJobServer server = server(store);
            JobRun run = unknownRun(server);
            JobWorkItem work = server.queryWorkItems(run.runId(), null, 10).getFirst();
            ResolveWorkItemRequest accepted = request(work, "verify", WorkItemResolutionAction.CONFIRM_FAILED, "case-1");
            JobWorkItem confirmed = server.resolveWorkItem(accepted);
            List<WorkItemResolution> history = server.queryWorkItemResolutions(work.workItemId(), 0, 10);
            assertError(SchedulerError.REQUEST_CONFLICT,
                    () -> server.resolveWorkItem(request(work, "verify", WorkItemResolutionAction.CONFIRM_SUCCEEDED, "case-2")));
            assertError(SchedulerError.STATE_CONFLICT,
                    () -> server.resolveWorkItem(request(work, "stale", WorkItemResolutionAction.CONFIRM_SUCCEEDED, "case-2")));
            assertError(SchedulerError.STATE_CONFLICT,
                    () -> server.resolveWorkItem(request(confirmed, "empty", WorkItemResolutionAction.CONFIRM_SUCCEEDED, " ")));
            for (WorkItemResolutionAction action : List.of(WorkItemResolutionAction.RETRY, WorkItemResolutionAction.ABANDON)) {
                assertError(SchedulerError.STATE_CONFLICT,
                        () -> server.resolveWorkItem(request(confirmed, action.name(), action, "case-2")));
            }
            assertEquals(confirmed, server.findWorkItem(work.workItemId()));
            assertEquals(history, server.queryWorkItemResolutions(work.workItemId(), 0, 10));
            assertEquals(run, server.findRun(run.runId()));
            assertTrue(server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "new-claim", Map.of("scan", CAPABILITY), 1, true)).isEmpty());
        }
    }

    /** 两位管理者持同一工作版本提交，只有一个核实被原子接受，并发失败不留第二条审计。 */
    @Test
    void testConcurrentConfirmationsAcceptOnlyOneVersionWinner() throws Exception {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"));
             var executor = Executors.newFixedThreadPool(2)) {
            WindJobServer first = server(store);
            WindJobServer second = server(store);
            JobRun run = unknownRun(first);
            JobWorkItem work = first.queryWorkItems(run.runId(), null, 10).getFirst();
            var succeeded = request(work, "succeeded", WorkItemResolutionAction.CONFIRM_SUCCEEDED, "case-a");
            var failed = request(work, "failed", WorkItemResolutionAction.CONFIRM_FAILED, "case-b");
            CountDownLatch start = new CountDownLatch(1);
            var a = executor.submit(() -> {
                assertTrue(start.await(5, TimeUnit.SECONDS));
                return tryResolve(first, succeeded);
            });
            var b = executor.submit(() -> {
                assertTrue(start.await(5, TimeUnit.SECONDS));
                return tryResolve(second, failed);
            });
            start.countDown();
            boolean firstWon = a.get(10, TimeUnit.SECONDS);
            boolean secondWon = b.get(10, TimeUnit.SECONDS);
            assertTrue(firstWon != secondWon);
            List<WorkItemResolution> history = first.queryWorkItemResolutions(work.workItemId(), 0, 10);
            assertEquals(1, history.size());
            ResolveWorkItemRequest winner = firstWon ? succeeded : failed;
            assertEquals(winner, history.getFirst().request());
            assertEquals(work.version() + 1, history.getFirst().result().version());
            assertEquals(JobWorkItemState.UNKNOWN, history.getFirst().result().state());
            assertEquals(run, first.findRun(run.runId()));
        }
    }

    /** 风险已解除也可后验确认；兄弟片仍在执行时，本片核实不取消、完成或修改该授权。 */
    @Test
    void testSafeFirstConfirmationDoesNotAffectActiveSibling() {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            WindJobServer server = server(store);
            JobRun run = createRun(server, 2);
            var grants = server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "claim", Map.of("scan", CAPABILITY), 2, true));
            for (var grant : grants) {
                server.startAttempt(grant.context().attemptId(), "worker", grant.context().attemptId());
            }
            var unknown = grants.getFirst();
            var sibling = grants.getLast();
            server.report(new ReportExecutionRequest(unknown.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "未确认"));
            JobRun open = server.findRun(run.runId());
            JobWorkItem work = server.findWorkItem(unknown.context().shardRunId());
            ExecutionAttempt activeSibling = store.findAttempt(sibling.context().attemptId());
            assertEquals(JobRunState.OPEN, open.state());
            JobWorkItem safe = server.resolveWorkItem(request(work, "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE, "isolation-1"));
            JobWorkItem confirmed = server.resolveWorkItem(request(safe, "failed", WorkItemResolutionAction.CONFIRM_FAILED, "case-1"));
            assertFalse(confirmed.unresolvedExecution());
            assertEquals(JobWorkItemState.UNKNOWN, confirmed.state());
            assertEquals(open, server.findRun(run.runId()));
            assertEquals(activeSibling, store.findAttempt(sibling.context().attemptId()));
            server.report(new ReportExecutionRequest(sibling.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null));
            assertEquals(JobRunState.UNKNOWN, server.findRun(run.runId()).state());
        }
    }

    /** 旧 BLOCKED 仍由成功确认推进原状态，已知成功终态不因新增 UNKNOWN 能力而允许改判。 */
    @Test
    void testLegacyBlockedConfirmationKeepsOriginalStateTransition() {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            store.declareHandler(KEY.application(), "scan", CAPABILITY);
            var definition = store.createJob(KEY, "scan", "input", POLICY, JobDefinitionState.ENABLED);
            JobRun run = store.acceptRun(new AcceptJobRunRequest(definition, "legacy", Instant.EPOCH, List.of(new JobWorkInput("work", "input"))));
            var assignment = store.claim(new ClaimWorkRequest(KEY.application(), "worker", "claim", Map.of("scan", CAPABILITY), 1), LEASE).getFirst();
            store.reportAttempt(new ReportExecutionRequest(assignment.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "未确认"));
            JobWorkItem blocked = store.findWorkItem(assignment.context().workItemId());
            assertEquals(JobWorkItemState.BLOCKED, blocked.state());
            JobWorkItem confirmed = store.resolveWorkItem(request(blocked, "confirm", WorkItemResolutionAction.CONFIRM_SUCCEEDED, "case-1"));
            assertEquals(JobWorkItemState.SUCCEEDED, confirmed.state());
            assertTrue(confirmed.unresolvedExecution());
            assertTrue(store.closeRun(run.runId(), run.version()));
            assertEquals(JobRunState.SUCCEEDED, store.findRun(run.runId()).state());
            assertError(SchedulerError.STATE_CONFLICT,
                    () -> store.resolveWorkItem(request(confirmed, "correction", WorkItemResolutionAction.CONFIRM_FAILED, "case-2")));
        }
    }

    private static JobRun unknownRun(WindJobServer server) {
        JobRun run = createRun(server, 1);
        var grant = server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "claim", Map.of("scan", CAPABILITY), 1, true)).getFirst();
        server.startAttempt(grant.context().attemptId(), "worker", "start");
        server.report(new ReportExecutionRequest(grant.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "未确认"));
        JobRun closed = server.findRun(run.runId());
        assertEquals(JobRunState.UNKNOWN, closed.state());
        return closed;
    }

    private static JobRun createRun(WindJobServer server, int shards) {
        server.declareHandler(KEY.application(), "scan", CAPABILITY);
        server.createJob(KEY, "scan", "input", POLICY, JobDefinitionState.ENABLED, new Sharding(shards, Map.of()));
        return server.triggerJob(KEY, "trigger", null);
    }

    private static ResolveWorkItemRequest request(JobWorkItem work, String requestId, WorkItemResolutionAction action, String evidence) {
        return new ResolveWorkItemRequest(work.workItemId(), work.version(), requestId, action, "人工核实业务记录", evidence, "operator");
    }

    private static boolean tryResolve(WindJobScheduler scheduler, ResolveWorkItemRequest request) {
        try {
            scheduler.resolveWorkItem(request);
            return true;
        } catch (SchedulerException failure) {
            assertEquals(SchedulerError.STATE_CONFLICT, failure.getError());
            return false;
        }
    }

    private static void assertError(SchedulerError error, Runnable action) {
        assertEquals(error, assertThrows(SchedulerException.class, action::run).getError());
    }

    private static WindJobServer server(EmbeddedSchedulerStore store) {
        return new WindJobServer(store, Clock.systemDefaultZone(), LEASE);
    }

    private static EmbeddedSchedulerStore create(Path path) {
        return EmbeddedSchedulerStore.create(path, MAPPER, new SpringCronScheduleCalculator());
    }

    private static EmbeddedSchedulerStore open(Path path) {
        return EmbeddedSchedulerStore.open(path, MAPPER, new SpringCronScheduleCalculator());
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "等待真实 Worker 结束本轮调度超时");
            TimeUnit.MILLISECONDS.sleep(20);
        }
    }
}
