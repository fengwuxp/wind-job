package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.MisfirePolicy;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.enums.WorkerPhase;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.model.request.UpdateJobRequest;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.AcceptJobRunRequest;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.JobWorkInput;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import com.wind.tianshu.support.EmbeddedSchedulerStoreProcess;
import com.wind.tianshu.support.EmbeddedSchedulerStoreProcess.Reply;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 正式内嵌适配的公开行为、真实文件及跨进程验证；业务流程使用正式 Server/Worker。
 * 不注入存储时钟，不继承 H2 模拟基类，不预填期望后继；进程异常退出不代表设备断电验收。
 *
 * @author wuxp
 * @since 2026-11-02
 */
class EmbeddedSchedulerStoreTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final SpringCronScheduleCalculator CALCULATOR = new SpringCronScheduleCalculator();
    private static final JobKey KEY = new JobKey("billing", "file-scan");
    private static final HandlerCapability CAPABILITY = new HandlerCapability("scan-v1", RecoveryMode.INCLUDING_UNCONFIRMED);
    private static final ExecutionPolicy POLICY = new ExecutionPolicy(2, RecoveryMode.AFTER_FAILURE, Duration.ZERO, Duration.ofMinutes(2), null);
    private static final Duration LEASE = Duration.ofSeconds(30);

    @TempDir
    Path directory;

    /** 同一临时库内的损坏运行不能拖住新领取，也不能导致重放只返回原授权中的健康部分。 */
    @Test
    void testDamagedRunIsIsolatedForNewClaimsOnly() throws Exception {
        Path database = directory.resolve("scheduler");
        try (EmbeddedSchedulerStore store = create(database);
             var connection = DriverManager.getConnection("jdbc:h2:file:" + database.resolve("scheduler") + ";IFEXISTS=TRUE", "sa", "");
             var damage = connection.prepareStatement("UPDATE t_tianshu_run SET snapshot='{' WHERE run_id=?")) {
            JobKey other = new JobKey(KEY.application(), "healthy");
            createJob(store, KEY, 2);
            createJob(store, other, 2);
            JobRun first = store.acceptShardRun(KEY, 1, "one", Instant.EPOCH, null);
            JobRun second = store.acceptShardRun(other, 1, "two", Instant.EPOCH, null);
            var request = claim("worker", "original", 3);
            var original = store.claimShards(request, LEASE);
            assertEquals(3, original.size());
            long firstCount = original.stream().filter(item -> item.context().runId().equals(first.runId())).count();
            String broken = firstCount == 1 ? first.runId() : second.runId();
            damage.setBytes(1, broken.getBytes(StandardCharsets.UTF_16BE));
            assertEquals(1, damage.executeUpdate());
            assertError(SchedulerError.STATE_CONFLICT, () -> store.claimShards(request, LEASE));

            JobKey fresh = new JobKey(KEY.application(), "fresh");
            createJob(store, fresh, 2);
            JobRun healthy = store.acceptShardRun(fresh, 1, "three", Instant.EPOCH, null);
            var available = store.claimShards(claim("peer", "another", 3), LEASE);
            assertEquals(2, available.size());
            assertTrue(available.stream().allMatch(item -> item.context().runId().equals(healthy.runId())));
        }
    }

    /** 正常关闭后保留完整运行、分片和原领取批次；原始参数不相同的重放仍然冲突。 */
    @Test
    void testReopenPreservesFactsAndExactClaimReplay() {
        Path database = directory.resolve("scheduler");
        JobRun run;
        List<ShardExecutionAssignment> claimed;
        try (EmbeddedSchedulerStore store = create(database)) {
            createJob(store, KEY, 2);
            run = store.acceptShardRun(KEY, 1, "trigger", Instant.ofEpochSecond(-1, 123456789), "override\uD800");
            claimed = store.claimShards(claim("worker", "request", 2), LEASE);
        }
        try (EmbeddedSchedulerStore store = open(database)) {
            assertEquals(run, store.findRun(run.runId()));
            assertEquals(run, store.acceptShardRun(KEY, 999, "trigger", Instant.MAX, "override\uD800"));
            List<ShardExecutionAssignment> replayed = store.claimShards(claim("worker", "request", 2), LEASE);
            assertAssignmentsEqual(claimed, replayed);
            assertEquals(2, store.queryWorkItems(run.runId(), null, 10).size());
            for (int index = 0; index < replayed.size(); index++) {
                var assignment = replayed.get(index);
                assertFalse(assignment.storeTime().isBefore(claimed.get(index).storeTime()));
                assertEquals(1, store.queryAttempts(assignment.context().shardRunId(), 0, 10).size());
            }
            assertError(SchedulerError.REQUEST_CONFLICT,
                    () -> store.acceptShardRun(KEY, 1, "trigger", Instant.now(), null));
        }
    }

    /**
     * 同一调用方并发提交相同身份只持久化一个完整批次；两个时间样本分别落在调用区间内。
     * Future 提交或取结果的顺序不代表存储实际执行顺序，不能据此断言两个样本的先后。
     */
    @Test
    void testConcurrentSameRequestsReturnOneRunAndOneClaimBatch() throws Exception {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"));
             var pool = Executors.newFixedThreadPool(2)) {
            createJob(store, KEY, 2);
            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch go = new CountDownLatch(1);
            var first = pool.submit(() -> {
                ready.countDown();
                go.await();
                return store.acceptShardRun(KEY, 1, "trigger", Instant.EPOCH, null);
            });
            var second = pool.submit(() -> {
                ready.countDown();
                go.await();
                return store.acceptShardRun(KEY, 1, "trigger", Instant.EPOCH, null);
            });
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            go.countDown();
            assertEquals(first.get(5, TimeUnit.SECONDS), second.get(5, TimeUnit.SECONDS));
            Instant beforeClaims = Instant.now().truncatedTo(ChronoUnit.MICROS).minusNanos(1000);
            var left = pool.submit(() -> store.claimShards(claim("worker", "same", 2), LEASE));
            var right = pool.submit(() -> store.claimShards(claim("worker", "same", 2), LEASE));
            var leftBatch = left.get(5, TimeUnit.SECONDS);
            var rightBatch = right.get(5, TimeUnit.SECONDS);
            Instant afterClaims = Instant.now().plusNanos(1000);
            assertAssignmentsEqual(leftBatch, rightBatch);
            for (var batch : List.of(leftBatch, rightBatch)) {
                for (var assignment : batch) {
                    assertFalse(assignment.storeTime().isBefore(beforeClaims));
                    assertFalse(assignment.storeTime().isAfter(afterClaims));
                    assertTrue(assignment.storeTime().isBefore(assignment.leaseExpiresAt()));
                }
            }
            assertEquals(1, store.queryRuns(KEY, null, 10).size());
            for (var work : store.queryWorkItems(first.get().runId(), null, 10)) {
                assertEquals(1, store.queryAttempts(work.workItemId(), 0, 10).size());
            }
        }
    }

    /** 空目录可初始化，已有内容不能覆盖；缺库恢复及同 JVM 的第二活动实例必须明确拒绝。 */
    @Test
    void testInitializationRecoveryOwnershipAndCloseBoundaries() throws Exception {
        Path database = directory.resolve("scheduler");
        assertError(SchedulerError.UNAVAILABLE, () -> open(database));
        Files.createDirectories(database);
        EmbeddedSchedulerStore owner = create(database);
        try {
            createJob(owner, KEY, 1);
            assertError(SchedulerError.UNAVAILABLE, () -> open(database));
            assertError(SchedulerError.UNAVAILABLE, () -> create(database));
        } finally {
            owner.close();
        }
        owner.close();
        assertError(SchedulerError.REQUEST_CONFLICT, () -> create(database));
        assertError(SchedulerError.UNAVAILABLE, () -> owner.findJob(KEY));
        assertError(SchedulerError.UNAVAILABLE, () -> owner.queryJobs(KEY.application(), null, 10));
        try (EmbeddedSchedulerStore reopened = open(database)) {
            assertNotNull(reopened.findJob(KEY));
        }
        Path nonempty = directory.resolve("unrelated");
        Files.createDirectory(nonempty);
        Files.writeString(nonempty.resolve("keep.txt"), "user-data");
        assertError(SchedulerError.REQUEST_CONFLICT, () -> create(nonempty));
        assertEquals("user-data", Files.readString(nonempty.resolve("keep.txt")));
    }

    /** 二进制身份按 Java 顺序分页，尾空格、补充字符和孤立代理项不归一化。 */
    @Test
    void testIdentityPaginationAndParametersSurviveReopen() {
        Path database = directory.resolve("scheduler");
        List<String> names = List.of("Task", "task", "task ", "task\u0000", "e\u0301", "\u00e9", "\uD800", "\uD800\uDC00", "\uE000");
        String parameters = "参数\uD800\u0000\uDC00";
        try (EmbeddedSchedulerStore store = create(database)) {
            store.declareHandler(KEY.application(), "scan", CAPABILITY);
            for (String name : names) {
                store.createJob(new JobKey(KEY.application(), name), "scan", parameters, POLICY, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
            }
        }
        try (EmbeddedSchedulerStore store = open(database)) {
            List<String> read = new ArrayList<>();
            String cursor = null;
            while (true) {
                var page = store.queryJobs(KEY.application(), cursor, 2);
                if (page.isEmpty()) {
                    break;
                }
                page.forEach(job -> {
                    read.add(job.key().name());
                    assertEquals(parameters, job.parameters());
                });
                cursor = page.getLast().key().name();
            }
            assertEquals(names.stream().sorted().toList(), read);
            assertTrue(store.queryJobs("other", null, 10).isEmpty());
        }
    }

    /** 接受边界长度的身份，超限明确失败且不留下定义或实例记录。 */
    @Test
    void testIdentityLimitsRejectOversizeWithoutPartialWrites() {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            JobKey maximum = new JobKey("a".repeat(256), "\uD83D\uDE00".repeat(128));
            store.declareHandler(maximum.application(), "h".repeat(256), CAPABILITY);
            var definition = store.createJob(maximum, "h".repeat(256), "input", POLICY, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
            assertEquals(definition, store.findJob(maximum));
            assertError(SchedulerError.REQUEST_CONFLICT, () -> store.createJob(new JobKey(maximum.application(), "b".repeat(257)),
                    "h".repeat(256), "input", POLICY, JobDefinitionState.ENABLED, new Sharding(1, Map.of())));
            store.reportWorkerStatus(new WorkerStatus(maximum.application(), "w".repeat(512), 1, WorkerPhase.RUNNING, 1, 0, Map.of()));
            assertError(SchedulerError.REQUEST_CONFLICT, () -> store.reportWorkerStatus(new WorkerStatus(maximum.application(),
                    "w".repeat(513), 1, WorkerPhase.RUNNING, 1, 0, Map.of())));
            assertEquals(1, store.queryJobs(maximum.application(), null, 10).size());
            assertEquals(1, store.queryWorkers(maximum.application(), null, 10).size());
        }
    }

    /** 数据库当前时间仅有微秒分辨率，观察区间容许一微秒舍入；租约长度和原计划纳秒仍须精确。 */
    @Test
    void testStorageTimeAndNanosecondLeasePrecision() {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            createJob(store, KEY, 1);
            Instant scheduled = Instant.ofEpochSecond(-100, 987654321);
            Instant before = Instant.now().truncatedTo(ChronoUnit.MICROS).minusNanos(1000);
            var run = store.acceptShardRun(KEY, 1, "trigger", scheduled, null);
            Duration lease = Duration.ofSeconds(20).plusNanos(123);
            var assignment = store.claimShards(claim("worker", "claim", 1), lease).getFirst();
            Instant after = Instant.now().plusNanos(1000);
            assertEquals(scheduled, store.findRun(run.runId()).scheduledAt());
            assertFalse(assignment.storeTime().isBefore(before));
            assertFalse(assignment.storeTime().isAfter(after));
            assertEquals(lease, Duration.between(assignment.storeTime(), assignment.leaseExpiresAt()));
            store.startAttempt(assignment.context().attemptId(), "worker", "start");
            var renewal = store.renew(assignment.context().attemptId(), "worker", Duration.ofSeconds(25).plusNanos(456));
            assertTrue(renewal.leaseExpiresAt().isAfter(assignment.leaseExpiresAt()));
            assertEquals(renewal.leaseExpiresAt(), store.findAttempt(assignment.context().attemptId()).leaseExpiresAt());
        }
    }

    /** 配置变更和审计回执跨重开保留；重放返回当时版本，旧 Run 的参数和分片快照不变。 */
    @Test
    void testConfigurationAuditAndFrozenRunSurviveReopen() {
        Path database = directory.resolve("scheduler");
        JobRun run;
        JobDefinition updated;
        UpdateJobRequest request = new UpdateJobRequest(KEY, 1, "update", new JobSpec("scan", "new", POLICY, new Sharding(3, Map.of()), null), "operator", "调整参数");
        try (EmbeddedSchedulerStore store = create(database)) {
            createJob(store, KEY, 2);
            run = store.acceptShardRun(KEY, 1, "trigger", Instant.EPOCH, "old");
            updated = store.updateJob(request);
            assertEquals(1, store.queryJobChanges(KEY, 0, 10).size());
        }
        try (EmbeddedSchedulerStore store = open(database)) {
            assertEquals(updated, store.updateJob(request));
            assertEquals(updated, store.findJob(KEY));
            assertEquals(run, store.findRun(run.runId()));
            var changes = store.queryJobChanges(KEY, 0, 1);
            assertEquals(request, changes.getFirst().request());
            assertEquals(updated, changes.getFirst().after());
            assertTrue(store.queryJobChanges(KEY, updated.version(), 10).isEmpty());
            assertError(SchedulerError.STATE_CONFLICT, () -> store.updateJob(new UpdateJobRequest(KEY, 1, "stale", request.spec(), "operator", "旧版本")));
            assertEquals(1, store.queryJobChanges(KEY, 0, 10).size());
        }
    }

    /** 正式 Cron 使用数据库时间推进到期计划，一轮未结束不产生另一轮；暂停后不再列为到期。 */
    @Test
    void testCronAdmissionAndPauseUsePersistedPlan() throws Exception {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            store.declareHandler(KEY.application(), "scan", CAPABILITY);
            JobSchedule schedule = new JobSchedule("* * * * * *", "Asia/Shanghai", MisfirePolicy.FIRE_ONCE);
            var job = store.createJob(KEY, new JobSpec("scan", "scheduled", POLICY, new Sharding(1, Map.of()), schedule), JobDefinitionState.ENABLED);
            await(() -> !store.queryDueJobs(null, 10).isEmpty());
            JobRun run = store.acceptScheduledRun(KEY, job.version());
            assertNotNull(run);
            assertEquals(schedule, run.schedule());
            assertEquals(0, run.scheduledAt().getNano());
            assertNull(store.acceptScheduledRun(KEY, job.version()));
            assertEquals(1, store.queryRuns(KEY, null, 10).size());
            store.changeJobState(KEY, job.version(), JobDefinitionState.PAUSED);
            assertTrue(store.queryDueJobs(null, 10).isEmpty());
        }
    }

    /** 失败重试保留同一业务分片和历史；成功回报在重开后可重放，不能改写原结果。 */
    @Test
    void testRetryAndReportReplayPreserveAttemptHistory() {
        Path database = directory.resolve("scheduler");
        ReportExecutionRequest success;
        String workId;
        try (EmbeddedSchedulerStore store = create(database)) {
            createJob(store, KEY, 1);
            store.acceptShardRun(KEY, 1, "trigger", Instant.EPOCH, null);
            var first = store.claimShards(claim("worker", "first", 1), LEASE).getFirst();
            workId = first.context().shardRunId();
            store.startAttempt(first.context().attemptId(), "worker", "start-first");
            var failure = new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.FAILED, "temporary", true);
            store.reportAttempt(failure);
            store.reportAttempt(failure);
            var second = store.claimShards(claim("worker", "second", 1), LEASE).getFirst();
            assertEquals(workId, second.context().shardRunId());
            assertEquals(2, second.context().attemptNumber());
            store.startAttempt(second.context().attemptId(), "worker", "start-second");
            success = new ReportExecutionRequest(second.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, "done");
            store.reportAttempt(success);
        }
        try (EmbeddedSchedulerStore store = open(database)) {
            store.reportAttempt(success);
            assertEquals(JobWorkItemState.SUCCEEDED, store.findWorkItem(workId).state());
            assertEquals(List.of(ExecutionAttemptState.FAILED, ExecutionAttemptState.SUCCEEDED),
                    store.queryAttempts(workId, 0, 10).stream().map(attempt -> attempt.state()).toList());
            assertError(SchedulerError.REQUEST_CONFLICT, () -> store.reportAttempt(new ReportExecutionRequest(success.attemptId(), "worker", ExecutionOutcome.FAILED, "changed")));
        }
    }

    /** 未开始释放允许原请求重放；取消后 READY 分片可停止，整轮收尾不伪造一次执行。 */
    @Test
    void testReleaseAndCancellationCloseWithoutInventingExecution() {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            createJob(store, KEY, 2);
            var run = store.acceptShardRun(KEY, 1, "trigger", Instant.EPOCH, null);
            var assignment = store.claimShards(claim("worker", "claim", 1), LEASE).getFirst();
            store.releaseNotStarted(assignment.context().attemptId(), "worker", "release", "准备失败");
            store.releaseNotStarted(assignment.context().attemptId(), "worker", "release", "准备失败");
            var cancelled = store.requestCancellation(run.runId());
            for (var work : store.queryWorkItems(run.runId(), null, 10)) {
                assertTrue(store.stopWorkItem(work.workItemId()));
            }
            assertTrue(store.closeRun(run.runId(), cancelled.version()));
            assertEquals(JobRunState.CANCELLED, store.findRun(run.runId()).state());
            assertEquals(ExecutionAttemptState.REJECTED, store.findAttempt(assignment.context().attemptId()).state());
            assertTrue(store.queryOpenRuns(null, 10).isEmpty());
        }
    }

    /** 未知结果核实只解除旧执行风险，历史 Attempt 与 UNKNOWN 业务结果跨重开均保留。 */
    @Test
    void testResolutionHistoryPreservesUnknownBusinessResult() {
        Path database = directory.resolve("scheduler");
        ResolveWorkItemRequest resolution;
        String attemptId;
        try (EmbeddedSchedulerStore store = create(database)) {
            createJob(store, KEY, 1);
            var run = store.acceptShardRun(KEY, 1, "trigger", Instant.EPOCH, null);
            var assignment = store.claimShards(claim("worker", "claim", 1), LEASE).getFirst();
            attemptId = assignment.context().attemptId();
            store.startAttempt(attemptId, "worker", "start");
            store.reportAttempt(new ReportExecutionRequest(attemptId, "worker", ExecutionOutcome.UNCONFIRMED, "结果未知"));
            assertTrue(store.closeRun(run.runId(), run.version()));
            var work = store.findWorkItem(assignment.context().shardRunId());
            resolution = new ResolveWorkItemRequest(work.workItemId(), work.version(), "resolution", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE,
                    "已核实旧执行退出", "case-1", "operator");
            store.resolveWorkItem(resolution);
        }
        try (EmbeddedSchedulerStore store = open(database)) {
            var result = store.resolveWorkItem(resolution);
            assertEquals(JobWorkItemState.UNKNOWN, result.state());
            assertFalse(result.unresolvedExecution());
            var history = store.queryWorkItemResolutions(result.workItemId(), 0, 10);
            assertEquals(1, history.size());
            assertEquals(resolution, history.getFirst().request());
            assertEquals(result, history.getFirst().result());
            assertEquals(ExecutionAttemptState.UNCONFIRMED, store.findAttempt(attemptId).state());
        }
    }

    /** 旧任意工作与带后继断言的入口保持原 CAS 语义，错误断言不能修改事实。 */
    @Test
    @SuppressWarnings("deprecation")
    void testLegacyWorkAndCompletionPreserveAtomicConditions() {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            store.declareHandler(KEY.application(), "scan", CAPABILITY);
            var job = store.createJob(KEY, "scan", "legacy", POLICY, JobDefinitionState.ENABLED);
            var run = store.acceptRun(new AcceptJobRunRequest(job, "trigger", Instant.EPOCH, List.of(new JobWorkInput("one", "payload"))));
            var assignment = store.claim(new ClaimWorkRequest(KEY.application(), "worker", "claim", Map.of("scan", CAPABILITY), 1), LEASE).getFirst();
            var work = store.findWorkItem(assignment.context().workItemId());
            var report = new ReportExecutionRequest(assignment.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, "done");
            assertError(SchedulerError.STATE_CONFLICT, () -> store.completeAttempt(report, run.version(), work.version(), JobWorkItemState.FAILED));
            assertEquals(JobWorkItemState.CLAIMED, store.findWorkItem(work.workItemId()).state());
            assertTrue(store.completeAttempt(report, run.version(), work.version(), JobWorkItemState.SUCCEEDED));
            assertTrue(store.completeAttempt(report, -1, -1, JobWorkItemState.CANCELLED));
            assertTrue(store.closeRun(run.runId(), run.version()));
            assertEquals(JobRunState.SUCCEEDED, store.findRun(run.runId()).state());
        }
    }

    /** 重复和迟到实例快照不刷新时间，观察不会改变已有租约；不同应用不会混入分页。 */
    @Test
    void testWorkerObservationOrderingAndScope() {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            WorkerStatus running = new WorkerStatus(KEY.application(), "worker", 2, WorkerPhase.RUNNING, 2, 1, Map.of("scan", CAPABILITY));
            store.reportWorkerStatus(running);
            var first = store.queryWorkers(KEY.application(), null, 1).getFirst();
            store.reportWorkerStatus(running);
            store.reportWorkerStatus(new WorkerStatus(KEY.application(), "worker", 1, WorkerPhase.STARTING, 2, 0, Map.of()));
            store.reportWorkerStatus(new WorkerStatus("other", "worker", 1, WorkerPhase.RUNNING, 1, 0, Map.of()));
            var replay = store.queryWorkers(KEY.application(), null, 1).getFirst();
            assertEquals(first.observedAt(), replay.observedAt());
            assertEquals(running, replay.status());
            assertTrue(store.queryWorkers(KEY.application(), "worker", 1).isEmpty());
            assertError(SchedulerError.REQUEST_CONFLICT, () -> store.reportWorkerStatus(new WorkerStatus(KEY.application(), "worker", 2, WorkerPhase.RUNNING, 2, 0, Map.of("scan", CAPABILITY))));
        }
    }

    /** 两个真实 Worker 共同处理四个逻辑片，业务输出和成功历史在正式存储重开后保留。 */
    @Test
    void testTwoWorkersCompleteShardedBusinessUsingFormalStore() throws Exception {
        Path database = directory.resolve("scheduler");
        Path output = Files.createDirectory(directory.resolve("business"));
        String runId;
        try (EmbeddedSchedulerStore store = create(database)) {
            WindJobServer server = new WindJobServer(store, Clock.systemDefaultZone(), LEASE);
            CountDownLatch entered = new CountDownLatch(2);
            CountDownLatch proceed = new CountDownLatch(1);
            HandlerBinding<String> binding = new HandlerBinding<>("scan", CAPABILITY, value -> value, (value, execution) -> {
                entered.countDown();
                if (!proceed.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("未放行业务处理");
                }
                execution.checkActive();
                Files.writeString(output.resolve("part-" + execution.context().shardIndex()), value + ":" + execution.context().shardCount());
            });
            WindJobWorker first = worker(server, "worker-a", binding);
            WindJobWorker second = worker(server, "worker-b", binding);
            try {
                server.startReconciliation(Duration.ofMillis(30), 10);
                first.start();
                second.start();
                server.createJob(KEY, "scan", "business", POLICY, JobDefinitionState.ENABLED, new Sharding(4, Map.of()));
                runId = server.triggerJob(KEY, "trigger", null).runId();
                assertTrue(entered.await(10, TimeUnit.SECONDS), "两个容量为1的Worker均应获得分片");
                proceed.countDown();
                await(() -> server.findRun(runId).state() != JobRunState.OPEN);
                assertEquals(JobRunState.SUCCEEDED, server.findRun(runId).state());
                Set<String> owners = new HashSet<>();
                for (var work : store.queryWorkItems(runId, null, 10)) {
                    store.queryAttempts(work.workItemId(), 0, 10).forEach(attempt -> owners.add(attempt.workerId()));
                }
                assertEquals(Set.of("worker-a", "worker-b"), owners);
            } finally {
                proceed.countDown();
                first.shutdown(Duration.ofSeconds(1));
                second.shutdown(Duration.ofSeconds(1));
                server.shutdownReconciliation();
                assertTrue(first.awaitTermination(Duration.ofSeconds(10)));
                assertTrue(second.awaitTermination(Duration.ofSeconds(10)));
                assertTrue(server.awaitReconciliationTermination(Duration.ofSeconds(10)));
            }
        }
        try (EmbeddedSchedulerStore store = open(database)) {
            assertEquals(JobRunState.SUCCEEDED, store.findRun(runId).state());
            assertEquals(4, store.queryWorkItems(runId, null, 10).size());
            for (int index = 0; index < 4; index++) {
                assertEquals("business:4", Files.readString(output.resolve("part-" + index)));
            }
        }
    }

    /** 正式 Store 返回授权但网络尚未交付时杀进程，新进程重放同一批原授权而不新增尝试。 */
    @Test
    void testProcessCrashReplaysCommittedFormalAssignments() throws Exception {
        Path database = directory.resolve("scheduler");
        try (EmbeddedSchedulerStore store = create(database)) {
            createJob(store, KEY, 2);
        }
        Reply original;
        try (Child child = new Child("claim", database)) {
            original = child.reply();
            child.kill();
        }
        try (Child child = new Child("claim", database)) {
            Reply replay = child.reply();
            assertEquals(original.run(), replay.run());
            assertAssignmentsEqual(original.assignments(), replay.assignments());
            assertEquals(2, replay.attemptCount());
            child.finish();
        }
    }

    /** 单活动 Server 的目录所有权覆盖无调用的空闲期，子进程拒绝后当前实例仍可用。 */
    @Test
    void testIdleOwnerRejectsAnotherJvmAndRemainsUsable() throws Exception {
        Path database = directory.resolve("scheduler");
        try (EmbeddedSchedulerStore store = create(database)) {
            createJob(store, KEY, 1);
            try (Child child = new Child("hold", database)) {
                assertEquals("ERROR UNAVAILABLE", child.event());
                child.awaitExit();
            }
            assertNotNull(store.findJob(KEY));
        }
        try (Child child = new Child("hold", database)) {
            assertEquals("OPEN", child.event());
            child.finish();
        }
    }

    /** 同步尚未结束时，并发查询不能把未确认授权作为已持久事实返回。 */
    @Test
    void testQueriesWaitUntilCommitSynchronizationCompletes() throws Exception {
        Path database = directory.resolve("scheduler");
        try (EmbeddedSchedulerStore store = create(database)) {
            createJob(store, KEY, 2);
        }
        try (Child child = new Child("sync-block", database)) {
            Reply result = child.reply();
            assertEquals(2, result.assignments().size());
            assertEquals(2, result.attemptCount());
            child.finish();
        }
    }

    /** 同步已执行但确认失败时不能继续提供成功视图；关闭重开后原请求仍返回原批次。 */
    @Test
    void testSynchronizationFailureQuarantinesStoreAndReplayRecovers() throws Exception {
        Path database = directory.resolve("scheduler");
        try (EmbeddedSchedulerStore store = create(database)) {
            createJob(store, KEY, 2);
        }
        try (Child child = new Child("sync-fail", database)) {
            Reply result = child.reply();
            assertEquals(2, result.assignments().size());
            assertEquals(2, result.attemptCount());
            child.finish();
        }
        try (EmbeddedSchedulerStore store = open(database)) {
            var run = store.queryRuns(KEY, null, 10).getFirst();
            assertEquals(2, store.queryWorkItems(run.runId(), null, 10).size());
        }
    }

    /** 真正经过租约到期后，新旧回收入口均保留未开始历史；旧版本和错误后继不得留下部分变化。 */
    @Test
    @SuppressWarnings("deprecation")
    void testGrantedExpiryPreservesLegacyConditionsAndAllowsNewClaim() throws Exception {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            createJob(store, KEY, 2);
            var run = store.acceptShardRun(KEY, 1, "trigger", Instant.EPOCH, null);
            store.reportWorkerStatus(new WorkerStatus(KEY.application(), "observer", 1, WorkerPhase.RUNNING, 1, 0, Map.of()));
            var grants = store.claimShards(claim("worker", "first", 2), Duration.ofMillis(100));
            await(() -> !store.queryWorkers(KEY.application(), null, 10).getFirst().storeTime().isBefore(grants.getFirst().leaseExpiresAt()));
            var first = grants.getFirst();
            var beforeAttempt = store.findAttempt(first.context().attemptId());
            var beforeWork = store.findWorkItem(first.context().shardRunId());
            assertFalse(store.expireAttempt(beforeAttempt.attemptId(), "worker", run.version() + 1, beforeWork.version(), JobWorkItemState.READY));
            assertFalse(store.expireAttempt(beforeAttempt.attemptId(), "worker", run.version(), beforeWork.version() + 1, JobWorkItemState.READY));
            assertError(SchedulerError.STATE_CONFLICT,
                    () -> store.expireAttempt(beforeAttempt.attemptId(), "worker", run.version(), beforeWork.version(), JobWorkItemState.FAILED));
            assertEquals(beforeAttempt, store.findAttempt(beforeAttempt.attemptId()));
            assertEquals(beforeWork, store.findWorkItem(beforeWork.workItemId()));
            assertTrue(store.expireAttempt(beforeAttempt.attemptId(), "worker", run.version(), beforeWork.version(), JobWorkItemState.READY));
            assertTrue(store.expireAttempt(grants.getLast().context().attemptId(), "worker"));
            assertFalse(store.expireAttempt(beforeAttempt.attemptId(), "worker"));
            assertError(SchedulerError.EXECUTION_EXPIRED, () -> store.startAttempt(beforeAttempt.attemptId(), "worker", "late"));
            var recovered = store.claimShards(claim("replacement", "second", 2), LEASE);
            assertEquals(2, recovered.size());
            for (var assignment : recovered) {
                assertEquals(2, assignment.context().attemptNumber());
                assertEquals(List.of(ExecutionAttemptState.REJECTED, ExecutionAttemptState.GRANTED),
                        store.queryAttempts(assignment.context().shardRunId(), 0, 10).stream().map(attempt -> attempt.state()).toList());
                assertFalse(store.findWorkItem(assignment.context().shardRunId()).unresolvedExecution());
            }
        }
    }

    /** 旧停止入口保留版本和后继断言，取消尚未发生时不伪造停止，错误请求后原工作仍可正确取消。 */
    @Test
    @SuppressWarnings("deprecation")
    void testLegacyStopChecksVersionsAndRollsBackWrongSuccessor() {
        try (EmbeddedSchedulerStore store = create(directory.resolve("scheduler"))) {
            createJob(store, KEY, 2);
            var run = store.acceptShardRun(KEY, 1, "trigger", Instant.EPOCH, null);
            var works = store.queryWorkItems(run.runId(), null, 10);
            var first = works.getFirst();
            assertFalse(store.stopWorkItem(first.workItemId()));
            assertError(SchedulerError.STATE_CONFLICT,
                    () -> store.stopWorkItem(first.workItemId(), run.version(), first.version(), JobWorkItemState.CANCELLED));
            var cancelled = store.requestCancellation(run.runId());
            assertFalse(store.stopWorkItem(first.workItemId(), run.version(), first.version(), JobWorkItemState.CANCELLED));
            assertFalse(store.stopWorkItem(first.workItemId(), cancelled.version(), first.version() + 1, JobWorkItemState.CANCELLED));
            assertError(SchedulerError.STATE_CONFLICT,
                    () -> store.stopWorkItem(first.workItemId(), cancelled.version(), first.version(), JobWorkItemState.FAILED));
            assertEquals(first, store.findWorkItem(first.workItemId()));
            assertTrue(store.stopWorkItem(first.workItemId(), cancelled.version(), first.version(), JobWorkItemState.CANCELLED));
            assertTrue(store.stopWorkItem(works.getLast().workItemId()));
            assertTrue(store.closeRun(run.runId(), cancelled.version()));
            assertEquals(JobRunState.CANCELLED, store.findRun(run.runId()).state());
            assertTrue(store.queryAttempts(first.workItemId(), 0, 10).isEmpty());
        }
    }

    /** 事务已提交但实际同步开始前失败时，不得以成功视图继续服务，重开后仍按原请求恢复。 */
    @Test
    void testFailureBeforeSynchronizationAlsoQuarantinesStore() throws Exception {
        Path database = directory.resolve("scheduler");
        try (EmbeddedSchedulerStore store = create(database)) {
            createJob(store, KEY, 2);
        }
        try (Child child = new Child("sync-fail-before", database)) {
            Reply result = child.reply();
            assertEquals(2, result.assignments().size());
            assertEquals(2, result.attemptCount());
            child.finish();
        }
    }

    /** POSIX 的反斜杠文件名不能被 JDBC 重解释成另一条路径；不支持此文件名的平台验证通用 URL 分隔符。 */
    @Test
    void testJdbcPathSeparatorsCannotCreateDatabaseAtAnotherLocation() throws Exception {
        Path ambiguous;
        if ("/".equals(FileSystems.getDefault().getSeparator())) {
            ambiguous = directory.resolve("left\\right");
        } else {
            ambiguous = directory.resolve("left;right");
        }
        assertError(SchedulerError.REQUEST_CONFLICT, () -> create(ambiguous));
        assertError(SchedulerError.REQUEST_CONFLICT, () -> open(ambiguous));
        try (var files = Files.walk(directory)) {
            assertTrue(files.noneMatch(path -> path.getFileName().toString().endsWith(".mv.db")), "不应在输入目录或相邻路径创建调度库");
        }
    }

    /** 业务条件拒绝后连回滚都失败，调用方必须得到不可用而非明确拒绝，实例隔离并可关闭重开。 */
    @Test
    void testRollbackFailureOverridesBusinessRejectionAndQuarantinesStore() throws Exception {
        Path database = directory.resolve("scheduler");
        try (EmbeddedSchedulerStore store = create(database)) {
            createJob(store, KEY, 2);
        }
        try (Child child = new Child("rollback-fail", database)) {
            assertEquals("ROLLBACK_RECOVERED", child.event());
            child.finish();
        }
        try (EmbeddedSchedulerStore reopened = open(database)) {
            assertEquals(1, reopened.findJob(KEY).version());
            assertEquals(1, reopened.queryRuns(KEY, null, 10).size());
            assertTrue(reopened.queryJobChanges(KEY, 0, 10).isEmpty());
        }
    }

    private static EmbeddedSchedulerStore create(Path path) {
        return EmbeddedSchedulerStore.create(path, MAPPER, CALCULATOR);
    }

    private static EmbeddedSchedulerStore open(Path path) {
        return EmbeddedSchedulerStore.open(path, MAPPER, CALCULATOR);
    }

    private static JobDefinition createJob(SchedulerStore store, JobKey key, int shards) {
        store.declareHandler(key.application(), "scan", CAPABILITY);
        return store.createJob(key, "scan", "default", POLICY, JobDefinitionState.ENABLED, new Sharding(shards, Map.of()));
    }

    private static ClaimWorkRequest claim(String worker, String request, int capacity) {
        return new ClaimWorkRequest(KEY.application(), worker, request, Map.of("scan", CAPABILITY), capacity, true);
    }

    private static void assertAssignmentsEqual(List<ShardExecutionAssignment> expected, List<ShardExecutionAssignment> actual) {
        assertEquals(expected.size(), actual.size());
        assertFalse(actual.isEmpty());
        for (int index = 0; index < expected.size(); index++) {
            var before = expected.get(index);
            var after = actual.get(index);
            assertEquals(before.context(), after.context());
            assertEquals(before.parameters(), after.parameters());
            assertEquals(before.handlerCapability(), after.handlerCapability());
            assertEquals(before.leaseExpiresAt(), after.leaseExpiresAt());
            assertEquals(before.deadlineAt(), after.deadlineAt());
        }
    }

    private static void assertError(SchedulerError expected, Runnable action) {
        assertEquals(expected, assertThrows(SchedulerException.class, action::run).getError());
    }

    private static WindJobWorker worker(WindJobServer server, String name, HandlerBinding<?> binding) {
        return new WindJobWorker(server, KEY.application(), name, List.of(binding), 1,
                Duration.ofMillis(30), Duration.ofSeconds(5), Duration.ofMillis(100));
    }

    /** 有界轮询公开可观察结果，不用睡眠推断内部线程已经运行。 */
    private static void await(BooleanSupplier condition) throws InterruptedException {
        long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < until, "等待公开状态超时");
            TimeUnit.MILLISECONDS.sleep(20);
        }
    }

    private static final class Child implements AutoCloseable {
        private final Process process;
        private final ExecutorService reader = Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon(true).factory());
        private final BlockingQueue<String> events = new LinkedBlockingQueue<>();
        private final StringBuffer output = new StringBuffer();

        private Child(String operation, Path database) throws IOException {
            String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            process = new ProcessBuilder(java, "-cp", classpath, EmbeddedSchedulerStoreProcess.class.getName(), operation, database.toString())
                    .redirectErrorStream(true).start();
            reader.submit(() -> {
                try (var lines = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = lines.readLine()) != null) {
                        output.append(line).append('\n');
                        if (line.startsWith("STORE ")) {
                            events.add(line.substring(6));
                        }
                    }
                } catch (IOException failure) {
                    output.append(failure);
                } finally {
                    events.add("CLOSED");
                }
            });
        }

        private String event() throws InterruptedException {
            String result = events.poll(20, TimeUnit.SECONDS);
            assertNotNull(result, () -> "子进程握手超时: " + output);
            assertFalse("CLOSED".equals(result), () -> "子进程提前退出: " + output);
            return result;
        }

        private Reply reply() throws InterruptedException {
            String result = event();
            assertTrue(result.startsWith("REPLY "), () -> "子进程未返回授权: " + output);
            return MAPPER.readValue(result.substring(6), Reply.class);
        }

        private void finish() throws Exception {
            process.getOutputStream().write("STOP\n".getBytes(StandardCharsets.UTF_8));
            process.getOutputStream().flush();
            awaitExit();
        }

        private void awaitExit() throws InterruptedException {
            assertTrue(process.waitFor(20, TimeUnit.SECONDS), () -> "子进程未退出: " + output);
            assertEquals(0, process.exitValue(), () -> "子进程失败: " + output);
        }

        private void kill() throws InterruptedException {
            process.destroyForcibly();
            assertTrue(process.waitFor(20, TimeUnit.SECONDS), "强制终止子进程失败");
        }

        @Override
        public void close() throws InterruptedException {
            if (process.isAlive()) {
                kill();
            }
            reader.shutdown();
            boolean exited = reader.awaitTermination(20, TimeUnit.SECONDS);
            if (!exited) {
                reader.shutdownNow();
            }
            assertTrue(exited, "读取子进程输出的线程未退出");
        }
    }
}
