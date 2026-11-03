package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.MisfirePolicy;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.RunTriggerType;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.UpdateJobRequest;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.SchedulerStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.ObjectNode;

import java.time.Duration;
import java.time.Instant;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * 正式配置、计划受理与 Worker 的纵向验收；H2 事务仍为模拟，未验证生产数据库。
 *
 * @author wuxp
 * @since 2026-10-30
 */
class JobConfigurationScheduleTests extends AbstractJdbcTests {

    private static final JobKey KEY = new JobKey("warehouse", "daily-scan");

    private static final HandlerCapability CAPABILITY = new HandlerCapability("scan-v1", RecoveryMode.NONE);

    private static final ExecutionPolicy POLICY = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofHours(1), null);

    private WindJobServer server;

    @BeforeEach
    void prepare() {
        server = new WindJobServer(store, clock, Duration.ofMinutes(10));
        server.declareHandler(KEY.application(), "scan", CAPABILITY);
    }

    /** 两个扫描器受理同一点只建立一轮，真实 Worker 逐条处理四片业务范围。 */
    @Test
    void testTwoScannersAcceptOneRunAndWorkerProcessesBusinessRows() throws Exception {
        var job = server.createJob(KEY, spec("2026-10-13", 4, MisfirePolicy.FIRE_ONCE), JobDefinitionState.ENABLED);
        jdbc.execute("DROP TABLE IF EXISTS scheduled_business");
        jdbc.execute("CREATE TABLE scheduled_business (id INTEGER PRIMARY KEY, business_date VARCHAR(10), processed INTEGER)");
        for (int id = 0; id < 8; id++) {
            jdbc.update("INSERT INTO scheduled_business VALUES (?, '2026-10-13', 0)", id);
        }
        jdbc.update("INSERT INTO scheduled_business VALUES (8, '2026-10-14', 0)");
        clock.advance(Duration.ofMinutes(5).plusSeconds(3));
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch go = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> { ready.countDown(); go.await(); return store.acceptScheduledRun(KEY, job.version()); });
            var second = pool.submit(() -> { ready.countDown(); go.await(); return peer.acceptScheduledRun(KEY, job.version()); });
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            go.countDown();
            JobRun left = first.get(5, TimeUnit.SECONDS);
            JobRun right = second.get(5, TimeUnit.SECONDS);
            assertTrue((left == null) != (right == null));
        } finally {
            go.countDown();
        }
        JobRun run = server.queryRuns(KEY, null, 10).getFirst();
        assertEquals(NOW.plusSeconds(300), run.scheduledAt());
        assertEquals(RunTriggerType.SCHEDULED, run.trigger());
        assertEquals(job.schedule(), run.schedule());
        var changed = server.updateJob(update(job, spec("2026-10-14", 2, MisfirePolicy.SKIP), "change"));
        assertEquals(2, changed.sharding().count());
        HandlerBinding<String> binding = new HandlerBinding<>("scan", CAPABILITY, value -> value, (date, execution) -> {
            var context = execution.context();
            assertEquals(4, context.shardCount());
            jdbc.update("UPDATE scheduled_business SET processed = processed + 1 WHERE business_date = ? AND MOD(id, ?) = ?",
                    date, context.shardCount(), context.shardIndex());
        });
        WindJobWorker worker = new WindJobWorker(server, KEY.application(), "worker", List.of(binding), 2,
                Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            await(() -> server.findRun(run.runId()).state() == JobRunState.SUCCEEDED);
            assertEquals(List.of(1, 1, 1, 1, 1, 1, 1, 1, 0), jdbc.queryForList("SELECT processed FROM scheduled_business ORDER BY id", Integer.class));
            assertEquals("2026-10-13", server.findRun(run.runId()).parameters());
            assertEquals(job.schedule(), server.findRun(run.runId()).schedule());
        } finally {
            worker.shutdown(Duration.ofSeconds(1));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    /** 更新回执和审计可重放；新版本不能改变旧运行，也不能被旧版本覆盖。 */
    @Test
    void testVersionedUpdateReplaysAndKeepsAuditAndOldSnapshot() {
        var job = server.createJob(KEY, spec("old", 2, MisfirePolicy.FIRE_ONCE), JobDefinitionState.ENABLED);
        JobRun old = server.triggerJob(KEY, "manual", null);
        UpdateJobRequest request = update(job, spec("new", 3, MisfirePolicy.SKIP), "update");
        var changed = server.updateJob(request);
        assertEquals(job.version() + 1, changed.version());
        assertEquals(changed, server.updateJob(request));
        assertEquals(old, server.findRun(old.runId()));
        assertEquals(old.runId(), server.triggerJob(KEY, "manual", null).runId());
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> server.updateJob(update(job, spec("stale", 1, MisfirePolicy.SKIP), "another"))).getError());
        assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class,
                () -> server.updateJob(update(job, spec("conflict", 1, MisfirePolicy.SKIP), "update"))).getError());
        var history = server.queryJobChanges(KEY, 0, 10);
        assertEquals(1, history.size());
        assertEquals(job, history.getFirst().before());
        assertEquals(changed, history.getFirst().after());
        assertEquals("operator", history.getFirst().request().operatorId());
        assertEquals(clock.instant(), history.getFirst().changedAt());
        var later = server.updateJob(update(changed, spec("later", 4, MisfirePolicy.SKIP), "later"));
        assertEquals(changed, server.updateJob(request));
        assertEquals(later, server.findJob(KEY));
        assertEquals(later, server.queryJobChanges(KEY, changed.version(), 1).getFirst().after());
    }

    /** 管理列表按应用及稳定任务名分页；初始化不能覆盖管理员的新配置。 */
    @Test
    void testJobListingAndInitializationDoNotOverwriteManagedConfiguration() {
        var initial = spec("old", 1, MisfirePolicy.SKIP);
        var job = server.createJob(KEY, initial, JobDefinitionState.ENABLED);
        server.updateJob(update(job, spec("changed", 2, MisfirePolicy.SKIP), "update"));
        assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class,
                () -> server.createJob(KEY, initial, JobDefinitionState.ENABLED)).getError());
        server.createJob(new JobKey(KEY.application(), "zzz"), initial, JobDefinitionState.PAUSED);
        assertEquals(KEY, server.queryJobs(KEY.application(), null, 1).getFirst().key());
        assertEquals("zzz", server.queryJobs(KEY.application(), KEY.name(), 1).getFirst().key().name());
        assertTrue(server.queryJobs("other", null, 10).isEmpty());
    }

    /** 长任务期间多个错过时点合并为最后一点，完成后只补一次且不与手动运行重叠。 */
    @Test
    void testFireOnceCoalescesBlockedPeriodsAndUsesLatestScheduledTime() {
        var job = server.createJob(KEY, spec("input", 1, MisfirePolicy.FIRE_ONCE), JobDefinitionState.ENABLED);
        JobRun manual = server.triggerJob(KEY, "manual", null);
        clock.advance(Duration.ofMinutes(5).plusSeconds(1));
        assertNull(store.acceptScheduledRun(KEY, job.version()));
        clock.advance(Duration.ofMinutes(10));
        assertNull(store.acceptScheduledRun(KEY, job.version()));
        complete(manual);
        JobRun compensated = store.acceptScheduledRun(KEY, job.version());
        assertNotNull(compensated);
        assertEquals(NOW.plusSeconds(900), compensated.scheduledAt());
        assertEquals(RunTriggerType.MISFIRE_BLOCKED, compensated.trigger());
        assertNull(store.acceptScheduledRun(KEY, job.version()));
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> server.triggerJob(KEY, "overlap", null)).getError());
    }

    /** 停机跨多个周期时跳过或合并；几秒扫描延迟仍按正常计划受理。 */
    @Test
    void testSkipAndFireOnceDistinguishMissedPeriodsFromNormalDelay() {
        var skip = server.createJob(KEY, spec("input", 1, MisfirePolicy.SKIP), JobDefinitionState.ENABLED);
        clock.advance(Duration.ofMinutes(16));
        assertNull(store.acceptScheduledRun(KEY, skip.version()));
        assertTrue(server.queryRuns(KEY, null, 10).isEmpty());
        clock.set(NOW.plusSeconds(1202));
        var normal = store.acceptScheduledRun(KEY, skip.version());
        assertNotNull(normal);
        assertEquals(RunTriggerType.SCHEDULED, normal.trigger());
        assertEquals(NOW.plusSeconds(1200), normal.scheduledAt());
        complete(normal);
        var changed = server.updateJob(update(skip, spec("input", 1, MisfirePolicy.FIRE_ONCE), "fire"));
        clock.set(NOW.plusSeconds(2402));
        var fire = store.acceptScheduledRun(KEY, changed.version());
        assertNotNull(fire);
        assertEquals(NOW.plusSeconds(2400), fire.scheduledAt());
        assertEquals(RunTriggerType.MISFIRE_DELAY, fire.trigger());
    }

    /** 暂停与更新清除旧补跑意图；恢复从存储当前时刻之后计算。 */
    @Test
    void testPauseResumeAndUpdateClearOldPendingSchedule() {
        var job = server.createJob(KEY, spec("old", 1, MisfirePolicy.FIRE_ONCE), JobDefinitionState.ENABLED);
        var run = server.triggerJob(KEY, "manual", null);
        clock.advance(Duration.ofMinutes(6));
        assertNull(store.acceptScheduledRun(KEY, job.version()));
        var paused = server.pauseJob(KEY, job.version());
        complete(run);
        clock.advance(Duration.ofMinutes(10));
        assertNull(store.acceptScheduledRun(KEY, paused.version()));
        var resumed = server.resumeJob(KEY, paused.version());
        assertNull(store.acceptScheduledRun(KEY, resumed.version()));
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> store.acceptScheduledRun(KEY, job.version())).getError());
        clock.set(NOW.plusSeconds(1200));
        var next = store.acceptScheduledRun(KEY, resumed.version());
        assertNotNull(next);
        assertEquals(NOW.plusSeconds(1200), next.scheduledAt());
    }

    /** 配置、计划游标与审计提交失败必须全部回滚。 */
    @Test
    void testUpdateAuditFailureRollsBackDefinitionAndSchedule() {
        var job = server.createJob(KEY, spec("old", 1, MisfirePolicy.SKIP), JobDefinitionState.ENABLED);
        clock.advance(Duration.ofMinutes(4));
        JobSpec newSpec = new JobSpec("scan", "new", POLICY, new Sharding(2, Map.of()), new JobSchedule("0 */10 * * * *", "UTC", MisfirePolicy.SKIP));
        jdbc.execute("ALTER TABLE simulation_record ADD CONSTRAINT reject_change CHECK (record_kind <> 'job_change')");
        try {
            assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class,
                    () -> server.updateJob(update(job, newSpec, "update"))).getError());
        } finally {
            jdbc.execute("ALTER TABLE simulation_record DROP CONSTRAINT reject_change");
        }
        assertEquals(job, server.findJob(KEY));
        assertTrue(server.queryJobChanges(KEY, 0, 10).isEmpty());
        clock.advance(Duration.ofMinutes(1));
        assertEquals(NOW.plusSeconds(300), store.acceptScheduledRun(KEY, job.version()).scheduledAt());
    }

    /** 第二个分片写入失败不能留下第一个分片或提前推进游标；同一时刻恢复后可以重新受理。 */
    @Test
    void testScheduledShardFailureRollsBackRunAndCursor() {
        var job = server.createJob(KEY, spec("input", 2, MisfirePolicy.FIRE_ONCE), JobDefinitionState.ENABLED);
        clock.advance(Duration.ofMinutes(5));
        jdbc.execute("ALTER TABLE simulation_record ADD CONSTRAINT reject_work CHECK (record_kind <> 'work' OR record_value NOT LIKE '%\"index\":1,%')");
        try {
            assertThrows(SchedulerException.class, () -> store.acceptScheduledRun(KEY, job.version()));
        } finally {
            jdbc.execute("ALTER TABLE simulation_record DROP CONSTRAINT reject_work");
        }
        assertTrue(server.queryRuns(KEY, null, 10).isEmpty());
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record WHERE record_kind = 'work'", Integer.class));
        assertNotNull(store.acceptScheduledRun(KEY, job.version()));
        assertEquals(2, server.queryWorkItems(server.queryRuns(KEY, null, 1).getFirst().runId(), null, 10).size());
    }

    /** 旧轮未知收尾后可受理新计划，旧结果与未知事实保留。 */
    @Test
    void testClosedUnknownExecutionAllowsScheduledAcceptance() {
        var job = server.createJob(KEY, spec("input", 1, MisfirePolicy.FIRE_ONCE), JobDefinitionState.ENABLED);
        var manual = server.triggerJob(KEY, "manual", null);
        var grant = server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "claim", Map.of("scan", CAPABILITY), 1, true)).getFirst();
        server.startAttempt(grant.context().attemptId(), "worker", "start");
        clock.advance(Duration.ofMinutes(11));
        server.reconcileOpenRuns(null, 10);
        assertNotNull(store.acceptScheduledRun(KEY, job.version()));
        assertEquals(2, server.queryRuns(KEY, null, 10).size());
        assertTrue(server.queryWorkItems(manual.runId(), null, 1).getFirst().unresolvedExecution());
    }

    /** 创建/更新非法Cron不得写入；能力配置也不能越过声明上限。 */
    @Test
    void testInvalidScheduleAndUnsafeConfigurationAreRejected() {
        JobSpec invalid = new JobSpec("scan", "input", POLICY, new Sharding(1, Map.of()), new JobSchedule("0 0 0 31 2 *", "UTC", MisfirePolicy.SKIP));
        assertThrows(IllegalArgumentException.class, () -> server.createJob(KEY, invalid, JobDefinitionState.ENABLED));
        assertNull(server.findJob(KEY));
        var job = server.createJob(KEY, spec("input", 1, MisfirePolicy.SKIP), JobDefinitionState.ENABLED);
        ExecutionPolicy unsafe = new ExecutionPolicy(2, RecoveryMode.INCLUDING_UNCONFIRMED, Duration.ZERO, Duration.ofMinutes(1), null);
        JobSpec unsafeSpec = new JobSpec("scan", "input", unsafe, new Sharding(1, Map.of()), job.schedule());
        assertThrows(SchedulerException.class, () -> server.updateJob(update(job, unsafeSpec, "unsafe")));
        assertEquals(job, server.findJob(KEY));
    }

    /** 后台扫描使用Store时间并跨页处理；重建Server不重置持久计划。 */
    @Test
    void testBackgroundSchedulingAndRestartKeepPersistentProgress() throws Exception {
        var job = server.createJob(KEY, spec("input", 1, MisfirePolicy.SKIP), JobDefinitionState.ENABLED);
        clock.advance(Duration.ofMinutes(5));
        try {
            server.startScheduling(Duration.ofMillis(25), 1);
            await(() -> server.queryRuns(KEY, null, 10).size() == 1);
        } finally {
            server.shutdownScheduling();
            assertTrue(server.awaitSchedulingTermination(Duration.ofSeconds(3)));
        }
        complete(server.queryRuns(KEY, null, 1).getFirst());
        WindJobServer restarted = new WindJobServer(peer, Clock.offset(clock, Duration.ofHours(2)), Duration.ofMinutes(10));
        restarted.scanScheduledJobs(null, 1);
        assertEquals(1, server.queryRuns(KEY, null, 10).size());
        clock.advance(Duration.ofMinutes(5));
        restarted.scanScheduledJobs(null, 1);
        assertEquals(2, server.queryRuns(KEY, null, 10).size());
        assertEquals(job, server.findJob(KEY));
    }

    /** DST不存在本地时间跳过，回拨重复时间产生两个不同Instant；特殊字段沿明确方言计算。 */
    @Test
    void testCronDialectAndDstBoundaries() {
        var calculator = new SpringCronScheduleCalculator();
        JobSchedule schedule = new JobSchedule("0 30 2 * * *", "America/New_York", MisfirePolicy.SKIP);
        assertEquals(Instant.parse("2026-03-09T06:30:00Z"), calculator.next(schedule, Instant.parse("2026-03-08T06:59:59Z")));
        JobSchedule overlap = new JobSchedule("0 30 1 * * *", "America/New_York", MisfirePolicy.SKIP);
        var first = calculator.next(overlap, Instant.parse("2026-11-01T04:00:00Z"));
        assertEquals(Instant.parse("2026-11-01T05:30:00Z"), first);
        assertEquals(Instant.parse("2026-11-01T06:30:00Z"), calculator.next(overlap, first));
        assertEquals(Instant.parse("2026-10-31T00:00:00Z"), calculator.next(new JobSchedule("0 0 0 L * *", "UTC", MisfirePolicy.SKIP), NOW));
        assertThrows(IllegalArgumentException.class, () -> new JobSchedule("@daily", "UTC", MisfirePolicy.SKIP));
    }

    /** 两个管理者基于同一版本修改只接受一个，成功请求重放不再次重置计划。 */
    @Test
    void testConcurrentUpdatesAcceptOneVersionAndReplayDoesNotResetPlan() throws Exception {
        var job = server.createJob(KEY, spec("initial", 1, MisfirePolicy.FIRE_ONCE), JobDefinitionState.ENABLED);
        var left = update(job, spec("left", 1, MisfirePolicy.SKIP), "left");
        var right = update(job, spec("right", 1, MisfirePolicy.SKIP), "right");
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch go = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var a = pool.submit(() -> updateTogether(left, ready, go));
            var b = pool.submit(() -> updateTogether(right, ready, go));
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            go.countDown();
            assertEquals(1, a.get(5, TimeUnit.SECONDS) + b.get(5, TimeUnit.SECONDS));
        } finally {
            go.countDown();
        }
        var accepted = server.queryJobChanges(KEY, 0, 10).getFirst();
        clock.advance(Duration.ofMinutes(6));
        assertEquals(accepted.after(), server.updateJob(accepted.request()));
        var run = store.acceptScheduledRun(KEY, accepted.after().version());
        assertNotNull(run, "重放不能按当前时间重置游标而丢掉已到时点");
        assertEquals(NOW.plusSeconds(300), run.scheduledAt());
        assertEquals(1, server.queryJobChanges(KEY, 0, 10).size());
    }

    /** 旧版本候选扫描被管理更新淘汰，不能生成旧参数运行；解除阻挡的pending不等下个周期。 */
    @Test
    void testUpdateBetweenQueryAndAcceptAndPendingPagination() {
        var job = server.createJob(KEY, spec("old", 1, MisfirePolicy.FIRE_ONCE), JobDefinitionState.ENABLED);
        var manual = server.triggerJob(KEY, "manual", null);
        clock.advance(Duration.ofMinutes(5).plusSeconds(1));
        assertNull(store.acceptScheduledRun(KEY, job.version()));
        complete(manual);
        assertEquals(KEY, store.queryDueJobs(null, 1).getFirst().key(), "下一计划未到也要扫描pending");
        AtomicBoolean updated = new AtomicBoolean();
        SchedulerStore concurrent = mock(SchedulerStore.class, delegatesTo(store));
        doAnswer(invocation -> {
            if (updated.compareAndSet(false, true)) {
                server.updateJob(update(job, spec("new", 2, MisfirePolicy.SKIP), "update"));
            }
            return store.acceptScheduledRun(invocation.getArgument(0), invocation.getArgument(1));
        }).when(concurrent).acceptScheduledRun(any(), anyLong());
        var scanning = new WindJobServer(concurrent, clock, Duration.ofMinutes(10));
        scanning.scanScheduledJobs(null, 1);
        assertEquals(1, server.queryRuns(KEY, null, 10).size());
        assertTrue(store.queryDueJobs(null, 10).isEmpty(), "更新应清除旧pending");
        clock.set(NOW.plusSeconds(600));
        var next = store.acceptScheduledRun(KEY, server.findJob(KEY).version());
        assertEquals("new", next.parameters());
        assertEquals(2, next.sharding().count());
    }

    /** 手动请求即使恰好使用计划显示身份，也不会与自动触发共享去重记录。 */
    @Test
    void testManualAndScheduledTriggerNamespacesAreSeparate() {
        var job = server.createJob(KEY, spec("input", 1, MisfirePolicy.SKIP), JobDefinitionState.ENABLED);
        String sameDisplayId = "schedule:" + job.version() + ":" + NOW.plusSeconds(300);
        var manual = server.triggerJob(KEY, sameDisplayId, null);
        complete(manual);
        clock.advance(Duration.ofMinutes(5));
        var scheduled = store.acceptScheduledRun(KEY, job.version());
        assertNotNull(scheduled);
        assertEquals(RunTriggerType.SCHEDULED, scheduled.trigger());
        assertEquals(manual.runId(), server.triggerJob(KEY, sameDisplayId, null).runId());
        assertEquals(2, server.queryRuns(KEY, null, 10).size());
    }

    /** 每秒计划停机一年也只合并一次，不创建逐秒历史；回拨日期取最后一个偏移的时点。 */
    @Test
    void testLongGapAndDstOverlapSelectLastDueInstant() {
        JobSpec frequent = new JobSpec("scan", "input", POLICY, new Sharding(1, Map.of()), new JobSchedule("* * * * * *", "UTC", MisfirePolicy.FIRE_ONCE));
        var job = server.createJob(KEY, frequent, JobDefinitionState.ENABLED);
        clock.advance(Duration.ofDays(365).plusMillis(250));
        var run = store.acceptScheduledRun(KEY, job.version());
        assertEquals(NOW.plus(Duration.ofDays(365)), run.scheduledAt());
        assertEquals(1, server.queryRuns(KEY, null, 10).size());
        complete(run);
        clock.set(Instant.parse("2027-11-07T04:00:00Z"));
        var overlapSpec = new JobSpec("scan", "overlap", POLICY, new Sharding(1, Map.of()), new JobSchedule("0 30 1 * * *", "America/New_York", MisfirePolicy.FIRE_ONCE));
        var changed = server.updateJob(update(job, overlapSpec, "overlap"));
        clock.set(Instant.parse("2027-11-07T06:45:00Z"));
        var overlapped = store.acceptScheduledRun(KEY, changed.version());
        assertEquals(Instant.parse("2027-11-07T06:30:00Z"), overlapped.scheduledAt());
    }

    /** 受理后更新为手动任务会清除计划；退役后只允许重放已接受的更新请求。 */
    @Test
    void testRemoveScheduleRetirementAndAcceptedUpdateReplay() {
        var job = server.createJob(KEY, spec("input", 1, MisfirePolicy.SKIP), JobDefinitionState.ENABLED);
        var manualSpec = new JobSpec("scan", "manual", POLICY, new Sharding(1, Map.of()), null);
        var request = update(job, manualSpec, "remove");
        var changed = server.updateJob(request);
        assertNull(changed.schedule());
        clock.advance(Duration.ofHours(1));
        assertTrue(store.queryDueJobs(null, 10).isEmpty());
        var retired = server.retireJob(KEY, changed.version());
        assertEquals(changed, server.updateJob(request));
        assertEquals(retired, server.findJob(KEY));
        assertThrows(SchedulerException.class, () -> server.updateJob(update(retired, spec("again", 1, MisfirePolicy.SKIP), "again")));
    }

    /** 第一页长期pending时仍推进后续页，分页全序与查询范围一致。 */
    @Test
    void testBlockedPendingDoesNotStarveLaterScheduledPage() throws Exception {
        var first = server.createJob(KEY, spec("input", 1, MisfirePolicy.FIRE_ONCE), JobDefinitionState.ENABLED);
        JobKey laterKey = new JobKey(KEY.application(), "zzz");
        server.createJob(laterKey, spec("input", 1, MisfirePolicy.SKIP), JobDefinitionState.ENABLED);
        server.triggerJob(KEY, "manual", null);
        clock.advance(Duration.ofMinutes(5).plusSeconds(1));
        assertNull(store.acceptScheduledRun(KEY, first.version()));
        assertEquals(KEY, store.queryDueJobs(null, 1).getFirst().key());
        assertEquals(laterKey, store.queryDueJobs(KEY, 1).getFirst().key());
        try {
            server.startScheduling(Duration.ofMillis(25), 1);
            await(() -> server.queryRuns(laterKey, null, 10).size() == 1);
            assertEquals(1, server.queryRuns(KEY, null, 10).size());
            assertEquals(RunTriggerType.SCHEDULED, server.queryRuns(laterKey, null, 1).getFirst().trigger());
        } finally {
            server.shutdownScheduling();
            assertTrue(server.awaitSchedulingTermination(Duration.ofSeconds(3)));
        }
    }

    /** 旧构造与缺字段 JSON 仍表示手动定义，不凭旧字段猜测计划。 */
    @Test
    void testLegacyJsonAndConstructorsKeepManualMeaning() {
        var old = server.createJob(KEY, "scan", "input", POLICY, JobDefinitionState.ENABLED);
        var json = (ObjectNode) mapper.valueToTree(old);
        json.remove("schedule");
        assertNull(mapper.treeToValue(json, JobDefinition.class).schedule());
        var run = server.triggerJob(KEY, "manual", null);
        var runJson = (ObjectNode) mapper.valueToTree(run);
        runJson.remove("schedule");
        runJson.remove("trigger");
        var loaded = mapper.treeToValue(runJson, JobRun.class);
        assertEquals(RunTriggerType.MANUAL, loaded.trigger());
        assertNull(loaded.schedule());
    }

    private int updateTogether(UpdateJobRequest request, CountDownLatch ready, CountDownLatch go) throws InterruptedException {
        ready.countDown();
        go.await();
        try {
            server.updateJob(request);
            return 1;
        } catch (SchedulerException failure) {
            assertEquals(SchedulerError.STATE_CONFLICT, failure.getError());
            return 0;
        }
    }

    private JobSpec spec(String parameters, int count, MisfirePolicy policy) {
        return new JobSpec("scan", parameters, POLICY, new Sharding(count, Map.of()), new JobSchedule("0 */5 * * * *", "UTC", policy));
    }

    private UpdateJobRequest update(JobDefinition before, JobSpec spec, String requestId) {
        return new UpdateJobRequest(before.key(), before.version(), requestId, spec, "operator", "测试配置修改");
    }

    private void complete(JobRun run) {
        var assignments = server.claimShards(new ClaimWorkRequest(run.jobKey().application(), "worker", "complete-" + run.runId(),
                Map.of(run.handlerKey(), CAPABILITY), run.sharding().count(), true));
        for (var assignment : assignments) {
            assertEquals(run.runId(), assignment.context().runId());
            server.startAttempt(assignment.context().attemptId(), "worker", "start");
            server.report(new ReportExecutionRequest(assignment.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null));
        }
        assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
    }

    private void await(BooleanSupplier condition) throws InterruptedException {
        long until = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < until) {
            if (condition.getAsBoolean()) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertTrue(condition.getAsBoolean(), "正式计划未在期限内推进");
    }
}
