package com.wind.tianshu.server.service;

import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.enums.AttemptStatus;
import com.wind.tianshu.core.enums.JobRunStatus;
import com.wind.tianshu.core.enums.OverlapPolicy;
import com.wind.tianshu.core.enums.RerunScope;
import com.wind.tianshu.core.enums.ShardStatus;
import com.wind.tianshu.core.protocol.AttemptLogBatch;
import com.wind.tianshu.core.protocol.JobRegistration;
import com.wind.tianshu.core.protocol.ShardAttemptDirective;
import com.wind.tianshu.core.protocol.ShardAttemptId;
import com.wind.tianshu.core.protocol.ShardExecutionTask;
import com.wind.tianshu.core.protocol.WindProtocolException;
import com.wind.tianshu.core.protocol.WorkerCompleteRequest;
import com.wind.tianshu.core.protocol.WorkerHeartbeatRequest;
import com.wind.tianshu.core.protocol.WorkerPollRequest;
import com.wind.tianshu.core.protocol.WorkerRegisterRequest;
import com.wind.tianshu.core.protocol.WorkerRegisterResponse;
import com.wind.tianshu.core.protocol.enums.AttemptDirective;
import com.wind.tianshu.core.protocol.enums.ProtocolErrorCode;
import com.wind.tianshu.server.view.ShardView;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static com.wind.tianshu.server.service.TestScheduler.START;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SchedulingServiceTests {

    private static final String APP = "orders";
    private static final String WORKER = "east";
    private static final String JOB = "export";

    private final TestScheduler db = new TestScheduler();
    private final Scheduler scheduler = db.scheduler;
    private final JobGovernanceService jobs = scheduler.governance();
    private final ShardLeaseCoordinator leases = scheduler.leases();

    @Test
    void testSettingsAndWireLeaseRequireThreeHeartbeats() {
        SchedulerSettings settings = SchedulerSettings.defaults();
        Duration minimum = settings.heartbeatInterval().multipliedBy(3);
        Duration shortLease = minimum.minusMillis(1);
        assertThrows(IllegalArgumentException.class, () -> new SchedulerSettings(shortLease, settings.heartbeatInterval(),
                settings.misfireThreshold(), settings.maxPollWait(), settings.pollCheckInterval(), settings.workerExpiry(),
                settings.batchSize(), settings.maxFailovers()));
        long intervalMillis = settings.heartbeatInterval().toMillis();
        assertThrows(IllegalArgumentException.class, () -> new WorkerRegisterResponse(intervalMillis, shortLease.toMillis()));
        WorkerRegisterResponse actual = leases.register(new WorkerRegisterRequest(APP, WORKER, Set.of(JOB), 1, List.of()));
        assertEquals(new WorkerRegisterResponse(intervalMillis, minimum.toMillis()), actual);
    }

    @Test
    void testBatchSqlCountIsConstantForPollRenewalWithLogsAndOrphanRecovery() {
        List<Integer> single = countStatements(1);
        List<Integer> many = countStatements(64);
        assertEquals(single, many);
        assertTrue(many.stream().allMatch(count -> count > 0), many.toString());
        assertTrue(many.getFirst() <= 6, many.toString());
        // 心跳先锁定节点读取序号，再决定是否允许本批更新，额外开销与分片数无关。
        assertTrue(many.get(1) <= 7, many.toString());
        assertTrue(many.getLast() <= 6, many.toString());
    }

    @Test
    void testConcurrentLastShardsFlushOneBufferWithoutChangingConfigVersion() throws Exception {
        Scheduler peer = db.replica();
        WindJobDefinition job = WindJobDefinition.builder(JOB).sharding(2).fixedRate(Duration.ofSeconds(1))
                .overlap(OverlapPolicy.BUFFER_ONE).build();
        register(job);
        db.clock.set(START.plusSeconds(1));
        assertEquals(1, scheduler.triggers().fireDue());
        List<ShardExecutionTask> tasks = poll(2);
        db.clock.set(START.plusSeconds(3));
        assertEquals(0, peer.triggers().fireDue());
        String original = tasks.getFirst().attemptId().runId();
        assertEquals(START.plusSeconds(3), jobs.getJob(APP, JOB).bufferedTriggerAt());
        CyclicBarrier start = new CyclicBarrier(2);
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<Boolean> first = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return leases.complete(success(tasks.getFirst().attemptId()));
            });
            Future<Boolean> last = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return peer.leases().complete(success(tasks.getLast().attemptId()));
            });
            assertTrue(first.get(5, TimeUnit.SECONDS));
            assertTrue(last.get(5, TimeUnit.SECONDS));
        }
        assertEquals(JobRunStatus.SUCCEEDED, jobs.getRun(APP, original).status());
        assertEquals(2, jobs.runs(APP, JOB, 1, 10).total());
        assertEquals(START.plusSeconds(3), poll(2).getFirst().scheduledAt());
        assertEquals(1, jobs.getJob(APP, JOB).version());
    }

    @Test
    void testConfirmedOmissionIsNotAnOrphanAndLateCompleteWinsBeforeReap() {
        register(WindJobDefinition.builder(JOB).manual().build());
        String run = trigger();
        ShardAttemptId attemptId = poll(1).getFirst().attemptId();
        WorkerHeartbeatRequest pulse = new WorkerHeartbeatRequest(APP, WORKER, 1, List.of(attemptId), List.of());
        assertEquals(List.of(new ShardAttemptDirective(attemptId, AttemptDirective.CONTINUE)), leases.heartbeat(pulse).directives());
        db.clock.set(START.plusSeconds(21));
        leases.heartbeat(new WorkerHeartbeatRequest(APP, WORKER, 2, List.of(), List.of()));
        assertTrue(poll(1).isEmpty());
        db.clock.set(START.plusSeconds(30).plusMillis(1));
        assertEquals(List.of(new ShardAttemptDirective(attemptId, AttemptDirective.FENCED)), leases.heartbeat(pulse).directives());
        assertTrue(leases.complete(success(attemptId)));
        assertFalse(leases.complete(success(attemptId)));
        assertEquals(0, scheduler.reaper().reap());
        assertEquals(AttemptStatus.SUCCEEDED, jobs.attempts(APP, run, 0, 1, 10).items().getFirst().status());
        assertEquals(JobRunStatus.SUCCEEDED, jobs.getRun(APP, run).status());
        assertTrue(poll(1).isEmpty());
    }

    @Test
    void testReapFencesLateCompleteAtExpiry() {
        register(WindJobDefinition.builder(JOB).manual().build());
        String run = trigger();
        ShardAttemptId attemptId = poll(1).getFirst().attemptId();
        db.clock.set(START.plusSeconds(30));
        assertEquals(1, scheduler.reaper().reap());
        assertFalse(leases.complete(success(attemptId)));
        assertEquals(0, db.replica().reaper().reap());
        assertEquals(AttemptStatus.LOST, jobs.attempts(APP, run, 0, 1, 10).items().getFirst().status());
        assertEquals(1, jobs.shards(APP, run, 1, 10).items().getFirst().failoverCount());
    }

    @Test
    void testHeartbeatBeforeReaperReclaimsOnlyUnreportedExpiredLeaseWithoutChargingBudget() {
        register(WindJobDefinition.builder(JOB).manual().sharding(2).build());
        String run = trigger();
        List<ShardExecutionTask> tasks = poll(2);
        ShardAttemptId reported = tasks.getFirst().attemptId();
        ShardAttemptId orphan = tasks.getLast().attemptId();
        db.clock.set(START.plusSeconds(31));
        WorkerHeartbeatRequest pulse = new WorkerHeartbeatRequest(APP, WORKER, 1, List.of(reported), List.of());
        assertEquals(List.of(new ShardAttemptDirective(reported, AttemptDirective.FENCED)), leases.heartbeat(pulse).directives());
        leases.heartbeat(new WorkerHeartbeatRequest(APP, WORKER, 2, List.of(), List.of()));

        List<ShardView> slices = jobs.shards(APP, run, 1, 10).items();
        assertEquals(ShardStatus.RUNNING, slices.getFirst().status());
        assertEquals(START.plusSeconds(30), slices.getFirst().leaseExpireAt());
        assertEquals(ShardStatus.PENDING, slices.getLast().status());
        assertEquals(0, slices.getLast().failureCount());
        assertEquals(0, slices.getLast().failoverCount());
        assertEquals(AttemptStatus.LOST, jobs.attempts(APP, run, orphan.shardIndex(), 1, 10).items().getFirst().status());
        assertFalse(leases.complete(success(orphan)));
        assertEquals(1, db.replica().reaper().reap());
        assertEquals(1, jobs.shards(APP, run, 1, 10).items().getFirst().failoverCount());
    }

    @Test
    void testExpiredOmissionCannotReopenCancelledRun() {
        register(WindJobDefinition.builder(JOB).manual().build());
        String run = trigger();
        ShardAttemptId attemptId = poll(1).getFirst().attemptId();
        jobs.cancelRun(APP, run, null, "ops");
        db.clock.set(START.plusSeconds(31));
        leases.heartbeat(new WorkerHeartbeatRequest(APP, WORKER, 1, List.of(), List.of()));
        assertTrue(leases.complete(success(attemptId)));
        assertEquals(AttemptStatus.CANCELLED, jobs.attempts(APP, run, 0, 1, 10).items().getFirst().status());
        assertEquals(JobRunStatus.CANCELLED, jobs.getRun(APP, run).status());
    }

    @Test
    void testStealingStartsAtTwoPollIntervalsWhileOtherWorkerIsStillActive() {
        register(WindJobDefinition.builder(JOB).manual().sharding(2).build());
        leases.register(new WorkerRegisterRequest(APP, "west", Set.of(JOB), 2, List.of()));
        trigger();
        assertEquals(1, poll(2).size());
        db.clock.set(START.plusMillis(1999));
        assertTrue(poll(2).isEmpty());
        db.clock.set(START.plusSeconds(2));
        assertEquals(1, poll(2).size());
        assertEquals(2, jobs.workers(APP, 1, 10).total());
    }

    @Test
    void testStaleHeartbeatCannotRenewAppendLogsOrReclaimNewLease() {
        register(WindJobDefinition.builder(JOB).manual().sharding(2).build());
        String run = trigger();
        ShardAttemptId first = poll(1).getFirst().attemptId();
        leases.heartbeat(new WorkerHeartbeatRequest(APP, WORKER, 3, List.of(first), List.of()));
        ShardAttemptId second = poll(1).getFirst().attemptId();

        db.clock.set(START.plusSeconds(21));
        var stale = db.replica().leases().heartbeat(new WorkerHeartbeatRequest(APP, WORKER, 2, List.of(first),
                List.of(new AttemptLogBatch(first, List.of("迟到日志")))));
        assertEquals(List.of(new ShardAttemptDirective(first, AttemptDirective.CONTINUE)), stale.directives());
        assertEquals(START, jobs.workers(APP, 1, 10).items().getFirst().lastHeartbeatAt());
        assertEquals(START.plusSeconds(30), jobs.shards(APP, run, 1, 10).items().getFirst().leaseExpireAt());
        assertTrue(jobs.logs(APP, run, 0, 1).isEmpty());
        assertTrue(poll(1).isEmpty());
        assertTrue(leases.complete(success(second)));
        assertTrue(leases.complete(success(first)));
    }

    @Test
    void testReregistrationResetsSequenceAndGraceProtectsUnconfirmedLease() {
        WindJobDefinition job = WindJobDefinition.builder(JOB).manual().build();
        register(job);
        leases.heartbeat(new WorkerHeartbeatRequest(APP, WORKER, 9, List.of(), List.of()));
        register(job);
        String run = trigger();
        ShardAttemptId first = poll(1).getFirst().attemptId();
        db.clock.set(START.plusMillis(19999));
        leases.heartbeat(new WorkerHeartbeatRequest(APP, WORKER, 1, List.of(), List.of()));
        assertTrue(poll(1).isEmpty());
        db.clock.set(START.plusSeconds(20));
        leases.heartbeat(new WorkerHeartbeatRequest(APP, WORKER, 1, List.of(), List.of()));
        assertEquals(AttemptStatus.LOST, jobs.attempts(APP, run, 0, 1, 10).items().getFirst().status());
        ShardView released = jobs.shards(APP, run, 1, 10).items().getFirst();
        assertEquals(0, released.failureCount());
        assertEquals(0, released.failoverCount());
        assertEquals(first.attemptEpoch() + 1, poll(1).getFirst().attemptId().attemptEpoch());
    }

    @Test
    void testUnregisteredWorkerHasDistinctErrorCode() {
        WindProtocolException claim = assertThrows(WindProtocolException.class, () -> poll(1));
        WindProtocolException pulse = assertThrows(WindProtocolException.class,
                () -> leases.heartbeat(new WorkerHeartbeatRequest(APP, WORKER, 1, List.of(), List.of())));
        assertEquals(ProtocolErrorCode.WORKER_UNREGISTERED, claim.getProtocolErrorCode());
        assertEquals(ProtocolErrorCode.WORKER_UNREGISTERED, pulse.getProtocolErrorCode());
        assertEquals(404, pulse.getHttpStatus());
    }

    @Test
    void testPartialRerunRetainsFailedAndCancelledSlicesWithOriginalParameters() {
        register(WindJobDefinition.builder(JOB).manual().sharding("a", "b", "c").build());
        String source = trigger();
        List<ShardExecutionTask> tasks = poll(2);
        assertTrue(leases.complete(success(tasks.getFirst().attemptId())));
        assertTrue(leases.complete(new WorkerCompleteRequest(APP, WORKER, tasks.getLast().attemptId(),
                AttemptStatus.FAILED, false, "失败", List.of())));
        jobs.cancelRun(APP, source, null, "ops");
        assertEquals(List.of(ShardStatus.SUCCEEDED, ShardStatus.FAILED, ShardStatus.CANCELLED),
                jobs.shards(APP, source, 1, 10).items().stream().map(ShardView::status).toList());
        db.clock.set(START.plusSeconds(1));
        String rerun = jobs.rerun(APP, source, RerunScope.UNSUCCEEDED, "request", "ops");
        assertEquals(rerun, db.replica().governance().rerun(APP, source, RerunScope.UNSUCCEEDED, "request", "ops"));
        assertEquals(START, jobs.getRun(APP, rerun).scheduledAt());
        List<ShardView> slices = jobs.shards(APP, rerun, 1, 10).items();
        assertEquals(List.of(1, 2), slices.stream().map(ShardView::shardIndex).toList());
        assertEquals(List.of("b", "c"), slices.stream().map(ShardView::shardParameter).toList());
        assertTrue(slices.stream().allMatch(slice -> slice.shardTotal() == 3 && slice.attemptEpoch() == 0));
    }

    @Test
    void testBroadcastRerunUsesCurrentTargetsOnlyForFullRerun() {
        register(WindJobDefinition.builder(JOB).manual().broadcast().build());
        String source = trigger();
        jobs.cancelRun(APP, source, null, "ops");
        String partial = jobs.rerun(APP, source, RerunScope.UNSUCCEEDED, "old", "ops");
        assertEquals(WORKER, jobs.shards(APP, partial, 1, 10).items().getFirst().targetWorkerId());

        db.clock.set(START.plusSeconds(31));
        leases.register(new WorkerRegisterRequest(APP, "other", Set.of("another"), 2, List.of()));
        assertEquals(ProtocolErrorCode.CONFLICT, assertThrows(WindProtocolException.class,
                () -> jobs.rerun(APP, source, RerunScope.ALL, null, "ops")).getProtocolErrorCode());
        leases.register(new WorkerRegisterRequest(APP, "west", Set.of(JOB), 2, List.of()));
        WindProtocolException offline = assertThrows(WindProtocolException.class,
                () -> jobs.rerun(APP, source, RerunScope.UNSUCCEEDED, "new", "ops"));
        assertEquals(409, offline.getHttpStatus());
        assertTrue(offline.getMessage().contains("全量"));
        assertEquals(partial, jobs.rerun(APP, source, RerunScope.UNSUCCEEDED, "old", "ops"));
        String full = jobs.rerun(APP, source, RerunScope.ALL, "new", "ops");
        assertEquals("west", jobs.shards(APP, full, 1, 10).items().getFirst().targetWorkerId());
        assertEquals(1, jobs.shards(APP, full, 1, 10).total());
    }

    @Test
    void testRegistrationRollbackAndReplayLeavePlanAndAuditUntouched() {
        WindJobDefinition job = WindJobDefinition.builder(JOB).fixedRate(Duration.ofSeconds(1)).build();
        WorkerRegisterRequest invalid = new WorkerRegisterRequest(APP, WORKER, Set.of(JOB), 1,
                List.of(new JobRegistration(job, true), new JobRegistration(job, false)));
        assertThrows(IllegalArgumentException.class, () -> leases.register(invalid));
        assertEquals(0, jobs.jobs(APP, 1, 20).total());
        assertEquals(0, jobs.workers(APP, 1, 20).total());
        register(job);
        db.clock.set(START.plusMillis(800));
        register(job);
        assertEquals(START.plusSeconds(1), jobs.getJob(APP, JOB).nextTriggerAt());
        assertEquals(1, jobs.getJob(APP, JOB).version());
        assertEquals(0, jobs.audits(APP, 1, 20).total());
    }

    @Test
    void testReconfigurationPreservesFrozenRunAndFailedAuditRollsBackWrite() throws Exception {
        register(WindJobDefinition.builder(JOB).manual().parameter("tenant", "one").build());
        String run = trigger();
        WindJobDefinition revised = WindJobDefinition.builder(JOB).manual().parameter("tenant", "two").build();
        assertThrows(IllegalArgumentException.class, () -> jobs.saveJob(APP, revised, true, 1L, " "));
        assertEquals(1, jobs.getJob(APP, JOB).version());
        jobs.saveJob(APP, revised, true, 1L, "operator");
        assertEquals("one", poll(1).getFirst().parameters().get("tenant"));
        assertEquals("one", jobs.getRun(APP, run).parameters().get("tenant"));
        assertEquals("two", jobs.getJob(APP, JOB).definition().parameters().get("tenant"));
        assertEquals(2, jobs.audits(APP, 1, 20).total());
    }

    @Test
    void testUnclaimedBroadcastTerminatesWhenTargetDisappearsWithoutInventingAttempt() {
        register(WindJobDefinition.builder(JOB).manual().broadcast().build());
        String run = trigger();
        db.clock.set(START.plus(Duration.ofMinutes(6)));
        scheduler.reaper().reap();
        assertEquals(JobRunStatus.FAILED, jobs.getRun(APP, run).status());
        assertEquals(ShardStatus.FAILED, jobs.shards(APP, run, 1, 10).items().getFirst().status());
        assertEquals(0, jobs.attempts(APP, run, 0, 1, 10).total());
        assertEquals(0, jobs.workers(APP, 1, 10).total());
    }

    @Test
    void testShutdownDoesNotTargetDepartingNodeInBufferedBroadcast() throws Exception {
        register(WindJobDefinition.builder(JOB).broadcast().fixedRate(Duration.ofSeconds(1))
                .overlap(OverlapPolicy.BUFFER_ONE).build());
        db.clock.set(START.plusSeconds(1));
        assertEquals(1, scheduler.triggers().fireDue());
        ShardAttemptId attemptId = poll(1).getFirst().attemptId();
        db.clock.set(START.plusSeconds(2));
        assertEquals(0, scheduler.triggers().fireDue());
        leases.register(new WorkerRegisterRequest(APP, "west", Set.of(JOB), 2, List.of()));
        assertTrue(leases.complete(new WorkerCompleteRequest(APP, WORKER, attemptId, AttemptStatus.WORKER_SHUTDOWN,
                false, null, List.of())));
        List<ShardExecutionTask> newRun = leases.tryClaim(new WorkerPollRequest(APP, "west", 2, 0)).tasks();
        assertEquals(1, newRun.size());
        assertEquals(1, newRun.getFirst().shard().total());
        assertEquals(JobRunStatus.FAILED, jobs.getRun(APP, attemptId.runId()).status());
    }

    @Test
    void testTimeoutBeforeCancellationRemainsTimedOutWithoutRetry() throws Exception {
        register(WindJobDefinition.builder(JOB).manual().executionTimeout(Duration.ofSeconds(2)).build());
        String run = trigger();
        ShardAttemptId attemptId = poll(1).getFirst().attemptId();
        db.clock.set(START.plusSeconds(3));
        jobs.cancelRun(APP, run, "操作延迟", "operator");
        db.clock.set(START.plusSeconds(31));
        assertTrue(leases.complete(success(attemptId)));
        assertEquals(JobRunStatus.FAILED, jobs.getRun(APP, run).status());
        assertEquals(AttemptStatus.TIMED_OUT, jobs.attempts(APP, run, 0, 1, 10).items().getFirst().status());
        assertEquals(1, jobs.shards(APP, run, 1, 10).items().getFirst().failureCount());
    }

    @Test
    void testTimeoutOnFirstHeartbeatConfirmsDeliveryButDoesNotExtendLease() throws Exception {
        register(WindJobDefinition.builder(JOB).manual().executionTimeout(Duration.ofSeconds(1)).build());
        String run = trigger();
        ShardAttemptId attemptId = poll(1).getFirst().attemptId();
        db.clock.set(START.plusSeconds(21));
        WorkerHeartbeatRequest pulse = new WorkerHeartbeatRequest(APP, WORKER, 1, List.of(attemptId), List.of());
        assertEquals(List.of(new ShardAttemptDirective(attemptId, AttemptDirective.TIMEOUT)), leases.heartbeat(pulse).directives());
        leases.heartbeat(new WorkerHeartbeatRequest(APP, WORKER, 2, List.of(), List.of()));
        assertTrue(poll(1).isEmpty());
        assertEquals(START.plusSeconds(30), jobs.shards(APP, run, 1, 10).items().getFirst().leaseExpireAt());
        assertTrue(leases.complete(success(attemptId)));
        assertEquals(AttemptStatus.TIMED_OUT, jobs.attempts(APP, run, 0, 1, 10).items().getFirst().status());
    }

    @Test
    void testRegistrationRejectsUnplannableFanout() {
        assertThrows(IllegalArgumentException.class,
                () -> register(WindJobDefinition.builder(JOB).manual().sharding(10_001).build()));
        assertEquals(0, jobs.jobs(APP, 1, 10).total());
        register(WindJobDefinition.builder(JOB).manual().sharding(10_000).build());
        assertEquals(10_000, jobs.getJob(APP, JOB).definition().dispatch().shardCount());
    }

    @Test
    void testConcurrentCancelAndUndeliveredClaimCannotLeaveAPendingShard() throws Exception {
        Scheduler peer = db.replica();
        register(WindJobDefinition.builder(JOB).manual().sharding(2).build());
        String run = trigger();
        assertEquals(1, poll(1).size());
        db.clock.set(START.plusSeconds(21));
        CyclicBarrier start = new CyclicBarrier(2);
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<?> cancel = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                jobs.cancelRun(APP, run, null, "operator");
                return null;
            });
            Future<?> heartbeat = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return peer.leases().heartbeat(new WorkerHeartbeatRequest(APP, WORKER, 2, List.of(), List.of()));
            });
            cancel.get(5, TimeUnit.SECONDS);
            heartbeat.get(5, TimeUnit.SECONDS);
        }
        db.clock.set(START.plusSeconds(31));
        peer.reaper().reap();
        assertEquals(JobRunStatus.CANCELLED, jobs.getRun(APP, run).status());
        assertTrue(jobs.shards(APP, run, 1, 10).items().stream().allMatch(task -> task.status() == ShardStatus.CANCELLED));
    }

    @Test
    void testPurgeHistoryRemovesExpiredTerminalRunsCascadesDetailsAndPreservesRunningAndRecent() {
        register(WindJobDefinition.builder(JOB).manual().sharding(2).build());
        String requestId = "retained-request";
        String expiredRun = jobs.triggerJob(APP, JOB, Map.of(), null, requestId, "ops");
        for (ShardExecutionTask task : poll(2)) {
            assertTrue(leases.complete(new WorkerCompleteRequest(APP, WORKER, task.attemptId(),
                    AttemptStatus.SUCCEEDED, false, null, List.of("完成日志"))));
        }
        assertEquals(JobRunStatus.SUCCEEDED, jobs.getRun(APP, expiredRun).status());

        String activeRun = trigger();
        assertEquals(2, poll(2).size());

        db.clock.set(START.plus(Duration.ofDays(6)));
        String recentCompletedRun = trigger();
        for (ShardExecutionTask task : poll(2)) {
            assertTrue(leases.complete(success(task.attemptId())));
        }
        assertEquals(JobRunStatus.SUCCEEDED, jobs.getRun(APP, recentCompletedRun).status());

        Duration retention = Duration.ofDays(7);
        ExpiredLeaseReaper reaper = singleRunBatches(retention);
        db.clock.set(START.plus(retention));
        assertEquals(0, reaper.purgeHistory());
        assertEquals(3, jobs.audits(APP, 1, 10).total());

        db.clock.set(START.plus(retention).plusMillis(1));
        assertEquals(0, singleRunBatches(null).purgeHistory());
        assertEquals(3, jobs.audits(APP, 1, 10).total());
        assertEquals(List.of("完成日志"), jobs.logs(APP, expiredRun, 0, 1));
        assertEquals(expiredRun, jobs.triggerJob(APP, JOB, Map.of(), null, requestId, "ops"));
        assertEquals(1, reaper.purgeHistory());
        assertEquals(0, reaper.purgeHistory());

        WindProtocolException missingRun = assertThrows(WindProtocolException.class, () -> jobs.getRun(APP, expiredRun));
        assertEquals(ProtocolErrorCode.NOT_FOUND, missingRun.getProtocolErrorCode());
        assertFalse(leases.complete(success(new ShardAttemptId(expiredRun, 0, 1))));
        assertEquals(0, db.store.shards().byRun(expiredRun).size());
        assertEquals(0, db.store.attempts().list(expiredRun, 0, 1, 10).total());

        assertEquals(JobRunStatus.RUNNING, jobs.getRun(APP, activeRun).status());
        assertEquals(2, jobs.shards(APP, activeRun, 1, 10).total());
        assertEquals(AttemptStatus.RUNNING, jobs.attempts(APP, activeRun, 0, 1, 10).items().getFirst().status());
        assertEquals(JobRunStatus.SUCCEEDED, jobs.getRun(APP, recentCompletedRun).status());
        // START 时刻产生的两条早期触发审计已被清理，第 6 天的新触发审计仍保留。
        assertEquals(1, jobs.audits(APP, 1, 10).total());
        assertEquals(recentCompletedRun, jobs.audits(APP, 1, 10).items().getFirst().runId());

        String newRun = jobs.triggerJob(APP, JOB, Map.of(), null, requestId, "ops");
        assertNotEquals(expiredRun, newRun);
        assertEquals(JobRunStatus.RUNNING, jobs.getRun(APP, newRun).status());
    }

    /**
     * 两个副本同时清理同一毫秒完成的运行。单批一条且每轮最多十批，两个副本合计只能清理二十条。
     *
     * @throws Exception 副本未及时完成或并发清理失败
     */
    @Test
    void testConcurrentPurgeHistoryCountsEachRunOnceAndResumesNextRound() throws Exception {
        register(WindJobDefinition.builder(JOB).manual().build());
        List<String> runs = new ArrayList<>();
        for (int i = 0; i < 21; i++) {
            runs.add(completeRun());
        }
        db.clock.set(START.plus(Duration.ofDays(8)));
        ExpiredLeaseReaper first = singleRunBatches(Duration.ofDays(7));
        ExpiredLeaseReaper second = singleRunBatches(Duration.ofDays(7));
        CyclicBarrier start = new CyclicBarrier(2);
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<Integer> one = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return first.purgeHistory();
            });
            Future<Integer> two = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return second.purgeHistory();
            });
            assertEquals(10, one.get(5, TimeUnit.SECONDS));
            assertEquals(10, two.get(5, TimeUnit.SECONDS));
        }
        assertEquals(1, jobs.runs(APP, JOB, 1, 10).total());
        assertEquals(1, jobs.audits(APP, 1, 10).total());
        assertEquals(1, first.purgeHistory());
        assertEquals(0, second.purgeHistory());
        assertEquals(0, jobs.runs(APP, JOB, 1, 10).total());
        assertEquals(0, jobs.audits(APP, 1, 10).total());
        for (String run : runs) {
            assertTrue(db.store.shards().byRun(run).isEmpty());
            assertEquals(0, db.store.attempts().list(run, 0, 1, 10).total());
        }
    }

    /**
     * 源运行被重跑事务锁定时，其他副本仍可清理其余过期运行，待锁释放后再清理源运行。
     */
    @Test
    void testPurgeHistorySkipsLockedSourceUntilNextRound() {
        register(WindJobDefinition.builder(JOB).manual().build());
        String source = completeRun();
        db.clock.set(START.plusMillis(1));
        String other = completeRun();
        db.clock.set(START.plus(Duration.ofDays(8)));
        ExpiredLeaseReaper peer = singleRunBatches(Duration.ofDays(7));
        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            db.store.tx().executeWithoutResult(tx -> {
                db.store.runs().find(source, true).orElseThrow();
                assertEquals(1, CompletableFuture.supplyAsync(peer::purgeHistory, pool)
                        .orTimeout(5, TimeUnit.SECONDS).join());
                assertTrue(db.store.runs().findHeader(other).isEmpty());
                assertEquals(JobRunStatus.SUCCEEDED, jobs.getRun(APP, source).status());
                assertEquals(1, jobs.shards(APP, source, 1, 10).total());
                assertEquals(1, jobs.attempts(APP, source, 0, 1, 10).total());
            });
        }
        assertEquals(1, peer.purgeHistory());
        WindProtocolException missing = assertThrows(WindProtocolException.class,
                () -> jobs.rerun(APP, source, RerunScope.ALL, null, "ops"));
        assertEquals(ProtocolErrorCode.NOT_FOUND, missing.getProtocolErrorCode());
    }

    /**
     * 测试表要求两个运行至少保留一个。无论先删哪个，第二批都应失败并回滚明细，第一批仍已提交。
     */
    @Test
    void testPurgeHistoryRollsBackOnlyTheFailedBatch() {
        register(WindJobDefinition.builder(JOB).manual().build());
        String first = completeRun();
        String second = completeRun();
        db.jdbc.execute("""
                CREATE TABLE retained_run (
                    first_id VARCHAR(36) REFERENCES tianshu_run(run_id) ON DELETE SET NULL,
                    second_id VARCHAR(36) REFERENCES tianshu_run(run_id) ON DELETE SET NULL,
                    CHECK (first_id IS NOT NULL OR second_id IS NOT NULL)
                )
                """);
        db.jdbc.update("INSERT INTO retained_run (first_id, second_id) VALUES (?, ?)", first, second);
        db.clock.set(START.plus(Duration.ofDays(8)));
        ExpiredLeaseReaper reaper = singleRunBatches(Duration.ofDays(7));

        assertThrows(DataIntegrityViolationException.class, reaper::purgeHistory);
        assertEquals(1, jobs.runs(APP, JOB, 1, 10).total());
        String remaining = jobs.runs(APP, JOB, 1, 10).items().getFirst().runId();
        String removed = remaining.equals(first) ? second : first;
        assertTrue(db.store.runs().findHeader(removed).isEmpty());
        assertTrue(db.store.shards().byRun(removed).isEmpty());
        assertEquals(0, db.store.attempts().list(removed, 0, 1, 10).total());
        assertEquals(JobRunStatus.SUCCEEDED, jobs.getRun(APP, remaining).status());
        assertEquals(1, jobs.shards(APP, remaining, 1, 10).total());
        assertEquals(AttemptStatus.SUCCEEDED, jobs.attempts(APP, remaining, 0, 1, 10).items().getFirst().status());
    }

    private ExpiredLeaseReaper singleRunBatches(@Nullable Duration retention) {
        SchedulerSettings defaults = SchedulerSettings.defaults();
        return db.replica(new SchedulerSettings(defaults.leaseDuration(), defaults.heartbeatInterval(),
                defaults.misfireThreshold(), defaults.maxPollWait(), defaults.pollCheckInterval(),
                defaults.workerExpiry(), 1, defaults.maxFailovers(), retention)).reaper();
    }

    private String completeRun() {
        String run = trigger();
        assertTrue(leases.complete(success(poll(1).getFirst().attemptId())));
        return run;
    }

    private static List<Integer> countStatements(int count) {
        TestScheduler fixture = new TestScheduler();
        ShardLeaseCoordinator worker = fixture.scheduler.leases();
        WindJobDefinition job = WindJobDefinition.builder(JOB).sharding(count).manual().build();
        worker.register(new WorkerRegisterRequest(APP, WORKER, Set.of(JOB), count,
                List.of(new JobRegistration(job, true))));
        JobGovernanceService service = fixture.scheduler.governance();
        String run = service.triggerJob(APP, JOB, Map.of(), null, null, "ops");
        fixture.statements.set(0);
        List<ShardAttemptId> attemptIds = worker.tryClaim(new WorkerPollRequest(APP, WORKER, count, 0)).tasks()
                .stream().map(ShardExecutionTask::attemptId).toList();
        int claim = fixture.statements.getAndSet(0);
        assertEquals(count, attemptIds.size());

        List<AttemptLogBatch> logs = attemptIds.stream().map(id -> new AttemptLogBatch(id, List.of("开始"))).toList();
        assertEquals(attemptIds.stream().map(id -> new ShardAttemptDirective(id, AttemptDirective.CONTINUE)).toList(),
                worker.heartbeat(new WorkerHeartbeatRequest(APP, WORKER, 1, attemptIds, logs)).directives());
        int heartbeat = fixture.statements.getAndSet(0);
        assertEquals(List.of("开始"), service.logs(APP, run, count - 1, 1));

        worker.register(new WorkerRegisterRequest(APP, "orphan", Set.of(JOB), count, List.of()));
        service.triggerJob(APP, JOB, Map.of(), null, null, "ops");
        List<ShardExecutionTask> claims = worker.tryClaim(new WorkerPollRequest(APP, "orphan", count, 0)).tasks();
        assertEquals(Math.ceilDiv(count, 2), claims.size());
        fixture.clock.set(START.plusSeconds(21));
        fixture.statements.set(0);
        worker.heartbeat(new WorkerHeartbeatRequest(APP, "orphan", 1, List.of(), List.of()));
        int recovery = fixture.statements.get();
        String second = claims.getFirst().attemptId().runId();
        assertEquals(AttemptStatus.LOST, service.attempts(APP, second, 0, 1, 10).items().getFirst().status());
        return List.of(claim, heartbeat, recovery);
    }

    private void register(WindJobDefinition job) {
        leases.register(new WorkerRegisterRequest(APP, WORKER, Set.of(JOB), 2, List.of(new JobRegistration(job, true))));
    }

    private String trigger() {
        return jobs.triggerJob(APP, JOB, Map.of(), null, null, "ops");
    }

    private List<ShardExecutionTask> poll(int maxShards) {
        return leases.tryClaim(new WorkerPollRequest(APP, WORKER, maxShards, 0)).tasks();
    }

    private static WorkerCompleteRequest success(ShardAttemptId attemptId) {
        return new WorkerCompleteRequest(APP, WORKER, attemptId, AttemptStatus.SUCCEEDED, false, null, List.of());
    }
}
