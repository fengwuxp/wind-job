package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.MisfirePolicy;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.ScanObservation;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 后台扫描的只读诊断与真实 H2 调度事实共同验证；公共 Store 代理仅注入不可用、隔离错误与在途阻塞。
 * 模拟存储不代表生产部署，扫描成功也不表示业务 Handler 已完成。
 *
 * @author wuxp
 * @since 2026-11-06
 */
class ServerScanObservationTests extends AbstractJdbcTests {

    private static final HandlerCapability CAPABILITY = new HandlerCapability("scan-observation-v1", RecoveryMode.NONE);
    private static final ExecutionPolicy POLICY = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofHours(1), null);
    private static final Duration LEASE = Duration.ofSeconds(10);
    private static final Duration SINGLE_ROUND_INTERVAL = Duration.ofHours(1);
    private static final Duration REPEATED_INTERVAL = Duration.ofMillis(50);

    /** 手动分页不冒充后台轮次；后台跨页完成真实受理，空计划轮和仍OPEN的恢复轮也可完整成功。 */
    @Test
    void testCompleteAndEmptyRoundsDoNotConfuseObservationWithExecution() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, LEASE);
        Map<String, ScanObservation> initial = server.queryScanObservations();
        assertEquals(ScanObservation.State.NOT_STARTED, initial.get("scheduling").state());
        assertEquals(ScanObservation.State.NOT_STARTED, initial.get("reconciliation").state());
        assertNull(server.scanScheduledJobs(null, 1));
        assertNull(server.reconcileOpenRuns(null, 1));
        assertEquals(initial, server.queryScanObservations());

        List<JobKey> keys = List.of(scheduled(server, "a"), scheduled(server, "b"), scheduled(server, "c"));
        clock.advance(Duration.ofMinutes(1));
        try {
            server.startScheduling(SINGLE_ROUND_INTERVAL, 1);
            ScanObservation complete = awaitState(server, "scheduling", ScanObservation.State.SUCCEEDED);
            assertEquals(3, complete.examined());
            assertEquals(0, complete.rejected());
            assertEquals(clock.instant(), complete.lastSucceededAt());
            assertNotNull(complete.finishedAt());
            assertNull(complete.failure());
            for (JobKey key : keys) {
                assertEquals(1, store.queryRuns(key, null, 10).size());
                assertEquals(JobRunState.OPEN, store.queryRuns(key, null, 10).getFirst().state());
            }
        } finally {
            stop(server);
        }

        WindJobServer restarted = new WindJobServer(peer, clock, LEASE);
        assertEquals(ScanObservation.State.NOT_STARTED, restarted.queryScanObservations().get("scheduling").state());
        try {
            restarted.startScheduling(SINGLE_ROUND_INTERVAL, 1);
            restarted.startReconciliation(SINGLE_ROUND_INTERVAL, 1);
            assertEquals(0, awaitState(restarted, "scheduling", ScanObservation.State.SUCCEEDED).examined());
            ScanObservation recovered = awaitState(restarted, "reconciliation", ScanObservation.State.SUCCEEDED);
            assertEquals(3, recovered.examined());
            assertEquals(0, recovered.rejected());
            for (JobKey key : keys) {
                assertEquals(JobRunState.OPEN, store.queryRuns(key, null, 10).getFirst().state(), "扫描完整并不宣称业务完成");
            }
        } finally {
            stop(restarted);
        }
    }

    /** 一项计划被拒绝后仍受理后续页；本地诊断抛异常不改变PARTIAL和实际受理结果。 */
    @Test
    void testSchedulingPartialRoundContinuesAfterDiagnosticCallbackFailure() throws Exception {
        WindJobServer writer = new WindJobServer(store, clock, LEASE);
        JobKey rejected = scheduled(writer, "a-rejected");
        JobKey accepted = scheduled(writer, "b-accepted");
        JobKey later = scheduled(writer, "c-accepted");
        clock.advance(Duration.ofMinutes(1));
        SchedulerException failure = new SchedulerException(SchedulerError.STATE_CONFLICT, "sensitive-plan-parameter");
        SchedulerStore fault = intercept((method, args) -> {
            if (method.equals("acceptScheduledRun") && rejected.equals(args[0])) {
                throw failure;
            }
        });
        BlockingQueue<DiagnosticEvent> events = new LinkedBlockingQueue<>();
        WindJobServer server = new WindJobServer(fault, clock, LEASE, (observation, cause) -> {
            events.add(new DiagnosticEvent(observation, cause));
            throw new IllegalStateException("sensitive-observer-message");
        });
        try {
            server.startScheduling(SINGLE_ROUND_INTERVAL, 1);
            ScanObservation partial = awaitState(server, "scheduling", ScanObservation.State.PARTIAL);
            assertEquals(3, partial.examined());
            assertEquals(1, partial.rejected());
            assertNull(partial.lastSucceededAt());
            assertEquals("STATE_CONFLICT", partial.failure().code());
            assertEquals(rejected, partial.failure().jobKey());
            assertEquals(SchedulerException.class.getName(), partial.failure().type());
            assertTrue(store.queryRuns(rejected, null, 10).isEmpty());
            assertEquals(1, store.queryRuns(accepted, null, 10).size());
            assertEquals(1, store.queryRuns(later, null, 10).size());
            DiagnosticEvent event = events.poll(1, TimeUnit.SECONDS);
            assertNotNull(event);
            assertSame(failure, event.cause());
            assertEquals(ScanObservation.State.RUNNING, event.observation().state());
            assertEquals(ScanObservation.Kind.SCHEDULING, event.observation().kind());
            assertFalse(mapper.writeValueAsString(server.queryScanObservations()).contains("sensitive-"));
        } finally {
            stop(server);
        }
    }

    /** 某Run的领域异常被隔离，另一页已回报的Run实际完成收尾，坏Run及其工作事实保留。 */
    @Test
    void testRecoveryPartialRoundKeepsRejectedRunAndClosesLaterRun() throws Exception {
        WindJobServer writer = new WindJobServer(store, clock, LEASE);
        List<JobRun> runs = List.of(run(writer, "first"), run(writer, "second")).stream()
                .sorted(Comparator.comparing(JobRun::runId)).toList();
        JobRun rejected = runs.getFirst();
        JobRun healthy = runs.getLast();
        var originalWork = store.queryWorkItems(rejected.runId(), null, 10).getFirst();
        var grant = writer.claimShards(new ClaimWorkRequest("billing", "worker", "claim-healthy",
                Map.of(healthy.handlerKey(), CAPABILITY), 1, true)).getFirst();
        writer.startAttempt(grant.context().attemptId(), "worker", "start");
        store.reportAttempt(new ReportExecutionRequest(grant.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null));
        SchedulerException failure = new SchedulerException(SchedulerError.NOT_FOUND, "sensitive-missing-work");
        SchedulerStore fault = intercept((method, args) -> {
            if (method.equals("queryWorkItems") && rejected.runId().equals(args[0])) {
                throw failure;
            }
        });
        BlockingQueue<DiagnosticEvent> events = new LinkedBlockingQueue<>();
        WindJobServer server = new WindJobServer(fault, clock, LEASE, (observation, cause) -> events.add(new DiagnosticEvent(observation, cause)));
        try {
            server.startReconciliation(SINGLE_ROUND_INTERVAL, 1);
            ScanObservation partial = awaitState(server, "reconciliation", ScanObservation.State.PARTIAL);
            assertEquals(2, partial.examined());
            assertEquals(1, partial.rejected());
            assertEquals("NOT_FOUND", partial.failure().code());
            assertEquals(rejected.runId(), partial.failure().runId());
            assertEquals(rejected, store.findRun(rejected.runId()));
            assertEquals(originalWork, store.findWorkItem(originalWork.workItemId()));
            assertEquals(JobRunState.SUCCEEDED, store.findRun(healthy.runId()).state());
            DiagnosticEvent event = events.poll(1, TimeUnit.SECONDS);
            assertNotNull(event);
            assertSame(failure, event.cause());
            assertEquals(ScanObservation.State.RUNNING, event.observation().state());
        } finally {
            stop(server);
        }
    }

    /** 完整成功后的整轮存储故障不刷新成功时间；故障恢复后实际收尾Run并更新成功观察。 */
    @Test
    void testGlobalFailurePreservesLastSuccessUntilRecoverySucceeds() throws Exception {
        AtomicReference<RuntimeException> unavailable = new AtomicReference<>();
        SchedulerStore fault = intercept((method, args) -> {
            RuntimeException failure = unavailable.get();
            if (method.equals("queryOpenRuns") && failure != null) {
                throw failure;
            }
        });
        BlockingQueue<DiagnosticEvent> events = new LinkedBlockingQueue<>();
        WindJobServer server = new WindJobServer(fault, clock, LEASE, (observation, cause) -> events.add(new DiagnosticEvent(observation, cause)));
        try {
            server.startReconciliation(REPEATED_INTERVAL, 1);
            ScanObservation initial = awaitState(server, "reconciliation", ScanObservation.State.SUCCEEDED);
            assertEquals(NOW, initial.lastSucceededAt());
            SchedulerException cause = new SchedulerException(SchedulerError.UNAVAILABLE, "sensitive-connection-detail");
            unavailable.set(cause);
            WindJobServer writer = new WindJobServer(store, clock, LEASE);
            JobRun run = run(writer, "expired");
            var grant = writer.claimShards(new ClaimWorkRequest("billing", "worker", "claim", Map.of(run.handlerKey(), CAPABILITY), 1, true)).getFirst();
            writer.startAttempt(grant.context().attemptId(), "worker", "start");
            clock.advance(LEASE);

            ScanObservation failed = awaitState(server, "reconciliation", ScanObservation.State.FAILED);
            assertEquals(initial.lastSucceededAt(), failed.lastSucceededAt());
            assertEquals("UNAVAILABLE", failed.failure().code());
            assertEquals(0, failed.examined());
            assertNotNull(failed.finishedAt());
            DiagnosticEvent event = events.poll(1, TimeUnit.SECONDS);
            assertNotNull(event);
            assertSame(cause, event.cause());
            assertEquals(ScanObservation.State.FAILED, event.observation().state());
            assertFalse(mapper.writeValueAsString(server.queryScanObservations()).contains("sensitive-"));
            assertEquals(JobRunState.OPEN, store.findRun(run.runId()).state());

            clock.advance(Duration.ofSeconds(1));
            unavailable.set(null);
            await(() -> store.findRun(run.runId()).state() == JobRunState.UNKNOWN);
            ScanObservation recovered = awaitState(server, "reconciliation", ScanObservation.State.SUCCEEDED);
            assertEquals(clock.instant(), recovered.lastSucceededAt());
            assertNull(recovered.failure());
        } finally {
            stop(server);
        }
    }

    /** 非领域运行时异常有稳定UNEXPECTED分类，不泄露消息，下一轮仍能推进真实到期计划。 */
    @Test
    void testUnexpectedFailureDoesNotStopLaterScheduledAcceptance() throws Exception {
        WindJobServer writer = new WindJobServer(store, clock, LEASE);
        JobKey key = scheduled(writer, "unexpected");
        clock.advance(Duration.ofMinutes(1));
        AtomicBoolean failing = new AtomicBoolean(true);
        IllegalStateException cause = new IllegalStateException("sensitive-implementation-detail");
        SchedulerStore fault = intercept((method, args) -> {
            if (method.equals("queryDueJobs") && failing.get()) {
                throw cause;
            }
        });
        BlockingQueue<DiagnosticEvent> events = new LinkedBlockingQueue<>();
        WindJobServer server = new WindJobServer(fault, clock, LEASE, (observation, failure) -> events.add(new DiagnosticEvent(observation, failure)));
        try {
            server.startScheduling(REPEATED_INTERVAL, 1);
            ScanObservation failed = awaitState(server, "scheduling", ScanObservation.State.FAILED);
            assertEquals("UNEXPECTED", failed.failure().code());
            assertEquals(IllegalStateException.class.getName(), failed.failure().type());
            assertNull(failed.lastSucceededAt());
            assertTrue(store.queryRuns(key, null, 10).isEmpty());
            DiagnosticEvent event = events.poll(1, TimeUnit.SECONDS);
            assertNotNull(event);
            assertSame(cause, event.cause());
            assertFalse(mapper.writeValueAsString(server.queryScanObservations()).contains("sensitive-"));

            failing.set(false);
            await(() -> store.queryRuns(key, null, 10).size() == 1);
            ScanObservation recovered = awaitState(server, "scheduling", ScanObservation.State.SUCCEEDED);
            assertEquals(clock.instant(), recovered.lastSucceededAt());
            assertNull(recovered.failure());
        } finally {
            stop(server);
        }
    }

    /** 两种驱动关闭时仍等待在途Store调用；返回后标INTERRUPTED，不把空游标或停止请求当完整成功。 */
    @Test
    void testShutdownKeepsRunningUntilStoreReturnsAndMarksInterrupted() throws Exception {
        for (ScanObservation.Kind kind : ScanObservation.Kind.values()) {
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            String queryMethod = kind == ScanObservation.Kind.SCHEDULING ? "queryDueJobs" : "queryOpenRuns";
            SchedulerStore blocked = intercept((method, args) -> {
                if (method.equals(queryMethod)) {
                    entered.countDown();
                    assertTrue(release.await(5, TimeUnit.SECONDS), "测试必须放行在途存储读取");
                }
            });
            WindJobServer server = new WindJobServer(blocked, clock, LEASE);
            WindJobServer writer = new WindJobServer(store, clock, LEASE);
            JobRun existing = null;
            JobKey scheduled = null;
            if (kind == ScanObservation.Kind.SCHEDULING) {
                scheduled = scheduled(writer, "stopping-plan");
                clock.advance(Duration.ofMinutes(1));
            } else {
                existing = run(writer, "stopping-recovery");
                writer.cancelRun(existing.runId());
                existing = store.findRun(existing.runId());
            }
            String key = kind == ScanObservation.Kind.SCHEDULING ? "scheduling" : "reconciliation";
            try {
                if (kind == ScanObservation.Kind.SCHEDULING) {
                    server.startScheduling(SINGLE_ROUND_INTERVAL, 1);
                } else {
                    server.startReconciliation(SINGLE_ROUND_INTERVAL, 1);
                }
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                ScanObservation running = server.queryScanObservations().get(key);
                assertEquals(ScanObservation.State.RUNNING, running.state());
                assertNull(running.finishedAt());
                server.shutdownScheduling();
                server.shutdownReconciliation();
                boolean terminated = kind == ScanObservation.Kind.SCHEDULING
                        ? server.awaitSchedulingTermination(Duration.ofMillis(50)) : server.awaitReconciliationTermination(Duration.ofMillis(50));
                assertFalse(terminated);
                assertEquals(ScanObservation.State.RUNNING, server.queryScanObservations().get(key).state());
                release.countDown();
                stop(server);
                ScanObservation interrupted = server.queryScanObservations().get(key);
                assertEquals(ScanObservation.State.INTERRUPTED, interrupted.state());
                assertNotNull(interrupted.finishedAt());
                assertNull(interrupted.lastSucceededAt());
                if (existing != null) {
                    assertEquals(existing, store.findRun(existing.runId()));
                    assertEquals(JobWorkItemState.READY, store.queryWorkItems(existing.runId(), null, 10).getFirst().state());
                } else {
                    assertTrue(store.queryRuns(scheduled, null, 10).isEmpty());
                }
            } finally {
                release.countDown();
                stop(server);
            }
        }
    }

    private JobKey scheduled(WindJobServer server, String name) {
        JobKey key = new JobKey("billing", name);
        server.declareHandler(key.application(), "scan", CAPABILITY);
        server.createJob(key, new JobSpec("scan", "input", POLICY, new Sharding(1, Map.of()),
                new JobSchedule("0 * * * * *", "UTC", MisfirePolicy.FIRE_ONCE)), JobDefinitionState.ENABLED);
        return key;
    }

    private JobRun run(WindJobServer server, String name) {
        JobKey key = new JobKey("billing", name);
        server.declareHandler(key.application(), name, CAPABILITY);
        server.createJob(key, name, "input", POLICY, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        return server.triggerJob(key, "trigger", null);
    }

    private SchedulerStore intercept(BeforeCall before) {
        return (SchedulerStore) Proxy.newProxyInstance(SchedulerStore.class.getClassLoader(), new Class<?>[]{SchedulerStore.class},
                (proxy, method, args) -> {
                    before.accept(method.getName(), args);
                    try {
                        return method.invoke(store, args);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
    }

    private static ScanObservation awaitState(WindJobServer server, String key, ScanObservation.State expected) throws InterruptedException {
        AtomicReference<ScanObservation> observed = new AtomicReference<>();
        await(() -> {
            ScanObservation value = server.queryScanObservations().get(key);
            if (value.state() != expected) {
                return false;
            }
            observed.set(value);
            return true;
        });
        return observed.get();
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertTrue(condition.getAsBoolean(), "扫描未在测试期限内完成可观察结果");
    }

    private static void stop(WindJobServer server) throws InterruptedException {
        server.shutdownScheduling();
        server.shutdownReconciliation();
        assertTrue(server.awaitSchedulingTermination(Duration.ofSeconds(5)));
        assertTrue(server.awaitReconciliationTermination(Duration.ofSeconds(5)));
    }

    @FunctionalInterface
    private interface BeforeCall {
        void accept(String method, Object[] args) throws Throwable;
    }

    private record DiagnosticEvent(ScanObservation observation, Throwable cause) {
    }
}
