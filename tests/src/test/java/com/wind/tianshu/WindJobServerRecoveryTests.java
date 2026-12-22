package com.wind.tianshu;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.node.ObjectNode;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Comparator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/** 后台恢复驱动通过真实 H2 状态验证。 */
class WindJobServerRecoveryTests extends AbstractJdbcTests {

    private static final Duration LEASE = Duration.ofSeconds(10);
    private static final Duration INTERVAL = Duration.ofMillis(30);

    @Test
    void testExpiredAttemptIsRecoveredWithoutManualScan() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, LEASE);
        JobRun run = createRun(server, "expired");
        var assignment = server.claimShards(new ClaimWorkRequest("billing", "worker", "claim", testHandler("expired"), 1)).getFirst();
        clock.advance(LEASE);
        try {
            start(server);
            await(() -> server.findRun(run.runId()).state() == JobRunState.UNKNOWN);
            assertEquals(JobRunState.UNKNOWN, server.findRun(run.runId()).state());
        } finally {
            stop(server);
        }
    }

    @Test
    void testLongOpenRunDoesNotStarveLaterPage() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, LEASE);
        JobRun first = createRun(server, "first");
        JobRun second = createRun(server, "second");
        JobRun later = first.runId().compareTo(second.runId()) > 0 ? first : second;
        JobRun earlier = later == first ? second : first;
        String handler = later.jobKey().name();
        var assignment = server.claimShards(new ClaimWorkRequest("billing", "worker", "claim", testHandler(handler), 1)).getFirst();
        store.reportAttempt(new ReportExecutionRequest(assignment.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null));
        try {
            start(server);
            await(() -> server.findRun(later.runId()).state() == JobRunState.SUCCEEDED);
            assertEquals(JobRunState.OPEN, server.findRun(earlier.runId()).state());
        } finally {
            stop(server);
        }
    }

    @Test
    void testTemporaryStoreFailureDoesNotStopLaterRecovery() throws Exception {
        AtomicBoolean failed = new AtomicBoolean();
        SchedulerStore unavailableOnce = intercept(() -> {
            if (failed.compareAndSet(false, true)) {
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "测试存储暂时不可用");
            }
        });
        WindJobServer server = new WindJobServer(unavailableOnce, clock, LEASE);
        JobRun run = createRun(server, "retry");
        var assignment = server.claimShards(new ClaimWorkRequest("billing", "worker", "claim", testHandler("retry"), 1)).getFirst();
        clock.advance(LEASE);
        try {
            start(server);
            await(() -> server.findRun(run.runId()).state() == JobRunState.UNKNOWN);
            assertTrue(failed.get());
            assertEquals(JobRunState.UNKNOWN, server.findRun(run.runId()).state());
        } finally {
            stop(server);
        }
    }

    @Test
    void testShutdownWaitsForInFlightStoreCall() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        SchedulerStore blocked = intercept(() -> {
            entered.countDown();
            try {
                if (!release.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("等待释放超时");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            }
        });
        WindJobServer server = new WindJobServer(blocked, clock, LEASE);
        JobRun run = createRun(server, "stopping");
        try {
            start(server);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
            server.shutdownReconciliation();
            assertFalse(server.awaitReconciliationTermination(Duration.ofMillis(100)));
            release.countDown();
            assertTrue(server.awaitReconciliationTermination(Duration.ofSeconds(5)));
        } finally {
            release.countDown();
            stop(server);
        }
    }

    /** 具体运行缺失尝试时保留异常事实，仍收尾下一页已经完成的运行。 */
    @Test
    void testMissingAttemptDoesNotStarveLaterRun() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, LEASE);
        JobRun first = createRun(server, "first");
        JobRun second = createRun(server, "second");
        List<JobRun> ordered = List.of(first, second).stream().sorted(Comparator.comparing(JobRun::runId)).toList();
        JobRun broken = ordered.getFirst();
        JobRun healthy = ordered.getLast();
        var brokenGrant = server.claimShards(new ClaimWorkRequest("billing", "broken-worker", "broken", testHandler(broken.handlerKey()), 1)).getFirst();
        var healthyGrant = server.claimShards(new ClaimWorkRequest("billing", "healthy-worker", "healthy", testHandler(healthy.handlerKey()), 1)).getFirst();
        store.reportAttempt(new ReportExecutionRequest(healthyGrant.context().attemptId(), "healthy-worker", ExecutionOutcome.SUCCEEDED, null));
        jdbc.update("DELETE FROM simulation_record WHERE record_kind = 'attempt' AND record_key = ?", brokenGrant.context().attemptId());
        try {
            start(server);
            await(() -> store.findRun(healthy.runId()).state() == JobRunState.SUCCEEDED);
            assertEquals(JobRunState.OPEN, store.findRun(broken.runId()).state());
            assertEquals(JobWorkItemState.CLAIMED, store.findWorkItem(brokenGrant.context().shardRunId()).state());
        } finally {
            stop(server);
        }
    }

    /** 回报已提交，收尾查询任一级错属都不能关闭另一运行。原请求经正常节点重放只补关自己的运行。 */
    @ParameterizedTest
    @ValueSource(strings = {"attempt", "work", "run"})
    void testReportReplayClosesOnlyOriginalRunAfterMismatchedLookup(String mismatch) {
        var writer = new WindJobServer(store, clock, LEASE);
        var original = createRun(writer, "first");
        var other = createRun(writer, "second");
        var first = writer.claimShards(new ClaimWorkRequest("billing", "worker", "first", testHandler("first"), 1)).getFirst().context();
        var second = writer.claimShards(new ClaimWorkRequest("billing", "worker", "second", testHandler("second"), 1)).getFirst().context();
        store.reportAttempt(new ReportExecutionRequest(second.attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null));
        SchedulerStore mismatched = mock(SchedulerStore.class, delegatesTo(store));
        switch (mismatch) {
            case "attempt" -> doAnswer(call -> store.findAttempt(second.attemptId())).when(mismatched).findAttempt(first.attemptId());
            case "work" -> doAnswer(call -> store.findWorkItem(second.shardRunId())).when(mismatched).findWorkItem(first.shardRunId());
            case "run" -> doAnswer(call -> store.findRun(other.runId())).when(mismatched).findRun(original.runId());
            default -> throw new IllegalArgumentException(mismatch);
        }
        var server = new WindJobServer(mismatched, clock, LEASE);
        var report = new ReportExecutionRequest(first.attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null);
        assertAll(
                () -> assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class, () -> server.report(report)).getError()),
                () -> assertEquals(ExecutionAttemptState.SUCCEEDED, peer.findAttempt(first.attemptId()).state()),
                () -> assertEquals(JobWorkItemState.SUCCEEDED, peer.findWorkItem(first.shardRunId()).state()),
                () -> assertEquals(JobRunState.OPEN, peer.findRun(original.runId()).state()),
                () -> assertEquals(JobRunState.OPEN, peer.findRun(other.runId()).state()));

        writer.report(report);
        assertEquals(JobRunState.SUCCEEDED, peer.findRun(original.runId()).state());
        assertEquals(JobRunState.OPEN, peer.findRun(other.runId()).state());
        assertEquals(1, peer.queryAttempts(first.shardRunId(), 0, 10).size());
    }

    /** 工作页误返另一运行的分片时，不能提前停止或回收该分片；正常扫描到其所属运行后仍能收尾。 */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRecoveryDoesNotProcessWorkFromAnotherRun(boolean claimed) {
        var writer = new WindJobServer(store, clock, LEASE);
        var ordered = List.of(createRun(writer, "one"), createRun(writer, "two")).stream()
                .sorted(Comparator.comparing(JobRun::runId)).toList();
        var first = ordered.getFirst();
        var other = ordered.getLast();
        if (claimed) {
            writer.claimShards(new ClaimWorkRequest("billing", "worker", "claim", testHandler(other.handlerKey()), 1));
            clock.advance(LEASE);
        } else {
            writer.cancelRun(other.runId());
        }
        var untouched = store.queryWorkItems(other.runId(), null, 1).getFirst();
        assertEquals(claimed ? JobWorkItemState.CLAIMED : JobWorkItemState.READY, untouched.state());
        SchedulerStore mismatched = mock(SchedulerStore.class, delegatesTo(store));
        doAnswer(call -> store.queryWorkItems(other.runId(), null, 1)).when(mismatched).queryWorkItems(first.runId(), null, 1);
        var server = new WindJobServer(mismatched, clock, LEASE);
        assertEquals(first.runId(), server.reconcileOpenRuns(null, 1));
        assertEquals(untouched, peer.findWorkItem(untouched.workItemId()));
        if (claimed) {
            assertEquals(ExecutionAttemptState.ACTIVE, peer.findAttempt(untouched.currentAttemptId()).state());
        }
        writer.reconcileOpenRuns(first.runId(), 1);
        assertEquals(claimed ? JobRunState.UNKNOWN : JobRunState.CANCELLED, peer.findRun(other.runId()).state());
    }

    /** 旧存储中工作指针错属时，扫描坏运行不能越过本页去回收另一运行的授权。 */
    @Test
    void testRecoveryDoesNotExpireAnAttemptOwnedByAnotherRun() {
        WindJobServer server = new WindJobServer(store, clock, LEASE);
        var ordered = List.of(createRun(server, "one"), createRun(server, "two")).stream()
                .sorted(Comparator.comparing(JobRun::runId)).toList();
        var broken = ordered.getFirst();
        var other = ordered.getLast();
        var grants = server.claimShards(new ClaimWorkRequest("billing", "worker", "both",
                Map.of("one", TEST_CAPABILITY, "two", TEST_CAPABILITY), 2));
        assertEquals(2, grants.size());
        var work = store.queryWorkItems(broken.runId(), null, 1).getFirst();
        var untouched = store.queryWorkItems(other.runId(), null, 1).getFirst();
        ObjectNode snapshot = (ObjectNode) mapper.valueToTree(work);
        snapshot.put("currentAttemptId", untouched.currentAttemptId());
        assertEquals(1, jdbc.update("UPDATE simulation_record SET record_value=? WHERE record_kind='work' AND record_key=?",
                snapshot.toString(), work.workItemId()));
        clock.advance(LEASE);

        assertEquals(broken.runId(), server.reconcileOpenRuns(null, 1));
        assertEquals(ExecutionAttemptState.ACTIVE, peer.findAttempt(untouched.currentAttemptId()).state());
        assertEquals(untouched, peer.findWorkItem(untouched.workItemId()));
        server.reconcileOpenRuns(broken.runId(), 1);
        assertEquals(JobRunState.UNKNOWN, peer.findRun(other.runId()).state());
    }

    /** 存储不可用或未知实现错误不得伪装成已隔离的单记录故障。 */
    @Test
    void testGlobalAndUnexpectedErrorsAbortRecoveryRound() {
        WindJobServer writer = new WindJobServer(store, clock, LEASE);
        createRun(writer, "failure");
        SchedulerStore failing = mock(SchedulerStore.class, delegatesTo(store));
        WindJobServer server = new WindJobServer(failing, clock, LEASE);
        for (SchedulerError error : List.of(SchedulerError.UNAVAILABLE, SchedulerError.ACCESS_DENIED)) {
            doAnswer(invocation -> {
                throw new SchedulerException(error, "测试存储整体故障");
            }).when(failing).queryWorkItems(anyString(), any(), anyInt());
            assertEquals(error, assertThrows(SchedulerException.class, () -> server.reconcileOpenRuns(null, 1)).getError());
        }
        doAnswer(invocation -> {
            throw new IllegalStateException("测试未分类实现错误");
        }).when(failing).queryWorkItems(anyString(), any(), anyInt());
        assertThrows(IllegalStateException.class, () -> server.reconcileOpenRuns(null, 1));
    }

    /** 一页工作处理期间关闭，正在执行的存储调用返回后不再推进同页后续工作。 */
    @Test
    void testShutdownStopsBetweenWorkItemsAndPages() throws Exception {
        WindJobServer writer = new WindJobServer(store, clock, LEASE);
        declareTestHandler("large");
        JobKey key = new JobKey("billing", "large");
        writer.createJob(key, "large", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(4, Map.of()));
        var run = writer.triggerJob(key, "trigger", null);
        writer.cancelRun(run.runId());
        var original = store.queryWorkItems(run.runId(), null, 10);
        CountDownLatch firstStopped = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean first = new AtomicBoolean(true);
        SchedulerStore blocked = mock(SchedulerStore.class, delegatesTo(store));
        doAnswer(invocation -> {
            boolean result = store.stopWorkItem(invocation.getArgument(0));
            if (first.compareAndSet(true, false)) {
                firstStopped.countDown();
                release.await(5, TimeUnit.SECONDS);
            }
            return result;
        }).when(blocked).stopWorkItem(anyString());
        WindJobServer server = new WindJobServer(blocked, clock, LEASE);
        try {
            server.startReconciliation(INTERVAL, 2);
            assertTrue(firstStopped.await(3, TimeUnit.SECONDS));
            server.shutdownReconciliation();
            assertFalse(server.awaitReconciliationTermination(Duration.ofMillis(50)));
            release.countDown();
            assertTrue(server.awaitReconciliationTermination(Duration.ofSeconds(3)));
            assertEquals(JobWorkItemState.CANCELLED, store.findWorkItem(original.getFirst().workItemId()).state());
            for (var work : original.subList(1, original.size())) {
                assertEquals(JobWorkItemState.READY, store.findWorkItem(work.workItemId()).state(), "停止后不得继续扫描工作项或下一页");
            }
            assertEquals(JobRunState.OPEN, store.findRun(run.runId()).state());
            writer.reconcileOpenRuns(null, 2);
            assertEquals(JobRunState.CANCELLED, store.findRun(run.runId()).state(), "另一运行中的Server可以继续收尾");
        } finally {
            release.countDown();
            stop(server);
        }
    }

    private JobRun createRun(WindJobServer server, String name) {
        declareTestHandler(name);
        JobKey key = new JobKey("billing", name);
        server.createJob(key, name, "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        return server.triggerJob(key, "trigger", null);
    }

    private SchedulerStore intercept(Runnable beforeQuery) {
        return (SchedulerStore) Proxy.newProxyInstance(SchedulerStore.class.getClassLoader(), new Class<?>[]{SchedulerStore.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("queryOpenRuns")) {
                        beforeQuery.run();
                    }
                    try {
                        return method.invoke(store, args);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() - deadline < 0) {
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertTrue(condition.getAsBoolean());
    }

    private static void start(WindJobServer server) {
        server.startReconciliation(INTERVAL, 1);
    }

    private static void stop(WindJobServer server) throws InterruptedException {
        server.shutdownReconciliation();
        assertTrue(server.awaitReconciliationTermination(Duration.ofSeconds(5)));
    }
}
