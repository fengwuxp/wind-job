package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
            await(() -> store.findWorkItem(assignment.context().shardRunId()).state() == JobWorkItemState.BLOCKED);
            assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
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
            await(() -> store.findWorkItem(assignment.context().shardRunId()).state() == JobWorkItemState.BLOCKED);
            assertTrue(failed.get());
            assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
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
