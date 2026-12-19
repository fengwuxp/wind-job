package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkerPhase;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.WorkerObservation;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.spi.SchedulerClient;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

/**
 * 实例观察的真实消费者用例：Store 的单调快照、Server 查询与 Worker 生命周期。
 * 在线新鲜度不成为任务执行权，H2 观察不代表生产注册中心或部署验证。
 *
 * @author wuxp
 * @since 2026-10-30
 */
class WorkerStatusTests extends AbstractJdbcTests {

    private static final String APPLICATION = "warehouse";

    private static final HandlerCapability CAPABILITY = new HandlerCapability("status-v1", RecoveryMode.NONE);

    private WindJobServer server;

    @BeforeEach
    void prepare() {
        server = new WindJobServer(store, clock, Duration.ofSeconds(10));
    }

    /** 迟到与相同序号重放不刷新时间；新快照不能回退排空阶段或复活已停止实例。 */
    @Test
    void testSnapshotOrderingReplayAndFreshnessUseStoreTime() {
        server.reportWorkerStatus(status("worker", 1, WorkerPhase.STARTING, 0));
        clock.advance(Duration.ofSeconds(1));
        WorkerStatus draining = status("worker", 3, WorkerPhase.DRAINING, 1);
        server.reportWorkerStatus(draining);
        var accepted = server.queryWorkers(APPLICATION, null, 10).getFirst();
        clock.advance(Duration.ofSeconds(5));
        server.reportWorkerStatus(status("worker", 2, WorkerPhase.RUNNING, 0));
        server.reportWorkerStatus(draining);
        var observed = server.queryWorkers(APPLICATION, null, 10).getFirst();
        assertEquals(draining, observed.status());
        assertEquals(accepted.observedAt(), observed.observedAt());
        assertEquals(clock.instant(), observed.storeTime());
        assertFalse(observed.isRecent(Duration.ofSeconds(5)), "重复或迟到请求不能伪造新观察");
        assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class,
                () -> server.reportWorkerStatus(status("worker", 3, WorkerPhase.DRAINING, 0))).getError());
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> server.reportWorkerStatus(status("worker", 4, WorkerPhase.RUNNING, 0))).getError());
        server.reportWorkerStatus(status("worker", 4, WorkerPhase.STOPPED, 0));
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> server.reportWorkerStatus(status("worker", 5, WorkerPhase.RUNNING, 0))).getError());
        assertEquals(WorkerPhase.STOPPED, server.queryWorkers(APPLICATION, null, 10).getFirst().status().phase());
    }

    /** 不同应用的同名进程独立；查询按进程身份稳定分页，存储失败不能伪装为空结果。 */
    @Test
    void testApplicationScopePaginationAndUnavailableQuery() {
        server.reportWorkerStatus(status("worker-b", 1, WorkerPhase.RUNNING, 0));
        server.reportWorkerStatus(status("worker-a", 1, WorkerPhase.RUNNING, 0));
        server.reportWorkerStatus(new WorkerStatus("other", "worker-a", 1, WorkerPhase.RUNNING, 1, 0, Map.of()));
        var first = server.queryWorkers(APPLICATION, null, 1);
        assertEquals(1, first.size());
        assertEquals("worker-a", first.getFirst().status().workerId());
        var next = server.queryWorkers(APPLICATION, "worker-a", 1);
        assertEquals("worker-b", next.getFirst().status().workerId());
        assertTrue(server.queryWorkers(APPLICATION, "worker-b", 1).isEmpty());
        assertEquals(1, server.queryWorkers("other", null, 10).size());
        jdbc.execute("DROP TABLE simulation_record");
        assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class,
                () -> server.queryWorkers(APPLICATION, null, 10)).getError());
    }

    /** 停止快照只是观察，不取消任务、续租授权或解除任何旧执行风险。 */
    @Test
    void testObservationDoesNotChangeExecutionAuthority() {
        server.declareHandler(APPLICATION, "scan", CAPABILITY);
        var run = trigger();
        var assignment = server.claimShards(new ClaimWorkRequest(APPLICATION, "worker", "claim", Map.of("scan", CAPABILITY), 1, true)).getFirst();
        server.startAttempt(assignment.context().attemptId(), "worker", "start");
        var before = store.findAttempt(assignment.context().attemptId());
        clock.advance(Duration.ofSeconds(1));
        server.reportWorkerStatus(status("worker", 1, WorkerPhase.STOPPED, 0));
        assertEquals(before, store.findAttempt(before.attemptId()));
        assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
        assertTrue(server.renew(before.attemptId(), "worker").leaseExpiresAt().isAfter(before.leaseExpiresAt()));
        assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(before.attemptId()).state());
    }

    /** 空闲实例也产生新快照，正常关闭后查询可见停止且容量归零。 */
    @Test
    void testIdleWorkerHeartbeatsAndStops() throws Exception {
        WindJobWorker worker = worker(server, (parameters, execution) -> { });
        try {
            worker.start();
            WorkerObservation first = awaitStatus(value -> value.status().phase() == WorkerPhase.RUNNING && value.status().occupiedCapacity() == 0);
            assertEquals(0, first.status().occupiedCapacity());
            assertEquals(Map.of("scan", CAPABILITY), first.status().handlerCapabilities());
            clock.advance(Duration.ofSeconds(1));
            WorkerObservation next = awaitStatus(value -> value.status().sequence() > first.status().sequence()
                    && value.observedAt().equals(clock.instant()));
            assertTrue(next.isRecent(Duration.ofSeconds(1)));
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
            WorkerObservation stopped = server.queryWorkers(APPLICATION, null, 10).getFirst();
            assertEquals(WorkerPhase.STOPPED, stopped.status().phase());
            assertEquals(0, stopped.status().occupiedCapacity());
        } finally {
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    /** 满载仍能上报，排空期间保留真实占用；业务未返回时不报停止。 */
    @Test
    void testBusyAndDrainingWorkerRemainsObservable() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        WindJobWorker worker = worker(server, (parameters, execution) -> {
            entered.countDown();
            release.await(10, TimeUnit.SECONDS);
        });
        try {
            worker.start();
            var run = trigger();
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            awaitStatus(value -> value.status().phase() == WorkerPhase.RUNNING && value.status().occupiedCapacity() == 1);
            worker.shutdown(Duration.ofMillis(100));
            WorkerObservation draining = awaitStatus(value -> value.status().phase() == WorkerPhase.DRAINING);
            assertEquals(1, draining.status().occupiedCapacity());
            clock.advance(Duration.ofSeconds(1));
            awaitStatus(value -> value.status().phase() == WorkerPhase.DRAINING && value.status().sequence() > draining.status().sequence());
            assertFalse(worker.awaitTermination(Duration.ofMillis(150)));
            assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
            release.countDown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
            assertEquals(WorkerPhase.STOPPED, server.queryWorkers(APPLICATION, null, 10).getFirst().status().phase());
        } finally {
            release.countDown();
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    /** 观察链路故障不改变业务结果，也不能阻止 Worker 资源退出。 */
    @Test
    void testStatusFailureDoesNotBlockBusinessExecution() throws Exception {
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doThrow(new SchedulerException(SchedulerError.UNAVAILABLE, "测试观察不可用")).when(client).reportWorkerStatus(any());
        CountDownLatch reported = new CountDownLatch(1);
        doAnswer(invocation -> {
            server.report(invocation.getArgument(0));
            reported.countDown();
            return null;
        }).when(client).report(any());
        AtomicInteger businessCalls = new AtomicInteger();
        WindJobWorker worker = worker(client, (parameters, execution) -> businessCalls.incrementAndGet());
        try {
            worker.start();
            var run = trigger();
            assertTrue(reported.await(5, TimeUnit.SECONDS));
            assertEquals(1, businessCalls.get());
            assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
            assertTrue(server.queryWorkers(APPLICATION, null, 10).isEmpty());
        } finally {
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    /** 已结束业务的回报调用仍在运行时，观察保持排空；实际调用退出后才报停止。 */
    @Test
    void testUncooperativeResultReportDelaysStoppedObservation() throws Exception {
        CountDownLatch reportEntered = new CountDownLatch(1);
        CountDownLatch releaseReport = new CountDownLatch(1);
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            reportEntered.countDown();
            boolean released = false;
            long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (!released && System.nanoTime() < until) {
                try {
                    released = releaseReport.await(100, TimeUnit.MILLISECONDS);
                } catch (InterruptedException ignored) {
                    // 模拟忽略中断的外部调用；取消 Future 不等于该调用已退出。
                }
            }
            server.report(invocation.getArgument(0));
            return null;
        }).when(client).report(any());
        WindJobWorker worker = worker(client, (parameters, execution) -> { });
        try {
            worker.start();
            trigger();
            assertTrue(reportEntered.await(5, TimeUnit.SECONDS));
            worker.shutdown(Duration.ofMillis(100));
            awaitStatus(value -> value.status().phase() == WorkerPhase.DRAINING && value.status().occupiedCapacity() == 0);
            assertFalse(worker.awaitTermination(Duration.ofMillis(100)));
            assertEquals(WorkerPhase.DRAINING, server.queryWorkers(APPLICATION, null, 10).getFirst().status().phase());
            releaseReport.countDown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
            assertEquals(WorkerPhase.STOPPED, server.queryWorkers(APPLICATION, null, 10).getFirst().status().phase());
        } finally {
            releaseReport.countDown();
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    /** 最后一次停止观察没有送达，不无限阻止退出；旧观察仅按存储时间逐渐过期。 */
    @Test
    void testLostFinalStatusDoesNotPreventTerminationOrRefreshOldObservation() throws Exception {
        AtomicInteger stoppedAttempts = new AtomicInteger();
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            WorkerStatus status = invocation.getArgument(0);
            if (status.phase() == WorkerPhase.STOPPED) {
                stoppedAttempts.incrementAndGet();
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "测试最终上报丢失");
            }
            server.reportWorkerStatus(status);
            return null;
        }).when(client).reportWorkerStatus(any());
        WindJobWorker worker = worker(client, (parameters, execution) -> { });
        try {
            worker.start();
            WorkerObservation first = awaitStatus(value -> value.status().phase() == WorkerPhase.RUNNING);
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
            assertEquals(1, stoppedAttempts.get(), "最终观察尽力一次，不无限重试阻塞关闭");
            clock.advance(Duration.ofMinutes(1));
            var observed = server.queryWorkers(APPLICATION, null, 10).getFirst();
            assertFalse(observed.isRecent(Duration.ofSeconds(30)));
            assertTrue(observed.observedAt().compareTo(first.observedAt()) >= 0);
            assertTrue(observed.status().phase() != WorkerPhase.STOPPED);
        } finally {
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    /** 观察调用变慢不占业务执行或续租资源；实际观察尚未返回时不能伪报执行器退出。 */
    @Test
    void testSlowObservationDoesNotBlockBusinessAndStillCountsForTermination() throws Exception {
        CountDownLatch statusEntered = new CountDownLatch(1);
        CountDownLatch releaseStatus = new CountDownLatch(1);
        CountDownLatch reported = new CountDownLatch(1);
        AtomicInteger observations = new AtomicInteger();
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            WorkerStatus status = invocation.getArgument(0);
            if (observations.incrementAndGet() == 1) {
                statusEntered.countDown();
                releaseStatus.await(10, TimeUnit.SECONDS);
            }
            server.reportWorkerStatus(status);
            return null;
        }).when(client).reportWorkerStatus(any());
        doAnswer(invocation -> {
            server.report(invocation.getArgument(0));
            reported.countDown();
            return null;
        }).when(client).report(any());
        WindJobWorker worker = worker(client, (parameters, execution) -> { });
        try {
            worker.start();
            assertTrue(statusEntered.await(5, TimeUnit.SECONDS));
            var run = trigger();
            assertTrue(reported.await(5, TimeUnit.SECONDS));
            assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
            worker.shutdown();
            assertFalse(worker.awaitTermination(Duration.ofMillis(150)));
            releaseStatus.countDown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
            assertEquals(WorkerPhase.STOPPED, server.queryWorkers(APPLICATION, null, 10).getFirst().status().phase());
        } finally {
            releaseStatus.countDown();
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    /** Server 已接受第一项声明但响应未返回。关闭应立即停止接纳新声明，退出须等在途声明结束。 */
    @Test
    void testShutdownDuringDeclarationWaitsAndSkipsRemainingBindings() throws Exception {
        CompletableFuture<String> declared = new CompletableFuture<>();
        CountDownLatch releaseResponse = new CountDownLatch(1);
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            String handler = invocation.getArgument(1);
            server.declareHandler(invocation.getArgument(0), handler, invocation.getArgument(2));
            declared.complete(handler);
            assertTrue(releaseResponse.await(10, TimeUnit.SECONDS));
            return null;
        }).when(client).declareHandler(anyString(), anyString(), any());
        WindJobWorker worker = workerWithTwoBindings(client);
        try (var pool = Executors.newFixedThreadPool(2)) {
            try {
                var startup = pool.submit(worker::start);
                String first = declared.get(5, TimeUnit.SECONDS);
                var duplicate = pool.submit(worker::start);
                var rejected = assertThrows(ExecutionException.class, () -> duplicate.get(2, TimeUnit.SECONDS));
                assertInstanceOf(IllegalStateException.class, rejected.getCause());
                JobRun run = server.triggerJob(createJob(first).key(), "trigger", null);
                pool.submit(() -> worker.shutdown()).get(2, TimeUnit.SECONDS);
                assertFalse(worker.awaitTermination(Duration.ofMillis(150)), "声明仍占用通信资源时不能确认退出");
                releaseResponse.countDown();
                var failure = assertThrows(ExecutionException.class, () -> startup.get(5, TimeUnit.SECONDS));
                assertInstanceOf(IllegalStateException.class, failure.getCause());
                assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));

                String other = first.equals("scan") ? "archive" : "scan";
                assertNull(createJob(other).handlerCapability(), "关闭后不应再向 Server 声明其余处理器");
                assertTrue(server.queryWorkers(APPLICATION, null, 1).isEmpty());
                var work = server.queryWorkItems(run.runId(), null, 1).getFirst();
                assertTrue(server.queryAttempts(work.workItemId(), 0, 1).isEmpty());
                assertThrows(IllegalStateException.class, worker::start);
            } finally {
                releaseResponse.countDown();
                worker.shutdown();
                assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
            }
        }
    }

    /** 直接接入在部分声明失败后可显式重试，全部绑定就绪才对外报告可执行。 */
    @Test
    void testRetryStartupAfterPartialDeclarationFailure() throws Exception {
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        AtomicInteger declarations = new AtomicInteger();
        doAnswer(invocation -> {
            if (declarations.incrementAndGet() == 2) {
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "声明暂不可用");
            }
            server.declareHandler(invocation.getArgument(0), invocation.getArgument(1), invocation.getArgument(2));
            return null;
        }).when(client).declareHandler(anyString(), anyString(), any());
        WindJobWorker worker = workerWithTwoBindings(client);
        try {
            assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class, worker::start).getError());
            assertTrue(server.queryWorkers(APPLICATION, null, 1).isEmpty());
            worker.start();
            var running = awaitStatus(value -> value.status().phase() == WorkerPhase.RUNNING);
            assertEquals(Map.of("scan", CAPABILITY, "archive", CAPABILITY), running.status().handlerCapabilities());
            assertEquals(CAPABILITY, createJob("scan").handlerCapability());
            assertEquals(CAPABILITY, createJob("archive").handlerCapability());
            assertThrows(IllegalStateException.class, worker::start);
        } finally {
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
        assertEquals(WorkerPhase.STOPPED, server.queryWorkers(APPLICATION, null, 1).getFirst().status().phase());
    }

    /** 声明仍在途时关闭，不启动观察或遗留线程；启动失败后仍可完成资源收尾。 */
    @Test
    void testShutdownDuringFailedStartupDoesNotStartObservation() throws Exception {
        CountDownLatch declarationEntered = new CountDownLatch(1);
        CountDownLatch releaseDeclaration = new CountDownLatch(1);
        CountDownLatch observationEntered = new CountDownLatch(1);
        CountDownLatch releaseObservation = new CountDownLatch(1);
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            declarationEntered.countDown();
            releaseDeclaration.await(10, TimeUnit.SECONDS);
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "测试启动声明失败");
        }).when(client).declareHandler(anyString(), anyString(), any());
        doAnswer(invocation -> {
            observationEntered.countDown();
            releaseObservation.await(10, TimeUnit.SECONDS);
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "测试观察失败");
        }).when(client).reportWorkerStatus(any());
        WindJobWorker worker = worker(client, (parameters, execution) -> { });
        ExecutorService starter = Executors.newSingleThreadExecutor();
        try {
            var startup = starter.submit(worker::start);
            assertTrue(declarationEntered.await(5, TimeUnit.SECONDS));
            worker.shutdown();
            assertFalse(worker.awaitTermination(Duration.ofMillis(150)), "声明失败返回前仍在使用通信资源");
            assertFalse(observationEntered.await(1, TimeUnit.SECONDS), "绑定未完整声明前不能启动观察线程");
            releaseDeclaration.countDown();
            var failure = assertThrows(ExecutionException.class, () -> startup.get(5, TimeUnit.SECONDS));
            assertEquals(SchedulerError.UNAVAILABLE, assertInstanceOf(SchedulerException.class, failure.getCause()).getError());
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        } finally {
            releaseDeclaration.countDown();
            releaseObservation.countDown();
            starter.shutdownNow();
            assertTrue(starter.awaitTermination(5, TimeUnit.SECONDS));
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    private WorkerStatus status(String workerId, long sequence, WorkerPhase phase, int occupied) {
        return new WorkerStatus(APPLICATION, workerId, sequence, phase, 1, occupied, Map.of("scan", CAPABILITY));
    }

    private WindJobWorker worker(SchedulerClient client, WindJobHandler<String> handler) {
        return new WindJobWorker(client, APPLICATION, "worker", List.of(new HandlerBinding<>("scan", CAPABILITY, value -> value, handler)), 1,
                Duration.ofMillis(25), Duration.ofMillis(100), Duration.ofMillis(10), Duration.ofMillis(25));
    }

    private WindJobWorker workerWithTwoBindings(SchedulerClient client) {
        var scan = new HandlerBinding<String>("scan", CAPABILITY, value -> value, (parameters, execution) -> { });
        var archive = new HandlerBinding<String>("archive", CAPABILITY, value -> value, (parameters, execution) -> { });
        return new WindJobWorker(client, APPLICATION, "worker", List.of(scan, archive), 1,
                Duration.ofMillis(25), Duration.ofMillis(100), Duration.ofMillis(10));
    }

    private JobRun trigger() {
        return server.triggerJob(createJob("scan").key(), "trigger", null);
    }

    private JobDefinition createJob(String handler) {
        var policy = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofSeconds(20), null);
        return server.createJob(new JobKey(APPLICATION, "status-" + handler), handler, "input", policy, JobDefinitionState.ENABLED);
    }

    private WorkerObservation awaitStatus(Predicate<WorkerObservation> condition) throws InterruptedException {
        long until = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < until) {
            var values = server.queryWorkers(APPLICATION, null, 10);
            for (WorkerObservation value : values) {
                if (condition.test(value)) {
                    return value;
                }
            }
            TimeUnit.MILLISECONDS.sleep(10);
        }
        return fail("未在期限内观察到目标实例状态");
    }
}
