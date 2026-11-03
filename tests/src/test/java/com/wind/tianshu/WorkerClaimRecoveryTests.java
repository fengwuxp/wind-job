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
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.spi.SchedulerClient;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * 领取失败的可用性边界：永久拒绝停止新接单，短授权不制造拒绝风暴或阻塞其它处理器。
 *
 * @author wuxp
 * @since 2026-10-30
 */
class WorkerClaimRecoveryTests extends AbstractJdbcTests {

    private static final HandlerCapability CAPABILITY = new HandlerCapability("claim-recovery-v1", RecoveryMode.NONE);

    private WindJobServer server;

    @BeforeEach
    void prepare() {
        server = new WindJobServer(store, clock, Duration.ofSeconds(10));
    }

    /** 在途片不受永久领取拒绝影响；退出原组件后，新组件仍能完成剩余片。 */
    @ParameterizedTest
    @EnumSource(value = SchedulerError.class, names = {"ACCESS_DENIED", "REQUEST_CONFLICT", "NOT_FOUND"})
    void testPermanentClaimRefusalDrainsWithoutDiscardingActiveWork(SchedulerError error) throws Exception {
        JobRun run = createRun("scan", 2);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        CountDownLatch reported = new CountDownLatch(1);
        CountDownLatch claimedAfterRefusal = new CountDownLatch(1);
        AtomicInteger claimCalls = new AtomicInteger();
        AtomicInteger handled = new AtomicInteger();
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            int count = claimCalls.incrementAndGet();
            if (count == 1) {
                return server.claimShards(invocation.getArgument(0));
            }
            if (count > 2) {
                claimedAfterRefusal.countDown();
            }
            throw new SchedulerException(error, "测试永久领取拒绝");
        }).when(client).claimShards(any());
        doAnswer(invocation -> {
            server.report(invocation.getArgument(0));
            reported.countDown();
            return null;
        }).when(client).report(any());
        HandlerBinding<String> binding = binding("scan", (parameters, execution) -> {
            handled.incrementAndGet();
            entered.countDown();
            finish.await(5, TimeUnit.SECONDS);
        });
        WindJobWorker worker = worker(client, "first", List.of(binding), 2);
        try {
            worker.start();
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            await(() -> server.queryWorkers("billing", null, 10).stream()
                    .anyMatch(value -> value.status().workerId().equals("first") && value.status().phase() == WorkerPhase.DRAINING));
            assertFalse(claimedAfterRefusal.await(150, TimeUnit.MILLISECONDS));
            finish.countDown();
            assertTrue(reported.await(3, TimeUnit.SECONDS));
            assertEquals(1, handled.get());
            assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
        } finally {
            finish.countDown();
            worker.shutdown(Duration.ofSeconds(1));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
        WindJobWorker replacement = worker(server, "replacement", List.of(binding("scan", (parameters, execution) -> handled.incrementAndGet())), 1);
        try {
            replacement.start();
            await(() -> server.findRun(run.runId()).state() == JobRunState.SUCCEEDED);
            assertEquals(2, handled.get());
            for (var shard : server.queryWorkItems(run.runId(), null, 10)) {
                assertEquals(1, server.queryAttempts(shard.workItemId(), 0, 10).size());
            }
        } finally {
            replacement.shutdown(Duration.ofSeconds(1));
            assertTrue(replacement.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    /** 本地无法使用的短授权按处理器退避，健康处理器仍执行；配置恢复后自动恢复原任务。 */
    @Test
    void testShortGrantsBackOffPerHandlerAndRecoverWithoutBusinessRetry() throws Exception {
        JobRun slow = createRun("short", 1);
        AtomicBoolean shortLease = new AtomicBoolean(true);
        CountDownLatch firstRejected = new CountDownLatch(1);
        CountDownLatch healthyReported = new CountDownLatch(1);
        CountDownLatch excessRejections = new CountDownLatch(1);
        AtomicInteger releases = new AtomicInteger();
        AtomicInteger handledShort = new AtomicInteger();
        AtomicInteger handledHealthy = new AtomicInteger();
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            ClaimWorkRequest request = invocation.getArgument(0);
            Duration lease = Duration.ofSeconds(10);
            if (shortLease.get() && request.handlerCapabilities().containsKey("short")) {
                lease = Duration.ofMillis(1);
            }
            return store.claimShards(request, lease);
        }).when(client).claimShards(any());
        doAnswer(invocation -> {
            server.releaseNotStarted(invocation.getArgument(0), invocation.getArgument(1), invocation.getArgument(2), invocation.getArgument(3));
            firstRejected.countDown();
            if (releases.incrementAndGet() > 1) {
                excessRejections.countDown();
            }
            return null;
        }).when(client).releaseNotStarted(any(), any(), any(), any());
        doAnswer(invocation -> {
            ReportExecutionRequest request = invocation.getArgument(0);
            server.report(request);
            String runId = store.findWorkItem(store.findAttempt(request.attemptId()).workItemId()).runId();
            if (store.findRun(runId).handlerKey().equals("healthy")) {
                healthyReported.countDown();
            }
            return null;
        }).when(client).report(any());
        WindJobWorker worker = worker(client, "worker", List.of(
                binding("short", (parameters, execution) -> handledShort.incrementAndGet()),
                binding("healthy", (parameters, execution) -> handledHealthy.incrementAndGet())), 1);
        try {
            worker.start();
            assertTrue(firstRejected.await(3, TimeUnit.SECONDS));
            createRun("healthy", 1);
            assertTrue(healthyReported.await(1, TimeUnit.SECONDS), "单处理器冷却不能阻塞其他处理器");
            assertFalse(excessRejections.await(150, TimeUnit.MILLISECONDS), "短授权不能按任务轮询频率反复生成历史");
            assertEquals(0, handledShort.get());
            assertEquals(1, handledHealthy.get());
            shortLease.set(false);
            await(() -> server.findRun(slow.runId()).state() == JobRunState.SUCCEEDED);
            assertEquals(1, handledShort.get());
            var shard = server.queryWorkItems(slow.runId(), null, 1).getFirst();
            var attempts = server.queryAttempts(shard.workItemId(), 0, 10);
            assertEquals(List.of(ExecutionAttemptState.REJECTED, ExecutionAttemptState.SUCCEEDED), attempts.stream().map(value -> value.state()).toList());
        } finally {
            worker.shutdown(Duration.ofSeconds(1));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    /** 释放接口暂不可用不能让长授权占住领取线程；未确认释放仍由 Server 回收。 */
    @Test
    void testUnavailableReleaseDoesNotBlockOtherHandlerUntilLongGrantExpires() throws Exception {
        JobRun slow = createRun("short", 1);
        CountDownLatch releaseAttempted = new CountDownLatch(1);
        CountDownLatch healthyReported = new CountDownLatch(1);
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            ClaimWorkRequest request = invocation.getArgument(0);
            Duration lease = request.handlerCapabilities().containsKey("short") ? Duration.ofSeconds(10) : Duration.ofSeconds(20);
            return store.claimShards(request, lease);
        }).when(client).claimShards(any());
        doAnswer(invocation -> {
            releaseAttempted.countDown();
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "测试释放不可用");
        }).when(client).releaseNotStarted(any(), any(), any(), any());
        doAnswer(invocation -> {
            server.report(invocation.getArgument(0));
            healthyReported.countDown();
            return null;
        }).when(client).report(any());
        AtomicInteger shortCalls = new AtomicInteger();
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(
                binding("short", (parameters, execution) -> shortCalls.incrementAndGet()), binding("healthy", (parameters, execution) -> { })), 1,
                Duration.ofMillis(25), Duration.ofSeconds(5), Duration.ofSeconds(11), Duration.ofMillis(25));
        try {
            worker.start();
            assertTrue(releaseAttempted.await(3, TimeUnit.SECONDS));
            createRun("healthy", 1);
            assertTrue(healthyReported.await(3, TimeUnit.SECONDS), "不能等待长授权结束才服务其它处理器");
            assertEquals(0, shortCalls.get());
            var work = store.queryWorkItems(slow.runId(), null, 1).getFirst();
            assertEquals(ExecutionAttemptState.GRANTED, store.findAttempt(work.currentAttemptId()).state());
        } finally {
            worker.shutdown(Duration.ofSeconds(1));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    /** 暂时状态冲突可恢复；响应未知期间仍重放原领取身份与完整内容。 */
    @Test
    void testTransientRefusalAndUnavailableClaimRecover() throws Exception {
        JobRun run = createRun("scan", 1);
        AtomicInteger claims = new AtomicInteger();
        AtomicReference<ClaimWorkRequest> unknown = new AtomicReference<>();
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            ClaimWorkRequest request = invocation.getArgument(0);
            int count = claims.incrementAndGet();
            if (count == 1) {
                throw new SchedulerException(SchedulerError.STATE_CONFLICT, "测试短暂状态变化");
            }
            if (count == 2) {
                unknown.set(request);
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "测试响应未知");
            }
            if (count == 3) {
                assertEquals(unknown.get(), request);
            }
            return server.claimShards(request);
        }).when(client).claimShards(any());
        AtomicInteger handled = new AtomicInteger();
        WindJobWorker worker = worker(client, "worker", List.of(binding("scan", (parameters, execution) -> handled.incrementAndGet())), 1);
        try {
            worker.start();
            await(() -> server.findRun(run.runId()).state() == JobRunState.SUCCEEDED);
            assertEquals(1, handled.get());
        } finally {
            worker.shutdown(Duration.ofSeconds(1));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    private JobRun createRun(String handler, int shards) {
        server.declareHandler("billing", handler, CAPABILITY);
        JobKey key = new JobKey("billing", handler);
        server.createJob(key, handler, "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofSeconds(20), null),
                JobDefinitionState.ENABLED, new Sharding(shards, Map.of()));
        return server.triggerJob(key, "trigger", null);
    }

    private HandlerBinding<String> binding(String name, WindJobHandler<String> handler) {
        return new HandlerBinding<>(name, CAPABILITY, value -> value, handler);
    }

    private WindJobWorker worker(SchedulerClient client, String workerId, List<HandlerBinding<?>> handlers, int capacity) {
        return new WindJobWorker(client, "billing", workerId, handlers, capacity,
                Duration.ofMillis(25), Duration.ofMillis(100), Duration.ofMillis(10), Duration.ofMillis(25));
    }

    private void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertTrue(condition.getAsBoolean(), "未在期限内完成目标行为");
    }
}
