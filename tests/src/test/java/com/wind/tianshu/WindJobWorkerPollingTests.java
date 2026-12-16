package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.spi.SchedulerClient;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 轮询行为以 SchedulerClient 外显请求与真实业务结果验证；不观察 Worker 私有定时任务。
 *
 * @author wuxp
 * @since 2026-11-08
 */
class WindJobWorkerPollingTests extends AbstractJdbcTests {

    private static final HandlerCapability CAPABILITY = new HandlerCapability("polling-v1", RecoveryMode.NONE);

    /** 连续空领取始终按配置间隔检查，不累积额外退避，也不能退化为忙循环。 */
    @Test
    void testEmptyClaimsKeepConfiguredPollingInterval() throws Exception {
        List<Long> claims = new ArrayList<>();
        CountDownLatch observed = new CountDownLatch(6);
        SchedulerClient client = new EmptyClient() {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                synchronized (claims) {
                    claims.add(System.nanoTime());
                }
                observed.countDown();
                return List.of();
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("polling", CAPABILITY, value -> value,
                (parameters, execution) -> { });
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofMillis(100), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(observed.await(2, TimeUnit.SECONDS), "连续空领取不能把100ms检查周期累计为秒级等待");
        } finally {
            worker.shutdown(Duration.ofSeconds(1));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
        List<Long> times;
        synchronized (claims) {
            times = List.copyOf(claims);
        }
        assertTrue(times.size() >= 6, "必须实际观察到连续空领取");
        for (int index = 1; index < times.size(); index++) {
            long gap = times.get(index) - times.get(index - 1);
            assertTrue(gap >= TimeUnit.MILLISECONDS.toNanos(90), "空载请求不能绕过配置间隔形成忙循环: " + gap);
        }
    }

    /** 单片完成后立即检查剩余工作，空结果不应让同一次容量释放再次发起领取。 */
    @Test
    void testOneCompletionTriggersOnlyOneEmptyRefill() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        var run = server.triggerJob(createJob(server, "single-refill"), "first", null);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        CountDownLatch refilled = new CountDownLatch(1);
        CountDownLatch repeated = new CountDownLatch(1);
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                var result = super.claimShards(request);
                if (result.isEmpty()) {
                    if (refilled.getCount() == 0) {
                        repeated.countDown();
                    }
                    refilled.countDown();
                }
                return result;
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("polling", CAPABILITY, value -> value, (parameters, execution) -> {
            started.countDown();
            assertTrue(finish.await(5, TimeUnit.SECONDS));
        });
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofSeconds(10), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(started.await(3, TimeUnit.SECONDS));
            finish.countDown();
            assertTrue(refilled.await(2, TimeUnit.SECONDS), "完成后应立即补位");
            assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
            assertFalse(repeated.await(300, TimeUnit.MILLISECONDS), "空领取后不应重复消费本次补位信号");
        } finally {
            finish.countDown();
            worker.shutdown(Duration.ofSeconds(1));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    /** 另一次领取的空响应在途时释放容量，收到空响应后仍须及时领取刚受理的新任务。 */
    @Test
    void testCompletionDuringPendingClaimRefillsAfterEmptyResponse() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        JobKey key = createJob(server, "pending-refill");
        var first = server.triggerJob(key, "first", null);
        CountDownLatch emptyInFlight = new CountDownLatch(1);
        CompletableFuture<Void> returnEmpty = new CompletableFuture<>();
        CountDownLatch capacityReleased = new CountDownLatch(1);
        CountDownLatch reported = new CountDownLatch(2);
        AtomicInteger executions = new AtomicInteger();
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                var result = super.claimShards(request);
                if (result.isEmpty() && emptyInFlight.getCount() > 0) {
                    emptyInFlight.countDown();
                    returnEmpty.orTimeout(8, TimeUnit.SECONDS).join();
                }
                return result;
            }

            @Override
            public void report(ReportExecutionRequest request) {
                super.report(request);
                reported.countDown();
            }

            @Override
            public void reportWorkerStatus(WorkerStatus status) {
                if (reported.getCount() == 1 && status.occupiedCapacity() == 1) {
                    capacityReleased.countDown();
                }
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("polling", CAPABILITY, value -> value, (parameters, execution) -> {
            executions.incrementAndGet();
            assertTrue(emptyInFlight.await(3, TimeUnit.SECONDS));
        });
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 2,
                Duration.ofSeconds(10), Duration.ofSeconds(1), Duration.ofMillis(10), Duration.ofMillis(25));
        try {
            worker.start();
            assertTrue(capacityReleased.await(5, TimeUnit.SECONDS), "首轮结束后只应保留在途领取占用的容量");
            assertEquals(JobRunState.SUCCEEDED, server.findRun(first.runId()).state());
            var next = server.triggerJob(key, "second", null);
            returnEmpty.complete(null);
            assertTrue(reported.await(2, TimeUnit.SECONDS), "并发释放的容量应触发补位，无需等待下个轮询周期");
            assertEquals(JobRunState.SUCCEEDED, server.findRun(next.runId()).state());
            assertEquals(2, executions.get());
        } finally {
            returnEmpty.complete(null);
            worker.shutdown(Duration.ofSeconds(1));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    /** 业务完成释放容量后立即补位，不等待下个轮询周期。 */
    @Test
    void testCompletedExecutionRefillsCapacityImmediately() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        server.declareHandler("billing", "polling", CAPABILITY);
        JobKey key = new JobKey("billing", "polling");
        server.createJob(key, "polling", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED, new Sharding(2, Map.of()));
        server.triggerJob(key, "trigger", null);
        CountDownLatch processed = new CountDownLatch(2);
        AtomicInteger calls = new AtomicInteger();
        AtomicLong firstFinished = new AtomicLong();
        AtomicLong secondClaimed = new AtomicLong();
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                List<ShardExecutionAssignment> result = super.claimShards(request);
                if (!result.isEmpty() && calls.get() > 0) {
                    secondClaimed.compareAndSet(0, System.nanoTime());
                }
                calls.incrementAndGet();
                return result;
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("polling", CAPABILITY, value -> value, (parameters, execution) -> {
            if (processed.getCount() == 2) {
                firstFinished.set(System.nanoTime());
            }
            processed.countDown();
        });
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofSeconds(2), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(processed.await(5, TimeUnit.SECONDS));
            assertTrue(secondClaimed.get() > 0);
            assertTrue(secondClaimed.get() - firstFinished.get() < TimeUnit.MILLISECONDS.toNanos(500),
                    "业务完成后应立即补位，不能等待两秒轮询周期");
        } finally {
            worker.shutdown(Duration.ofSeconds(1));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    /** 满载期间不发起领取，释放容量后恢复周期检查并发现后续工作。 */
    @Test
    void testFullCapacitySkipsClaimsUntilReleased() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        JobKey key = createJob(server, "busy-capacity");
        server.triggerJob(key, "first", null);
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch finishFirst = new CountDownLatch(1);
        CountDownLatch emptyClaim = new CountDownLatch(1);
        CountDownLatch emptyChecks = new CountDownLatch(3);
        CountDownLatch secondReported = new CountDownLatch(1);
        AtomicInteger executions = new AtomicInteger();
        AtomicInteger reports = new AtomicInteger();
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                List<ShardExecutionAssignment> result = super.claimShards(request);
                if (result.isEmpty()) {
                    emptyClaim.countDown();
                    emptyChecks.countDown();
                }
                return result;
            }

            @Override
            public void report(ReportExecutionRequest request) {
                super.report(request);
                if (reports.incrementAndGet() == 2) {
                    secondReported.countDown();
                }
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("polling", CAPABILITY, value -> value, (parameters, execution) -> {
            if (executions.incrementAndGet() == 1) {
                firstStarted.countDown();
                assertTrue(finishFirst.await(5, TimeUnit.SECONDS), "测试必须最终释放首个业务执行");
            }
        });
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(firstStarted.await(3, TimeUnit.SECONDS));
            assertFalse(emptyClaim.await(1, TimeUnit.SECONDS), "容量占满时不应发起空领取");
            finishFirst.countDown();
            assertTrue(emptyClaim.await(1, TimeUnit.SECONDS));
            assertTrue(emptyChecks.await(500, TimeUnit.MILLISECONDS), "释放容量后应按配置周期继续领取");
            var next = server.triggerJob(key, "second", null);
            assertTrue(secondReported.await(2, TimeUnit.SECONDS), "释放后应继续发现并完成新的业务工作");
            assertEquals(2, executions.get());
            assertEquals(JobRunState.SUCCEEDED, server.findRun(next.runId()).state());
        } finally {
            finishFirst.countDown();
            worker.shutdown(Duration.ofSeconds(1));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    /** 已授予但响应未知的领取沿原请求重试，恢复后不重复业务且不按空载成功处理。 */
    @Test
    void testUnavailableClaimReplaysOriginalRequestAndRecovers() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        JobKey key = createJob(server, "claim-unavailable");
        var run = server.triggerJob(key, "trigger", null);
        AtomicReference<String> originalRequest = new AtomicReference<>();
        AtomicBoolean identityChanged = new AtomicBoolean();
        AtomicInteger unavailableResponses = new AtomicInteger(4);
        AtomicInteger executions = new AtomicInteger();
        CountDownLatch reported = new CountDownLatch(1);
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                List<ShardExecutionAssignment> result = super.claimShards(request);
                if (!result.isEmpty()) {
                    if (!originalRequest.compareAndSet(null, request.requestId()) && !originalRequest.get().equals(request.requestId())) {
                        identityChanged.set(true);
                    }
                    if (unavailableResponses.getAndDecrement() > 0) {
                        throw new SchedulerException(SchedulerError.UNAVAILABLE, "测试领取响应未确认");
                    }
                }
                return result;
            }

            @Override
            public void report(ReportExecutionRequest request) {
                super.report(request);
                reported.countDown();
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("polling", CAPABILITY, value -> value,
                (parameters, execution) -> executions.incrementAndGet());
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(reported.await(3, TimeUnit.SECONDS));
            assertFalse(identityChanged.get(), "未确认领取必须复用原 requestId");
            assertEquals(1, executions.get());
            assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
            var shard = server.queryWorkItems(run.runId(), null, 1).getFirst();
            assertEquals(1, server.queryAttempts(shard.workItemId(), 0, 10).size());
        } finally {
            worker.shutdown(Duration.ofSeconds(1));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    private static JobKey createJob(WindJobServer server, String name) {
        server.declareHandler("billing", "polling", CAPABILITY);
        JobKey key = new JobKey("billing", name);
        server.createJob(key, "polling", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        return key;
    }

    private static class EmptyClient implements SchedulerClient {
        @Override
        public void declareHandler(String application, String handlerKey, HandlerCapability capability) {
        }

        @Override
        public void reportWorkerStatus(WorkerStatus status) {
        }

        @Override
        public List<ExecutionAssignment> claim(ClaimWorkRequest request) {
            return List.of();
        }

        @Override
        public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
            return List.of();
        }

        @Override
        public LeaseRenewal startAttempt(String attemptId, String workerId, String startRequestId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void releaseNotStarted(String attemptId, String workerId, String releaseRequestId, String reason) {
            throw new UnsupportedOperationException();
        }

        @Override
        public LeaseRenewal renew(String attemptId, String workerId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void report(ReportExecutionRequest request) {
            throw new UnsupportedOperationException();
        }
    }

    private static class DelegatingClient extends EmptyClient {
        private final WindJobServer server;

        private DelegatingClient(WindJobServer server) {
            this.server = server;
        }

        @Override
        public void declareHandler(String application, String handlerKey, HandlerCapability capability) {
            server.declareHandler(application, handlerKey, capability);
        }

        @Override
        public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
            return server.claimShards(request);
        }

        @Override
        public LeaseRenewal startAttempt(String attemptId, String workerId, String startRequestId) {
            return server.startAttempt(attemptId, workerId, startRequestId);
        }

        @Override
        public void releaseNotStarted(String attemptId, String workerId, String releaseRequestId, String reason) {
            server.releaseNotStarted(attemptId, workerId, releaseRequestId, reason);
        }

        @Override
        public LeaseRenewal renew(String attemptId, String workerId) {
            return server.renew(attemptId, workerId);
        }

        @Override
        public void report(ReportExecutionRequest request) {
            server.report(request);
        }
    }
}
