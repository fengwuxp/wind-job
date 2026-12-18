package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.spi.SchedulerClient;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 通过真实 Client、Server 和 H2 测试适配验证业务执行。
 *
 * @author wuxp
 * @since 2026-10-29
 */
class WindJobWorkerTests extends AbstractJdbcTests {

    @Test
    void testUnavailableReleaseDoesNotBlockOtherShard() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofMillis(300));
        HandlerCapability capability = new HandlerCapability("release-unavailable-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "release-unavailable", capability);
        JobKey key = new JobKey("billing", "release-unavailable");
        server.createJob(key, "release-unavailable", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED, new Sharding(2, Map.of()));
        var run = server.triggerJob(key, "trigger", null);
        AtomicBoolean delayFirst = new AtomicBoolean(true);
        AtomicReference<ShardExecutionAssignment> delayed = new AtomicReference<>();
        AtomicReference<String> releaseId = new AtomicReference<>();
        AtomicBoolean releaseIdChanged = new AtomicBoolean();
        AtomicInteger releaseCalls = new AtomicInteger();
        AtomicInteger handlerCalls = new AtomicInteger();
        CountDownLatch reported = new CountDownLatch(1);
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                List<ShardExecutionAssignment> assignments = super.claimShards(request);
                if (!assignments.isEmpty() && delayFirst.compareAndSet(true, false)) {
                    delayed.set(assignments.getFirst());
                    try {
                        new CountDownLatch(1).await(600, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(interrupted);
                    }
                }
                return assignments;
            }

            @Override
            public void releaseNotStarted(String attemptId, String workerId, String requestId, String reason) {
                if (!releaseId.compareAndSet(null, requestId) && !releaseId.get().equals(requestId)) {
                    releaseIdChanged.set(true);
                }
                releaseCalls.incrementAndGet();
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "不可用");
            }

            @Override
            public void report(ReportExecutionRequest request) {
                super.report(request);
                reported.countDown();
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("release-unavailable", capability, value -> value,
                (parameters, execution) -> handlerCalls.incrementAndGet());
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 2,
                Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(reported.await(3, TimeUnit.SECONDS));
            assertEquals(1, handlerCalls.get());
            assertTrue(releaseCalls.get() > 0);
            assertFalse(releaseIdChanged.get());
            var attempt = store.findAttempt(delayed.get().context().attemptId());
            assertEquals(ExecutionAttemptState.GRANTED, attempt.state());
            assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
        } finally {
            worker.shutdown(Duration.ofMillis(100));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
        clock.advance(Duration.ofMillis(300));
        server.reconcileOpenRuns(null, 10);
        assertEquals(ExecutionAttemptState.REJECTED, store.findAttempt(delayed.get().context().attemptId()).state());
        assertFalse(store.findWorkItem(delayed.get().context().shardRunId()).unresolvedExecution());
    }

    @Test
    void testExpiredUnstartedGrantIsRecoveredWithoutConsumingExecutionBudget() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofMillis(300));
        HandlerCapability capability = new HandlerCapability("expired-grant-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "expired-grant", capability);
        JobKey key = new JobKey("billing", "expired-grant");
        server.createJob(key, "expired-grant", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        CountDownLatch releaseRejected = new CountDownLatch(1);
        AtomicInteger firstHandlerCalls = new AtomicInteger();
        AtomicReference<SchedulerError> releaseError = new AtomicReference<>();
        SchedulerClient delayed = new DelegatingClient(server) {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                List<ShardExecutionAssignment> result = super.claimShards(request);
                if (!result.isEmpty()) {
                    clock.advance(Duration.ofMillis(300));
                    try {
                        new CountDownLatch(1).await(600, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(interrupted);
                    }
                }
                return result;
            }

            @Override
            public void releaseNotStarted(String attemptId, String workerId, String requestId, String reason) {
                try {
                    super.releaseNotStarted(attemptId, workerId, requestId, reason);
                } catch (SchedulerException failure) {
                    releaseError.set(failure.getError());
                    releaseRejected.countDown();
                    throw failure;
                }
            }
        };
        HandlerBinding<String> firstBinding = new HandlerBinding<>("expired-grant", capability, value -> value,
                (parameters, execution) -> firstHandlerCalls.incrementAndGet());
        WindJobWorker first = new WindJobWorker(delayed, "billing", "worker-a", List.of(firstBinding), 1,
                Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            first.start();
            assertTrue(releaseRejected.await(10, TimeUnit.SECONDS));
        } finally {
            first.shutdown(Duration.ofMillis(100));
            assertTrue(first.awaitTermination(Duration.ofSeconds(5)));
        }
        assertEquals(SchedulerError.EXECUTION_EXPIRED, releaseError.get());
        assertEquals(0, firstHandlerCalls.get());
        server.reconcileOpenRuns(null, 10);
        var work = server.queryWorkItems(run.runId(), null, 1).getFirst();
        assertEquals(JobWorkItemState.READY, work.state());
        assertFalse(work.unresolvedExecution());
        assertEquals(ExecutionAttemptState.REJECTED, server.queryAttempts(work.workItemId(), 0, 10).getFirst().state());

        AtomicInteger secondHandlerCalls = new AtomicInteger();
        CountDownLatch reported = new CountDownLatch(1);
        SchedulerClient secondClient = new DelegatingClient(server) {
            @Override
            public void report(ReportExecutionRequest request) {
                super.report(request);
                reported.countDown();
            }
        };
        HandlerBinding<String> secondBinding = new HandlerBinding<>("expired-grant", capability, value -> value,
                (parameters, execution) -> secondHandlerCalls.incrementAndGet());
        WindJobWorker second = new WindJobWorker(secondClient, "billing", "worker-b", List.of(secondBinding), 1,
                Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            second.start();
            assertTrue(reported.await(10, TimeUnit.SECONDS));
            assertEquals(1, secondHandlerCalls.get());
            assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
            assertEquals(2, server.queryAttempts(work.workItemId(), 0, 10).size());
        } finally {
            second.shutdown(Duration.ofMillis(100));
            assertTrue(second.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    /** 归还已提交但响应丢失，原释放请求在短授权窗口内重放，不等到下次空闲轮询。 */
    @ParameterizedTest
    @ValueSource(ints = {25, 30_000})
    void testReleaseResponseLostReplaysSameReleaseBeforeStopping(int pollMillis) throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofMillis(300));
        HandlerCapability capability = new HandlerCapability("release-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "release", capability);
        JobKey key = new JobKey("billing", "release-replay");
        server.createJob(key, "release", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        AtomicReference<String> firstRequest = new AtomicReference<>();
        AtomicInteger releases = new AtomicInteger();
        AtomicInteger handlers = new AtomicInteger();
        CountDownLatch replayed = new CountDownLatch(1);
        CountDownLatch releaseResponse = new CountDownLatch(1);
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                List<ShardExecutionAssignment> result = super.claimShards(request);
                if (!result.isEmpty()) {
                    try {
                        new CountDownLatch(1).await(600, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(interrupted);
                    }
                }
                return result;
            }

            @Override
            public void releaseNotStarted(String attemptId, String workerId, String releaseRequestId, String reason) {
                super.releaseNotStarted(attemptId, workerId, releaseRequestId, reason);
                if (releases.incrementAndGet() == 1) {
                    firstRequest.set(releaseRequestId);
                    throw new SchedulerException(SchedulerError.UNAVAILABLE, "释放响应丢失");
                }
                assertEquals(firstRequest.get(), releaseRequestId);
                replayed.countDown();
                try {
                    releaseResponse.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("release", capability, value -> value,
                (parameters, execution) -> handlers.incrementAndGet());
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofMillis(pollMillis), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(replayed.await(10, TimeUnit.SECONDS));
            worker.shutdown(Duration.ofMillis(100));
        } finally {
            releaseResponse.countDown();
            worker.shutdown(Duration.ofMillis(100));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
        assertEquals(0, handlers.get());
        var work = server.queryWorkItems(run.runId(), null, 1).getFirst();
        assertEquals(JobWorkItemState.READY, work.state());
        assertFalse(work.unresolvedExecution());
        assertEquals(1, server.queryAttempts(work.workItemId(), 0, 10).size());
    }

    @Test
    void testUnknownStartOnShutdownIsNotReleasedOrExecuted() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        HandlerCapability capability = new HandlerCapability("start-unknown-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "start-unknown", capability);
        JobKey key = new JobKey("billing", "start-unknown");
        server.createJob(key, "start-unknown", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        CountDownLatch startSent = new CountDownLatch(1);
        AtomicInteger releases = new AtomicInteger();
        AtomicInteger decodes = new AtomicInteger();
        AtomicInteger handlers = new AtomicInteger();
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public LeaseRenewal startAttempt(String attemptId, String workerId, String startRequestId) {
                super.startAttempt(attemptId, workerId, startRequestId);
                startSent.countDown();
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "开始响应丢失");
            }

            @Override
            public void releaseNotStarted(String attemptId, String workerId, String releaseRequestId, String reason) {
                releases.incrementAndGet();
                super.releaseNotStarted(attemptId, workerId, releaseRequestId, reason);
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("start-unknown", capability, value -> {
            decodes.incrementAndGet();
            return value;
        }, (parameters, execution) -> handlers.incrementAndGet());
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofSeconds(5), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(startSent.await(10, TimeUnit.SECONDS));
        } finally {
            worker.shutdown(Duration.ZERO);
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
        assertEquals(0, decodes.get());
        assertEquals(0, handlers.get());
        assertEquals(0, releases.get());
        clock.advance(Duration.ofSeconds(10));
        server.reconcileOpenRuns(null, 10);
        assertEquals(JobWorkItemState.UNKNOWN, server.queryWorkItems(run.runId(), null, 1).getFirst().state());
    }

    @Test
    void testLateStartAcknowledgementCannotBeReleasedOrExecuted() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofMillis(300));
        HandlerCapability capability = new HandlerCapability("start-late-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "start-late", capability);
        JobKey key = new JobKey("billing", "start-late");
        server.createJob(key, "start-late", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        CountDownLatch startAccepted = new CountDownLatch(1);
        CountDownLatch deliverStart = new CountDownLatch(1);
        AtomicInteger releases = new AtomicInteger();
        AtomicInteger decodes = new AtomicInteger();
        AtomicInteger handlers = new AtomicInteger();
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public LeaseRenewal startAttempt(String attemptId, String workerId, String startRequestId) {
                LeaseRenewal result = super.startAttempt(attemptId, workerId, startRequestId);
                startAccepted.countDown();
                try {
                    deliverStart.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
                return result;
            }

            @Override
            public void releaseNotStarted(String attemptId, String workerId, String releaseRequestId, String reason) {
                releases.incrementAndGet();
                super.releaseNotStarted(attemptId, workerId, releaseRequestId, reason);
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("start-late", capability, value -> {
            decodes.incrementAndGet();
            return value;
        }, (parameters, execution) -> handlers.incrementAndGet());
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofSeconds(5), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(startAccepted.await(10, TimeUnit.SECONDS));
            assertFalse(new CountDownLatch(1).await(600, TimeUnit.MILLISECONDS));
        } finally {
            deliverStart.countDown();
            worker.shutdown(Duration.ofMillis(100));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
        assertEquals(0, decodes.get());
        assertEquals(0, handlers.get());
        assertEquals(0, releases.get());
        clock.advance(Duration.ofMillis(300));
        server.reconcileOpenRuns(null, 10);
        assertEquals(JobWorkItemState.UNKNOWN, server.queryWorkItems(run.runId(), null, 1).getFirst().state());
    }

    /** 开始许可已提交但响应丢失，即使空闲轮询间隔长于租约，也要在原租约内重放，解码和业务各执行一次。 */
    @ParameterizedTest
    @ValueSource(ints = {25, 30_000})
    void testLostStartResponseIsReplayedBeforeDecoderAndHandler(int pollMillis) throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        HandlerCapability capability = new HandlerCapability("start-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "start", capability);
        JobKey key = new JobKey("billing", "start-replay");
        server.createJob(key, "start", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        AtomicReference<String> requestId = new AtomicReference<>();
        AtomicInteger starts = new AtomicInteger();
        AtomicInteger decodes = new AtomicInteger();
        AtomicInteger handlerCalls = new AtomicInteger();
        CountDownLatch reported = new CountDownLatch(1);
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public LeaseRenewal startAttempt(String attemptId, String workerId, String startRequestId) {
                LeaseRenewal result = server.startAttempt(attemptId, workerId, startRequestId);
                if (starts.incrementAndGet() == 1) {
                    requestId.set(startRequestId);
                    throw new SchedulerException(SchedulerError.UNAVAILABLE, "开始响应丢失");
                }
                assertEquals(requestId.get(), startRequestId);
                return result;
            }

            @Override
            public void report(ReportExecutionRequest request) {
                super.report(request);
                reported.countDown();
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("start", capability, value -> {
            decodes.incrementAndGet();
            return value;
        }, (parameters, execution) -> handlerCalls.incrementAndGet());
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofMillis(pollMillis), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(reported.await(10, TimeUnit.SECONDS), "原开始许可应在租约窗口内重放并完成业务");
            assertTrue(starts.get() >= 2);
            assertEquals(1, decodes.get());
            assertEquals(1, handlerCalls.get());
            assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
        } finally {
            worker.shutdown(Duration.ofMillis(100));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    @Test
    void testLateClaimIsReleasedBeforeDecoderAndHandler() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofMillis(300));
        HandlerCapability capability = new HandlerCapability("late-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "late", capability);
        JobKey key = new JobKey("billing", "late-claim");
        server.createJob(key, "late", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        AtomicInteger decodes = new AtomicInteger();
        AtomicInteger handlers = new AtomicInteger();
        CountDownLatch released = new CountDownLatch(1);
        CountDownLatch releaseResponse = new CountDownLatch(1);
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                List<ShardExecutionAssignment> result = super.claimShards(request);
                if (!result.isEmpty()) {
                    try {
                        new CountDownLatch(1).await(600, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(interrupted);
                    }
                }
                return result;
            }

            @Override
            public void releaseNotStarted(String attemptId, String workerId, String releaseRequestId, String reason) {
                super.releaseNotStarted(attemptId, workerId, releaseRequestId, reason);
                released.countDown();
                try {
                    releaseResponse.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("late", capability, value -> {
            decodes.incrementAndGet();
            return value;
        }, (parameters, execution) -> handlers.incrementAndGet());
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofSeconds(10), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(released.await(10, TimeUnit.SECONDS));
            worker.shutdown(Duration.ofMillis(100));
        } finally {
            releaseResponse.countDown();
            worker.shutdown(Duration.ofMillis(100));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
        assertEquals(0, decodes.get());
        assertEquals(0, handlers.get());
        var work = server.queryWorkItems(run.runId(), null, 1).getFirst();
        assertEquals(JobWorkItemState.READY, work.state());
        assertFalse(work.unresolvedExecution());
    }

    @Test
    void testShutdownDuringClaimReleasesUnstartedGrant() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        HandlerCapability capability = new HandlerCapability("shutdown-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "shutdown", capability);
        JobKey key = new JobKey("billing", "shutdown-claim");
        server.createJob(key, "shutdown", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        CountDownLatch claimed = new CountDownLatch(1);
        CountDownLatch deliver = new CountDownLatch(1);
        AtomicInteger handlerCalls = new AtomicInteger();
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                List<ShardExecutionAssignment> result = super.claimShards(request);
                if (!result.isEmpty()) {
                    claimed.countDown();
                    try {
                        deliver.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(interrupted);
                    }
                }
                return result;
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("shutdown", capability, value -> value,
                (parameters, execution) -> handlerCalls.incrementAndGet());
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(claimed.await(10, TimeUnit.SECONDS));
            worker.shutdown(Duration.ofMillis(100));
        } finally {
            deliver.countDown();
            worker.shutdown(Duration.ofMillis(100));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
        assertEquals(0, handlerCalls.get());
        var work = server.queryWorkItems(run.runId(), null, 1).getFirst();
        assertEquals(JobWorkItemState.READY, work.state());
        assertFalse(work.unresolvedExecution());
    }

    @Test
    void testLostRenewalResponseCannotRestartCompletedAttempt() throws Exception {
        verifyUnconfirmedRenewalDoesNotRestart(false);
    }

    @Test
    void testLateRenewalResponseCannotRestartCompletedAttempt() throws Exception {
        verifyUnconfirmedRenewalDoesNotRestart(true);
    }

    private void verifyUnconfirmedRenewalDoesNotRestart(boolean lateResponse) throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(1));
        HandlerCapability capability = new HandlerCapability("renew-unknown-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "renew-unknown", capability);
        JobKey key = new JobKey("billing", "renew-unknown");
        server.createJob(key, "renew-unknown", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        server.triggerJob(key, "trigger", null);
        AtomicReference<ShardExecutionAssignment> original = new AtomicReference<>();
        AtomicBoolean inject = new AtomicBoolean();
        AtomicBoolean injected = new AtomicBoolean();
        CountDownLatch renewalSent = new CountDownLatch(1);
        CountDownLatch releaseRenewal = new CountDownLatch(1);
        CountDownLatch afterFinish = new CountDownLatch(1);
        CountDownLatch delivered = new CountDownLatch(1);
        CountDownLatch nextPoll = new CountDownLatch(1);
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                if (inject.compareAndSet(true, false)) {
                    ShardExecutionAssignment first = original.get();
                    LeaseRenewal renewed = server.renew(first.context().attemptId(), "worker");
                    injected.set(true);
                    delivered.countDown();
                    return List.of(new ShardExecutionAssignment(first.context(), first.handlerKey(), first.parameters(),
                            renewed.leaseExpiresAt(), first.deadlineAt(), renewed.storeTime(), first.handlerCapability()));
                }
                if (injected.get()) {
                    nextPoll.countDown();
                } else if (original.get() != null && renewalSent.getCount() == 0) {
                    afterFinish.countDown();
                }
                List<ShardExecutionAssignment> found = super.claimShards(request);
                if (!found.isEmpty()) {
                    original.compareAndSet(null, found.getFirst());
                }
                return found;
            }

            @Override
            public LeaseRenewal renew(String attemptId, String workerId) {
                clock.advance(Duration.ofMillis(500));
                LeaseRenewal renewed = super.renew(attemptId, workerId);
                renewalSent.countDown();
                if (!lateResponse) {
                    throw new SchedulerException(SchedulerError.UNAVAILABLE, "续租响应丢失");
                }
                try {
                    releaseRenewal.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
                return renewed;
            }
        };
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        HandlerBinding<String> binding = new HandlerBinding<>("renew-unknown", capability, value -> value, (parameters, execution) -> {
            calls.incrementAndGet();
            entered.countDown();
            while (!finish.await(20, TimeUnit.MILLISECONDS)) {
                execution.checkActive();
            }
        });
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofMillis(20), Duration.ofMillis(50), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            assertTrue(renewalSent.await(10, TimeUnit.SECONDS));
            assertFalse(new CountDownLatch(1).await(1200, TimeUnit.MILLISECONDS));
            finish.countDown();
            assertTrue(afterFinish.await(10, TimeUnit.SECONDS));
            inject.set(true);
            assertTrue(delivered.await(10, TimeUnit.SECONDS));
            assertTrue(nextPoll.await(10, TimeUnit.SECONDS));
            assertEquals(1, calls.get());
        } finally {
            finish.countDown();
            releaseRenewal.countDown();
            worker.shutdown(Duration.ofMillis(100));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(10)));
        }
    }

    @Test
    void testCompletedAttemptCannotRestartAfterItsLeaseWasRenewed() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(1));
        HandlerCapability capability = new HandlerCapability("finished-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "finished", capability);
        JobKey key = new JobKey("billing", "finished-attempt");
        server.createJob(key, "finished", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        server.triggerJob(key, "trigger", null);
        AtomicReference<ShardExecutionAssignment> original = new AtomicReference<>();
        AtomicBoolean inject = new AtomicBoolean();
        AtomicBoolean failedReport = new AtomicBoolean();
        AtomicBoolean injected = new AtomicBoolean();
        CountDownLatch renewals = new CountDownLatch(25);
        CountDownLatch afterFinish = new CountDownLatch(1);
        CountDownLatch delivered = new CountDownLatch(1);
        CountDownLatch nextPoll = new CountDownLatch(1);
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                if (inject.compareAndSet(true, false)) {
                    ShardExecutionAssignment first = original.get();
                    LeaseRenewal renewed = server.renew(first.context().attemptId(), "worker");
                    injected.set(true);
                    delivered.countDown();
                    return List.of(new ShardExecutionAssignment(first.context(), first.handlerKey(), first.parameters(),
                            renewed.leaseExpiresAt(), first.deadlineAt(), renewed.storeTime(), first.handlerCapability()));
                }
                if (injected.get()) {
                    nextPoll.countDown();
                } else if (failedReport.get()) {
                    afterFinish.countDown();
                }
                List<ShardExecutionAssignment> found = super.claimShards(request);
                if (!found.isEmpty()) {
                    original.compareAndSet(null, found.getFirst());
                }
                return found;
            }

            @Override
            public LeaseRenewal renew(String attemptId, String workerId) {
                LeaseRenewal renewed = super.renew(attemptId, workerId);
                renewals.countDown();
                return renewed;
            }

            @Override
            public void report(ReportExecutionRequest request) {
                failedReport.set(true);
                throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "拒绝测试回报");
            }
        };
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        HandlerBinding<String> binding = new HandlerBinding<>("finished", capability, value -> value, (parameters, execution) -> {
            calls.incrementAndGet();
            entered.countDown();
            finish.await(10, TimeUnit.SECONDS);
        });
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofMillis(20), Duration.ofMillis(50), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            assertTrue(renewals.await(10, TimeUnit.SECONDS));
            finish.countDown();
            assertTrue(afterFinish.await(10, TimeUnit.SECONDS));
            inject.set(true);
            assertTrue(delivered.await(10, TimeUnit.SECONDS));
            assertTrue(nextPoll.await(10, TimeUnit.SECONDS));
            assertEquals(1, calls.get());
        } finally {
            finish.countDown();
            worker.shutdown(Duration.ofMillis(100));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(10)));
        }
    }

    @Test
    void testShutdownDoesNotStartReportRetryAfterGraceDeadline() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        HandlerCapability capability = new HandlerCapability("grace-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "grace", capability);
        JobKey key = new JobKey("billing", "grace");
        server.createJob(key, "grace", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        CountDownLatch firstReport = new CountDownLatch(1);
        CountDownLatch releaseRetry = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public void report(ReportExecutionRequest request) {
                if (attempts.incrementAndGet() == 1) {
                    firstReport.countDown();
                } else {
                    try {
                        releaseRetry.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "不可用");
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("grace", capability, value -> value, (parameters, execution) -> { });
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofSeconds(5), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(firstReport.await(10, TimeUnit.SECONDS));
            worker.shutdown(Duration.ofMillis(100));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(2)));
            assertEquals(1, attempts.get());
            assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
        } finally {
            releaseRetry.countDown();
            worker.shutdown(Duration.ZERO);
            worker.awaitTermination(Duration.ofSeconds(6));
        }
    }

    @Test
    void testClaimResponseLostReplaysSameRequestAndExecutesOnce() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        HandlerCapability capability = new HandlerCapability("claim-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "claim", capability);
        JobKey key = new JobKey("billing", "claim-lost");
        server.createJob(key, "claim", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        CountDownLatch reported = new CountDownLatch(1);
        AtomicReference<String> firstRequest = new AtomicReference<>();
        AtomicReference<String> replayRequest = new AtomicReference<>();
        AtomicInteger claimCalls = new AtomicInteger();
        AtomicInteger handlerCalls = new AtomicInteger();
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                List<ShardExecutionAssignment> result = super.claimShards(request);
                if (claimCalls.incrementAndGet() == 1) {
                    firstRequest.set(request.requestId());
                    throw new SchedulerException(SchedulerError.UNAVAILABLE, "响应丢失");
                }
                replayRequest.compareAndSet(null, request.requestId());
                return result;
            }
            @Override
            public void report(ReportExecutionRequest request) {
                super.report(request);
                reported.countDown();
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("claim", capability, value -> value,
                (parameters, execution) -> handlerCalls.incrementAndGet());
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(reported.await(10, TimeUnit.SECONDS));
            assertEquals(firstRequest.get(), replayRequest.get());
            assertEquals(1, handlerCalls.get());
            assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
            var work = server.queryWorkItems(run.runId(), null, 1).getFirst();
            assertEquals(1, server.queryAttempts(work.workItemId(), 0, 10).size());
        } finally {
            worker.shutdown(Duration.ofMillis(100));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    @Test
    void testAcceptedReportResponseLostIsReplayedWithoutReexecution() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        HandlerCapability capability = new HandlerCapability("report-replay-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "report-replay", capability);
        JobKey key = new JobKey("billing", "report-replay");
        server.createJob(key, "report-replay", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        CountDownLatch confirmed = new CountDownLatch(1);
        AtomicInteger reports = new AtomicInteger();
        AtomicInteger calls = new AtomicInteger();
        AtomicReference<ReportExecutionRequest> firstReport = new AtomicReference<>();
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public void report(ReportExecutionRequest request) {
                super.report(request);
                if (reports.incrementAndGet() == 1) {
                    firstReport.set(request);
                    throw new SchedulerException(SchedulerError.UNAVAILABLE, "响应丢失");
                }
                assertEquals(firstReport.get(), request);
                confirmed.countDown();
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("report-replay", capability, value -> value,
                (parameters, execution) -> calls.incrementAndGet());
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(confirmed.await(10, TimeUnit.SECONDS));
            assertEquals(1, calls.get());
            assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
        } finally {
            worker.shutdown(Duration.ofMillis(100));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    @Test
    void testRenewalFailureIsNotReportedAsBusinessFailure() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        HandlerCapability capability = new HandlerCapability("control-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "control", capability);
        JobKey key = new JobKey("billing", "control-failure");
        server.createJob(key, "control", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        CountDownLatch controlFailed = new CountDownLatch(1);
        AtomicInteger reports = new AtomicInteger();
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public LeaseRenewal renew(String attemptId, String workerId) {
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "续租不可用");
            }
            @Override
            public void report(ReportExecutionRequest request) {
                reports.incrementAndGet();
                super.report(request);
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("control", capability, value -> value, (parameters, execution) -> {
            try {
                while (true) {
                    execution.checkActive();
                    new CountDownLatch(1).await(20, TimeUnit.MILLISECONDS);
                }
            } catch (SchedulerException control) {
                controlFailed.countDown();
                throw control;
            }
        });
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofMillis(25), Duration.ofMillis(30), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(controlFailed.await(10, TimeUnit.SECONDS));
        } finally {
            worker.shutdown(Duration.ofMillis(100));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
        assertEquals(0, reports.get());
        clock.advance(Duration.ofSeconds(10));
        server.reconcileOpenRuns(null, 10);
        assertEquals(JobWorkItemState.UNKNOWN, server.queryWorkItems(run.runId(), null, 1).getFirst().state());
    }

    @Test
    void testOnePollFillsAvailableWorkerCapacity() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        HandlerCapability capability = new HandlerCapability("capacity-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "capacity", capability);
        JobKey key = new JobKey("billing", "capacity");
        server.createJob(key, "capacity", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED, new Sharding(2, Map.of()));
        server.triggerJob(key, "trigger", null);
        CountDownLatch started = new CountDownLatch(2);
        CountDownLatch finish = new CountDownLatch(1);
        HandlerBinding<String> binding = new HandlerBinding<>("capacity", capability, value -> value, (parameters, execution) -> {
            started.countDown();
            finish.await(10, TimeUnit.SECONDS);
        });
        WindJobWorker worker = new WindJobWorker(server, "billing", "worker", List.of(binding), 2,
                Duration.ofSeconds(10), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(started.await(3, TimeUnit.SECONDS));
        } finally {
            finish.countDown();
            worker.shutdown(Duration.ofSeconds(1));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    @Test
    void testShutdownPreservesAcceptedReportWhenResponseWasLost() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        HandlerCapability capability = new HandlerCapability("report-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "report", capability);
        JobKey key = new JobKey("billing", "report-accepted");
        server.createJob(key, "report", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        CountDownLatch attempted = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public void report(ReportExecutionRequest request) {
                super.report(request);
                attempted.countDown();
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "响应丢失");
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("report", capability, value -> value,
                (parameters, execution) -> calls.incrementAndGet());
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofSeconds(5), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(attempted.await(10, TimeUnit.SECONDS));
        } finally {
            worker.shutdown(Duration.ofMillis(100));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
        assertEquals(1, calls.get());
        assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
    }

    @Test
    void testShutdownLeavesUnacceptedReportForUnknownRecovery() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        HandlerCapability capability = new HandlerCapability("unavailable-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "unavailable", capability);
        JobKey key = new JobKey("billing", "report-unavailable");
        server.createJob(key, "unavailable", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        CountDownLatch attempted = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public void report(ReportExecutionRequest request) {
                attempted.countDown();
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "服务不可用");
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("unavailable", capability, value -> value,
                (parameters, execution) -> calls.incrementAndGet());
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofSeconds(5), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(attempted.await(10, TimeUnit.SECONDS));
        } finally {
            worker.shutdown(Duration.ofMillis(100));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
        assertEquals(1, calls.get());
        assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
        clock.advance(Duration.ofSeconds(10));
        server.reconcileOpenRuns(null, 10);
        assertEquals(JobWorkItemState.UNKNOWN, server.queryWorkItems(run.runId(), null, 1).getFirst().state());
    }

    @Test
    void testShutdownDoesNotClaimRunningHandlerHasExited() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        HandlerCapability capability = new HandlerCapability("active-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "active", capability);
        JobKey key = new JobKey("billing", "running");
        server.createJob(key, "active", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        HandlerBinding<String> binding = new HandlerBinding<>("active", capability, value -> value, (parameters, execution) -> {
            started.countDown();
            finish.await(10, TimeUnit.SECONDS);
        });
        WindJobWorker worker = new WindJobWorker(server, "billing", "worker", List.of(binding), 1,
                Duration.ofMillis(20), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(started.await(10, TimeUnit.SECONDS));
            worker.shutdown(Duration.ofMillis(100));
            assertFalse(worker.awaitTermination(Duration.ofMillis(200)));
            assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
        } finally {
            finish.countDown();
            worker.shutdown(Duration.ofSeconds(1));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    @Test
    void testDecoderCannotStartHandlerAfterLocalAuthorizationExpires() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofMillis(300));
        HandlerCapability capability = new HandlerCapability("decode-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "decode", capability);
        JobKey key = new JobKey("billing", "decode-delay");
        server.createJob(key, "decode", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        CountDownLatch decoded = new CountDownLatch(1);
        AtomicInteger handlerCalls = new AtomicInteger();
        AtomicInteger reports = new AtomicInteger();
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public void report(ReportExecutionRequest request) {
                reports.incrementAndGet();
                super.report(request);
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("decode", capability, value -> {
            try {
                new CountDownLatch(1).await(600, TimeUnit.MILLISECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            }
            decoded.countDown();
            return value;
        }, (parameters, execution) -> handlerCalls.incrementAndGet());
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofMillis(25), Duration.ofSeconds(5), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(decoded.await(10, TimeUnit.SECONDS));
        } finally {
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
        assertEquals(0, handlerCalls.get());
        assertEquals(0, reports.get());
        assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
    }

    @Test
    void testDuplicateAttemptIsNotStartedAgainAfterOriginalLocalLease() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(1));
        HandlerCapability capability = new HandlerCapability("duplicate-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "duplicate", capability);
        JobKey key = new JobKey("billing", "duplicate-attempt");
        server.createJob(key, "duplicate", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        server.triggerJob(key, "trigger", null);
        AtomicReference<ShardExecutionAssignment> original = new AtomicReference<>();
        AtomicBoolean injectDuplicate = new AtomicBoolean();
        AtomicBoolean duplicateReturned = new AtomicBoolean();
        CountDownLatch renewals = new CountDownLatch(25);
        CountDownLatch delivered = new CountDownLatch(1);
        CountDownLatch nextPoll = new CountDownLatch(1);
        SchedulerClient client = new DelegatingClient(server) {
            @Override
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
                if (injectDuplicate.compareAndSet(true, false)) {
                    ShardExecutionAssignment first = original.get();
                    LeaseRenewal renewed = server.renew(first.context().attemptId(), "worker");
                    duplicateReturned.set(true);
                    delivered.countDown();
                    return List.of(new ShardExecutionAssignment(first.context(), first.handlerKey(), first.parameters(),
                            renewed.leaseExpiresAt(), first.deadlineAt(), renewed.storeTime(), first.handlerCapability()));
                }
                if (duplicateReturned.get()) {
                    nextPoll.countDown();
                }
                List<ShardExecutionAssignment> found = super.claimShards(request);
                if (!found.isEmpty()) {
                    original.compareAndSet(null, found.getFirst());
                }
                return found;
            }

            @Override
            public LeaseRenewal renew(String attemptId, String workerId) {
                LeaseRenewal renewed = super.renew(attemptId, workerId);
                renewals.countDown();
                return renewed;
            }
        };
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        HandlerBinding<String> binding = new HandlerBinding<>("duplicate", capability, value -> value, (parameters, execution) -> {
            calls.incrementAndGet();
            entered.countDown();
            finish.await(10, TimeUnit.SECONDS);
        });
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 2,
                Duration.ofMillis(20), Duration.ofMillis(50), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            assertTrue(renewals.await(10, TimeUnit.SECONDS));
            injectDuplicate.set(true);
            assertTrue(delivered.await(10, TimeUnit.SECONDS));
            assertTrue(nextPoll.await(10, TimeUnit.SECONDS));
            assertEquals(1, calls.get());
        } finally {
            finish.countDown();
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(10)));
        }
    }

    @Test
    void testWorkerClaimsAndExecutesEveryShard() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        HandlerCapability capability = new HandlerCapability("scan-v1", RecoveryMode.NONE);
        server.declareHandler("billing", "scan", capability);
        JobKey key = new JobKey("billing", "worker-test");
        server.createJob(key, "scan", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED, new Sharding(2, Map.of()));
        var run = server.triggerJob(key, "trigger", null);
        jdbc.execute("CREATE TABLE worker_business (id INTEGER PRIMARY KEY, processed INTEGER NOT NULL)");
        for (int i = 0; i < 4; i++) {
            jdbc.update("INSERT INTO worker_business VALUES (?, 0)", i);
        }
        CountDownLatch reported = new CountDownLatch(2);
        SchedulerClient client = new SchedulerClient() {
            @Override
            public void reportWorkerStatus(WorkerStatus status) {
                server.reportWorkerStatus(status);
            }

            public void declareHandler(String application, String handlerKey, HandlerCapability value) {
                server.declareHandler(application, handlerKey, value);
            }
            public List<ExecutionAssignment> claim(ClaimWorkRequest request) { return server.claim(request); }
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) { return server.claimShards(request); }
            public LeaseRenewal renew(String attemptId, String workerId) { return server.renew(attemptId, workerId); }
            public LeaseRenewal startAttempt(String attemptId, String workerId, String requestId) { return server.startAttempt(attemptId, workerId, requestId); }
            public void releaseNotStarted(String attemptId, String workerId, String requestId, String reason) { server.releaseNotStarted(attemptId, workerId, requestId, reason); }
            public void report(ReportExecutionRequest request) {
                server.report(request);
                reported.countDown();
            }
        };
        HandlerBinding<String> binding = new HandlerBinding<>("scan", capability, value -> value, (parameters, execution) -> {
            assertEquals("input", parameters);
            var context = execution.context();
            jdbc.update("UPDATE worker_business SET processed = processed + 1 WHERE MOD(id, ?) = ?",
                    context.shardCount(), context.shardIndex());
        });
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 2,
                Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(reported.await(10, TimeUnit.SECONDS));
            assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM worker_business WHERE processed <> 1", Integer.class));
        } finally {
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
        }
    }

    private static class DelegatingClient implements SchedulerClient {

        protected final WindJobServer server;

        private DelegatingClient(WindJobServer server) {
            this.server = server;
        }

        @Override
        public void declareHandler(String application, String handlerKey, HandlerCapability capability) {
            server.declareHandler(application, handlerKey, capability);
        }

        @Override
        public void reportWorkerStatus(WorkerStatus status) {
            server.reportWorkerStatus(status);
        }

        @Override
        public List<ExecutionAssignment> claim(ClaimWorkRequest request) {
            return server.claim(request);
        }

        @Override
        public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
            return server.claimShards(request);
        }

        @Override
        public LeaseRenewal renew(String attemptId, String workerId) {
            return server.renew(attemptId, workerId);
        }

        @Override
        public LeaseRenewal startAttempt(String attemptId, String workerId, String requestId) {
            return server.startAttempt(attemptId, workerId, requestId);
        }

        @Override
        public void releaseNotStarted(String attemptId, String workerId, String requestId, String reason) {
            server.releaseNotStarted(attemptId, workerId, requestId, reason);
        }

        @Override
        public void report(ReportExecutionRequest request) {
            server.report(request);
        }
    }
}
