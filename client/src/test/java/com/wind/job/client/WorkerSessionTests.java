package com.wind.job.client;

import com.wind.job.core.WindJobHandler;
import com.wind.job.core.WindJobShard;
import com.wind.job.core.enums.AttemptStatus;
import com.wind.job.core.protocol.ShardAttemptDirective;
import com.wind.job.core.protocol.ShardAttemptId;
import com.wind.job.core.protocol.ShardExecutionTask;
import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.core.protocol.WorkerCompleteRequest;
import com.wind.job.core.protocol.WorkerHeartbeatRequest;
import com.wind.job.core.protocol.WorkerHeartbeatResponse;
import com.wind.job.core.protocol.WorkerPollRequest;
import com.wind.job.core.protocol.WorkerPollResponse;
import com.wind.job.core.protocol.WorkerRegisterRequest;
import com.wind.job.core.protocol.WorkerRegisterResponse;
import com.wind.job.core.protocol.enums.AttemptDirective;
import com.wind.job.core.protocol.enums.ProtocolErrorCode;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 只替换传输边界，通过实际收发的协议及业务执行线程验证会话和停机行为。
 */
class WorkerSessionTests {

    private static final long HEARTBEAT_MILLIS = 50;

    @Test
    void testRegistrationContractFailuresAreSynchronous() {
        for (ProtocolErrorCode code : List.of(ProtocolErrorCode.INVALID_ARGUMENT, ProtocolErrorCode.UNAUTHORIZED)) {
            Transport transport = new Transport() {
                @Override
                public WorkerRegisterResponse register(WorkerRegisterRequest request) {
                    throw new WindProtocolException(code, "拒绝注册");
                }
            };
            try (WindJobWorker worker = builder(transport, context -> { }).build()) {
                WindProtocolException error = assertThrows(WindProtocolException.class, worker::start);
                assertEquals(code, error.getProtocolErrorCode());
            }
        }
    }

    @Test
    void testBusyRegistrationDefersPollAndHeartbeatSequenceResetsOnRecovery() throws Exception {
        AtomicInteger registrations = new AtomicInteger();
        BlockingQueue<Long> sequences = new LinkedBlockingQueue<>();
        CompletableFuture<Integer> firstPoll = new CompletableFuture<>();
        CompletableFuture<Boolean> virtual = new CompletableFuture<>();
        Transport transport = new Transport() {
            @Override
            public WorkerRegisterResponse register(WorkerRegisterRequest request) {
                if (registrations.incrementAndGet() == 1) {
                    throw new WindProtocolException(ProtocolErrorCode.SERVER_BUSY, "服务繁忙");
                }
                return super.register(request);
            }

            @Override
            public WorkerPollResponse poll(WorkerPollRequest request) throws InterruptedException {
                firstPoll.complete(registrations.get());
                return super.poll(request);
            }

            @Override
            public WorkerHeartbeatResponse heartbeat(WorkerHeartbeatRequest request) throws InterruptedException {
                sequences.add(request.sequence());
                if (registrations.get() == 2 && request.sequence() == 2) {
                    throw new WindProtocolException(ProtocolErrorCode.WORKER_UNREGISTERED, "节点已过期");
                }
                return super.heartbeat(request);
            }
        };
        transport.tasks.add(List.of(task(0)));
        try (WindJobWorker worker = builder(transport, context -> virtual.complete(Thread.currentThread().isVirtual())).build()) {
            worker.start();
            assertTrue(firstPoll.get(3, TimeUnit.SECONDS) >= 2);
            assertTrue(virtual.get(3, TimeUnit.SECONDS));
            assertEquals(1L, sequences.poll(3, TimeUnit.SECONDS));
            assertEquals(2L, sequences.poll(3, TimeUnit.SECONDS));
            assertEquals(1L, sequences.poll(3, TimeUnit.SECONDS));
            assertEquals(3, registrations.get());
        }
    }

    @Test
    void testPollUnregisteredRebuildsSessionBeforeNextPoll() throws Exception {
        AtomicInteger registrations = new AtomicInteger();
        Transport transport = new Transport() {
            @Override
            public WorkerRegisterResponse register(WorkerRegisterRequest request) {
                registrations.incrementAndGet();
                return super.register(request);
            }

            @Override
            public WorkerPollResponse poll(WorkerPollRequest request) throws InterruptedException {
                if (registrations.get() == 1) {
                    throw new WindProtocolException(ProtocolErrorCode.WORKER_UNREGISTERED, "重新注册");
                }
                return super.poll(request);
            }
        };
        CompletableFuture<Boolean> virtual = new CompletableFuture<>();
        transport.tasks.add(List.of(task(0)));
        try (WindJobWorker worker = builder(transport, context -> virtual.complete(Thread.currentThread().isVirtual()))
                .virtualThreads(false).build()) {
            worker.start();
            assertFalse(virtual.get(3, TimeUnit.SECONDS));
            assertEquals(2, registrations.get());
        }
    }

    /**
     * 指令顺序与请求相反，只取消第一个分片。重复指令不得推迟兜底中断或误伤第二个分片。
     */
    @Test
    void testReorderedDirectivesRespectGraceAndExternalExecutorOwnership() throws Exception {
        CountDownLatch started = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        AtomicLong signalled = new AtomicLong();
        CompletableFuture<Long> interrupted = new CompletableFuture<>();
        Transport transport = new Transport() {
            @Override
            public WorkerHeartbeatResponse heartbeat(WorkerHeartbeatRequest request) throws InterruptedException {
                if (started.getCount() != 0 || request.running().size() != 2) {
                    return super.heartbeat(request);
                }
                signalled.compareAndSet(0, System.nanoTime());
                return new WorkerHeartbeatResponse(request.running().reversed().stream()
                        .map(attemptId -> new ShardAttemptDirective(attemptId,
                                attemptId.shardIndex() == 0 ? AttemptDirective.CANCEL : AttemptDirective.CONTINUE)).toList());
            }
        };
        Handler handler = context -> {
            started.countDown();
            if (context.getShard().index() == 0) {
                try {
                    Thread.sleep(Duration.ofMinutes(1));
                } catch (InterruptedException ex) {
                    interrupted.complete(System.nanoTime() - signalled.get());
                    Thread.currentThread().interrupt();
                }
            } else {
                release.await(3, TimeUnit.SECONDS);
            }
        };
        transport.tasks.add(List.of(task(0), task(1)));
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            try (WindJobWorker worker = builder(transport, handler).capacity(2).executor(executor).build()) {
                worker.start();
                try {
                    assertTrue(interrupted.get(3, TimeUnit.SECONDS) >= TimeUnit.MILLISECONDS.toNanos(HEARTBEAT_MILLIS));
                    WorkerCompleteRequest first = transport.completed.poll(3, TimeUnit.SECONDS);
                    assertEquals(0, first.attemptId().shardIndex());
                    assertEquals(AttemptStatus.CANCELLED, first.status());
                } finally {
                    release.countDown();
                }
                assertEquals(AttemptStatus.SUCCEEDED, transport.completed.poll(3, TimeUnit.SECONDS).status());
            }
            assertFalse(executor.isShutdown());
            assertFalse(executor.submit(() -> Thread.currentThread().isInterrupted()).get(1, TimeUnit.SECONDS));
        }
    }

    @Test
    void testCompletionWaitsForOwnIncrementalLogsBeforeSendingTail() throws Exception {
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch returning = new CountDownLatch(1);
        Transport transport = new Transport() {
            @Override
            public WorkerHeartbeatResponse heartbeat(WorkerHeartbeatRequest request) throws InterruptedException {
                if (!request.logs().isEmpty()) {
                    received.countDown();
                    release.await();
                }
                return super.heartbeat(request);
            }
        };
        transport.tasks.add(List.of(task(0)));
        Handler handler = context -> {
            LoggerFactory.getLogger(WorkerSessionTests.class).warn("首批日志");
            received.await(2, TimeUnit.SECONDS);
            LoggerFactory.getLogger(WorkerSessionTests.class).warn("尾批日志");
            returning.countDown();
        };
        try (WindJobWorker worker = builder(transport, handler).build()) {
            worker.start();
            try {
                assertTrue(received.await(2, TimeUnit.SECONDS));
                assertTrue(returning.await(1, TimeUnit.SECONDS));
                assertNull(transport.completed.poll(150, TimeUnit.MILLISECONDS));
            } finally {
                release.countDown();
            }
            WorkerCompleteRequest result = transport.completed.poll(1, TimeUnit.SECONDS);
            assertEquals(AttemptStatus.SUCCEEDED, result.status());
            assertEquals(List.of("尾批日志"), result.logs());
        }
    }

    @Test
    void testUnrelatedStalledHeartbeatDoesNotDelayNewLeaseCompletion() throws Exception {
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Transport transport = new Transport() {
            @Override
            public WorkerHeartbeatResponse heartbeat(WorkerHeartbeatRequest request) throws InterruptedException {
                received.countDown();
                release.await();
                return super.heartbeat(request);
            }
        };
        try (WindJobWorker worker = builder(transport, context -> {
            throw new AssertionError("立即上报");
        }).build()) {
            worker.start();
            try {
                assertTrue(received.await(2, TimeUnit.SECONDS));
                transport.tasks.add(List.of(task(0)));
                WorkerCompleteRequest result = transport.completed.poll(1, TimeUnit.SECONDS);
                assertTrue(result != null && result.status() == AttemptStatus.FAILED);
                assertFalse(result.retryable());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void testStopTransfersReportRetryOffExternalExecutor() throws Exception {
        CountDownLatch first = new CountDownLatch(1);
        CountDownLatch disconnected = new CountDownLatch(1);
        AtomicInteger lateReports = new AtomicInteger();
        Transport transport = new Transport() {
            @Override
            public boolean complete(WorkerCompleteRequest request) {
                if (disconnected.getCount() == 0) {
                    lateReports.incrementAndGet();
                    return false;
                }
                if (first.getCount() > 0) {
                    first.countDown();
                    try {
                        disconnected.await(3, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    throw new WindProtocolException(ProtocolErrorCode.UNAVAILABLE, "原请求在停机时断开");
                }
                return super.complete(request);
            }

            @Override
            public void close() {
                disconnected.countDown();
            }
        };
        transport.tasks.add(List.of(task(0)));
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            try (WindJobWorker worker = builder(transport, context -> { }).executor(executor)
                    .shutdownAwaitTimeout(Duration.ZERO).build()) {
                worker.start();
                assertTrue(first.await(2, TimeUnit.SECONDS));
            }
            assertTrue(executor.submit(() -> true).get(1, TimeUnit.SECONDS));
            assertEquals(0, lateReports.get());
            assertEquals(AttemptStatus.SUCCEEDED, transport.completed.element().status());
        }
    }

    @Test
    void testStalledHeartbeatCannotPreventLocalFencing() throws Exception {
        CountDownLatch stalled = new CountDownLatch(1);
        Transport transport = new Transport() {
            @Override
            public WorkerRegisterResponse register(WorkerRegisterRequest request) {
                return new WorkerRegisterResponse(HEARTBEAT_MILLIS, 300);
            }

            @Override
            public WorkerHeartbeatResponse heartbeat(WorkerHeartbeatRequest request) throws InterruptedException {
                stalled.await();
                return super.heartbeat(request);
            }
        };
        CompletableFuture<Boolean> stopped = new CompletableFuture<>();
        Handler handler = context -> {
            try {
                Thread.sleep(Duration.ofMinutes(1));
            } catch (InterruptedException ex) {
                stopped.complete(context.isStopRequested());
            }
        };
        transport.tasks.add(List.of(task(0)));
        try (WindJobWorker worker = builder(transport, handler).build()) {
            worker.start();
            assertTrue(stopped.get(3, TimeUnit.SECONDS));
        } finally {
            stalled.countDown();
        }
        assertTrue(transport.completed.isEmpty());
    }

    @Test
    void testBackgroundReRegistrationSurvivesRateLimitAndTransientExceptionAndCapturesStackTraces() throws Exception {
        AtomicInteger registerCalls = new AtomicInteger();
        CountDownLatch unregisteredTriggered = new CountDownLatch(1);
        Transport transport = new Transport() {
            @Override
            public WorkerRegisterResponse register(WorkerRegisterRequest request) {
                int call = registerCalls.incrementAndGet();
                if (call == 2) {
                    throw new WindProtocolException(ProtocolErrorCode.UNAVAILABLE, 429, "网关重连限流");
                }
                if (call == 3) {
                    throw new IllegalStateException("动态凭证刷新瞬时超时");
                }
                return super.register(request);
            }

            @Override
            public WorkerHeartbeatResponse heartbeat(WorkerHeartbeatRequest request) throws InterruptedException {
                if (registerCalls.get() == 1) {
                    unregisteredTriggered.countDown();
                    throw new WindProtocolException(ProtocolErrorCode.WORKER_UNREGISTERED, "节点过期需重注册");
                }
                return super.heartbeat(request);
            }
        };
        Handler handler = context -> LoggerFactory.getLogger(WorkerSessionTests.class)
                .error("单笔对账捕获异常", new IllegalArgumentException("渠道金额不一致"));
        try (WindJobWorker worker = builder(transport, handler).build()) {
            worker.start();
            assertTrue(worker.isRegistered());
            assertTrue(unregisteredTriggered.await(3, TimeUnit.SECONDS));

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < deadline && (registerCalls.get() < 4 || !worker.isRegistered())) {
                Thread.sleep(20);
            }
            assertTrue(registerCalls.get() >= 4);
            assertTrue(worker.isRegistered());

            transport.tasks.add(List.of(task(0)));
            WorkerCompleteRequest completed = transport.completed.poll(3, TimeUnit.SECONDS);
            assertEquals(AttemptStatus.SUCCEEDED, completed.status());
            String joinedLogs = String.join("\n", completed.logs());
            assertTrue(joinedLogs.contains("单笔对账捕获异常"), joinedLogs);
            assertTrue(joinedLogs.contains("java.lang.IllegalArgumentException: 渠道金额不一致"), joinedLogs);
            assertTrue(joinedLogs.contains("WorkerSessionTests"), joinedLogs);
        }
    }

    private static WindJobWorker.Builder builder(Transport transport, Handler handler) {
        return WindJobWorker.builder("http://localhost", "app").transport(transport).handler(handler)
                .capacity(1).shutdownAwaitTimeout(Duration.ofMillis(500));
    }

    private static ShardExecutionTask task(int index) {
        return new ShardExecutionTask(new ShardAttemptId("run", index, 1), "job", "handler", Instant.EPOCH,
                WindJobShard.of(index, 2, null), Map.of(), "trace");
    }

    /**
     * 场景共用的命名处理器。
     */
    @FunctionalInterface
    private interface Handler extends WindJobHandler {

        @Override
        default String getName() {
            return "handler";
        }
    }

    /**
     * 通过两个阻塞队列注入领取响应、接收终态回报，缺省确认所有在途尝试。
     */
    private static class Transport implements WindWorkerTransport {

        private final BlockingQueue<List<ShardExecutionTask>> tasks = new LinkedBlockingQueue<>();
        private final BlockingQueue<WorkerCompleteRequest> completed = new LinkedBlockingQueue<>();

        @Override
        public WorkerRegisterResponse register(WorkerRegisterRequest request) {
            return new WorkerRegisterResponse(HEARTBEAT_MILLIS, 3000);
        }

        @Override
        public WorkerPollResponse poll(WorkerPollRequest request) throws InterruptedException {
            return new WorkerPollResponse(tasks.take());
        }

        @Override
        public WorkerHeartbeatResponse heartbeat(WorkerHeartbeatRequest request) throws InterruptedException {
            return new WorkerHeartbeatResponse(request.running().stream()
                    .map(attemptId -> new ShardAttemptDirective(attemptId, AttemptDirective.CONTINUE)).toList());
        }

        @Override
        public boolean complete(WorkerCompleteRequest request) {
            completed.add(request);
            return true;
        }

        @Override
        public void close() {
            tasks.clear();
        }
    }
}
