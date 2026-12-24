package com.wind.tianshu.client;

import com.wind.tianshu.core.WindJobContext;
import com.wind.tianshu.core.WindJobHandler;
import com.wind.tianshu.core.WindJobShard;
import com.wind.tianshu.core.enums.AttemptStatus;
import com.wind.tianshu.core.protocol.ShardAttemptDirective;
import com.wind.tianshu.core.protocol.ShardAttemptId;
import com.wind.tianshu.core.protocol.ShardExecutionTask;
import com.wind.tianshu.core.protocol.WorkerCompleteRequest;
import com.wind.tianshu.core.protocol.WorkerHeartbeatRequest;
import com.wind.tianshu.core.protocol.WorkerHeartbeatResponse;
import com.wind.tianshu.core.protocol.WorkerPollRequest;
import com.wind.tianshu.core.protocol.WorkerPollResponse;
import com.wind.tianshu.core.protocol.WorkerRegisterRequest;
import com.wind.tianshu.core.protocol.WorkerRegisterResponse;
import com.wind.tianshu.core.protocol.enums.AttemptDirective;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerShutdownTests {

    @Test
    void testShutdownReturnsRunningLeaseWithoutWaitingForStalledHeartbeat() throws Exception {
        DelayedTransport transport = new DelayedTransport(true);
        CompletableFuture<Boolean> stopped = new CompletableFuture<>();
        WindJobHandler handler = new WindJobHandler() {
            @Override
            public String getName() {
                return "handler";
            }

            @Override
            public void execute(WindJobContext context) {
                transport.started.complete(true);
                transport.release.join();
                stopped.complete(context.isStopRequested());
            }
        };

        try (WindJobWorker worker = worker(transport, handler)) {
            worker.start();
            transport.started.get(3, TimeUnit.SECONDS);
            transport.heartbeatStarted.get(3, TimeUnit.SECONDS);
        }

        assertTrue(stopped.get(1, TimeUnit.SECONDS));
        assertEquals(AttemptStatus.WORKER_SHUTDOWN, transport.first.get(1, TimeUnit.SECONDS).status());
    }

    @Test
    void testShutdownReplaysUnconfirmedBusinessResultWithoutChangingIt() throws Exception {
        DelayedTransport transport = new DelayedTransport(false);
        WindJobHandler handler = new WindJobHandler() {
            @Override
            public String getName() {
                return "handler";
            }

            @Override
            public void execute(WindJobContext context) {
                transport.started.complete(true);
            }
        };

        WorkerCompleteRequest result;
        try (WindJobWorker worker = worker(transport, handler)) {
            worker.start();
            result = transport.first.get(3, TimeUnit.SECONDS);
        }

        assertEquals(AttemptStatus.SUCCEEDED, result.status());
        assertEquals(result, transport.replayed.get(1, TimeUnit.SECONDS));
    }

    private static WindJobWorker worker(DelayedTransport transport, WindJobHandler handler) {
        return WindJobWorker.builder("http://localhost", "app")
                .transport(transport)
                .handler(handler)
                .capacity(1)
                .shutdownAwaitTimeout(Duration.ZERO)
                .build();
    }

    /**
     * 传输替身让心跳或首次成功回报在关闭连接前保持未确认，验证停机时对外实际发送的结果。
     */
    private static final class DelayedTransport implements WindWorkerTransport {

        private final boolean stallHeartbeat;
        private final CompletableFuture<Boolean> started = new CompletableFuture<>();
        private final CompletableFuture<Boolean> heartbeatStarted = new CompletableFuture<>();
        private final CompletableFuture<Boolean> release = new CompletableFuture<>();
        private final CompletableFuture<WorkerCompleteRequest> first = new CompletableFuture<>();
        private final CompletableFuture<WorkerCompleteRequest> replayed = new CompletableFuture<>();

        private DelayedTransport(boolean stallHeartbeat) {
            this.stallHeartbeat = stallHeartbeat;
        }

        @Override
        public WorkerRegisterResponse register(WorkerRegisterRequest request) {
            return new WorkerRegisterResponse(100, 30_000);
        }

        @Override
        public WorkerPollResponse poll(WorkerPollRequest request) {
            ShardAttemptId attemptId = new ShardAttemptId("run", 0, 1);
            ShardExecutionTask task = new ShardExecutionTask(attemptId, "job", "handler", Instant.EPOCH,
                    WindJobShard.SINGLE, Map.of(), "trace");
            return new WorkerPollResponse(List.of(task));
        }

        @Override
        public WorkerHeartbeatResponse heartbeat(WorkerHeartbeatRequest request) {
            if (request.running().isEmpty()) {
                return new WorkerHeartbeatResponse(List.of());
            }
            heartbeatStarted.complete(true);
            if (stallHeartbeat) {
                release.join();
            }
            return new WorkerHeartbeatResponse(List.of(
                    new ShardAttemptDirective(request.running().getFirst(), AttemptDirective.CONTINUE)));
        }

        @Override
        public boolean complete(WorkerCompleteRequest request) {
            if (first.complete(request)) {
                if (request.status() == AttemptStatus.SUCCEEDED) {
                    release.join();
                }
            } else {
                replayed.complete(request);
            }
            return true;
        }

        @Override
        public void close() {
            release.complete(true);
        }
    }
}
