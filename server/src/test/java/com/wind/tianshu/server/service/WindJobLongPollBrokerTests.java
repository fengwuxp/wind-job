package com.wind.tianshu.server.service;

import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.protocol.JobRegistration;
import com.wind.tianshu.core.protocol.WorkerPollRequest;
import com.wind.tianshu.core.protocol.WorkerPollResponse;
import com.wind.tianshu.core.protocol.WorkerRegisterRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 使用真实事务和 SQL 计数检验等待、提交唤醒与跨副本探测的边界。
 */
class WindJobLongPollBrokerTests {

    private final TestScheduler db = new TestScheduler();
    private final Scheduler scheduler = db.scheduler;
    private final WindJobLongPollBroker broker = scheduler.broker();

    @AfterEach
    void close() {
        broker.close();
    }

    @Test
    void testIdleWaitAndTimeoutDoNotIssueQueries() throws Exception {
        int initial = db.statements.get();
        broker.probeClusterReadiness();
        assertEquals(initial, db.statements.get());
        long waitMillis = SchedulerSettings.defaults().pollCheckInterval().toMillis() + 200;
        CompletableFuture<WorkerPollResponse> poll = poll("orders", "export", waitMillis);
        awaitPending(1);
        int afterClaim = db.statements.get();
        assertTrue(poll.get(3, TimeUnit.SECONDS).tasks().isEmpty());
        awaitPending(0);
        broker.probeClusterReadiness();
        assertEquals(afterClaim, db.statements.get());
    }

    @Test
    void testSingleProbeAcrossAppsAndNoQueriesForUnrelatedHandlers() throws Exception {
        CompletableFuture<WorkerPollResponse> first = poll("orders", "export", 5000);
        CompletableFuture<WorkerPollResponse> second = poll("orders", "import", 5000);
        CompletableFuture<WorkerPollResponse> other = poll("billing", "export", 5000);
        awaitPending(3);
        db.statements.set(0);
        broker.notifyReady("orders", "unknown");
        broker.notifyAppReady("unknown");
        broker.probeClusterReadiness();
        assertEquals(1, db.statements.get());
        Scheduler replica = db.replica();
        try (WindJobLongPollBroker ignored = replica.broker()) {
            String run = replica.governance().triggerJob("orders", "export", Map.of(), null, null, "ops");
            assertFalse(first.isDone());
            broker.probeClusterReadiness();
            assertEquals(run, first.get(2, TimeUnit.SECONDS).tasks().getFirst().attemptId().runId());
        }
        awaitPending(2);
        assertFalse(second.isDone());
        assertFalse(other.isDone());
        assertTrue(second.cancel(false));
        awaitPending(1);
        broker.close();
        assertTrue(other.get(1, TimeUnit.SECONDS).tasks().isEmpty());
        awaitPending(0);
    }

    @Test
    void testLocalCommitWakesOnlyMatchingWorkerWithoutProbe() throws Exception {
        CompletableFuture<WorkerPollResponse> first = poll("orders", "export", 5000);
        CompletableFuture<WorkerPollResponse> other = poll("orders", "import", 5000);
        awaitPending(2);
        String run = scheduler.governance().triggerJob("orders", "export", Map.of(), null, null, "ops");
        assertEquals(run, first.get(2, TimeUnit.SECONDS).tasks().getFirst().attemptId().runId());
        assertFalse(other.isDone());
        assertTrue(other.cancel(false));
        awaitPending(0);
    }

    @Test
    void testConcurrentPollBurstQueuesInitialClaimsWithoutBusyRejection() throws Exception {
        int workers = 32;
        WindJobDefinition job = WindJobDefinition.builder("burst").manual().build();
        for (int index = 0; index < workers; index++) {
            scheduler.leases().register(new WorkerRegisterRequest("orders", "worker-" + index, Set.of("burst"), 1,
                    index == 0 ? List.of(new JobRegistration(job, true)) : List.of()));
        }
        List<CompletableFuture<WorkerPollResponse>> polls = new ArrayList<>(workers);
        for (int index = 0; index < workers; index++) {
            polls.add(broker.holdOrClaim(new WorkerPollRequest("orders", "worker-" + index, 1, 5000), scheduler.leases()));
        }
        awaitPending(workers);
        broker.close();
        for (CompletableFuture<WorkerPollResponse> poll : polls) {
            assertTrue(poll.get(2, TimeUnit.SECONDS).tasks().isEmpty());
        }
        assertEquals(0, broker.pendingCount());
    }

    private CompletableFuture<WorkerPollResponse> poll(String app, String handler, long waitMillis) {
        WindJobDefinition job = WindJobDefinition.builder(handler).manual().build();
        scheduler.leases().register(new WorkerRegisterRequest(app, handler, Set.of(handler), 1,
                List.of(new JobRegistration(job, true))));
        return broker.holdOrClaim(new WorkerPollRequest(app, handler, 1, waitMillis), scheduler.leases());
    }

    private void awaitPending(int expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (broker.pendingCount() != expected && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(expected, broker.pendingCount());
    }
}
