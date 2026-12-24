package com.wind.tianshu.tests;

import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.enums.AttemptStatus;
import com.wind.tianshu.core.enums.JobRunStatus;
import com.wind.tianshu.core.enums.RerunScope;
import com.wind.tianshu.client.HttpWindJobClient;
import com.wind.tianshu.core.protocol.ShardAttemptId;
import com.wind.tianshu.core.protocol.ShardExecutionTask;
import com.wind.tianshu.core.protocol.WorkerCompleteRequest;
import com.wind.tianshu.core.protocol.WorkerHeartbeatRequest;
import com.wind.tianshu.core.protocol.enums.AttemptDirective;
import com.wind.tianshu.server.TianshuServerApplication;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static com.wind.tianshu.tests.TestCluster.APP;
import static com.wind.tianshu.tests.TestCluster.WORKER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 直接控制 Worker 报文，复现正常运行时无法稳定制造的丢包、宕机和旧代次迟到。
 */
class LeaseProtocolTests {

    private final AtomicReference<Instant> clock = new AtomicReference<>(Instant.EPOCH);

    @Test
    void testMissingPollResponseIsReclaimedWithoutChargingEitherBudget() throws Exception {
        try (TestCluster cluster = new TestCluster(clock::get)) {
            cluster.register("a", "audit");
            cluster.jobs.saveJob(WindJobDefinition.builder("audit").manual().failover(false).build());
            String run = cluster.jobs.triggerJob("audit");
            ShardAttemptId first = cluster.poll(cluster.url, "a").getFirst().attemptId();

            clock.set(clock.get().plus(TestCluster.HEARTBEAT));
            cluster.heartbeat("a");
            assertTrue(cluster.poll(cluster.url, "a").isEmpty());
            clock.set(clock.get().plus(TestCluster.HEARTBEAT));
            cluster.heartbeat("a");
            ShardAttemptId second = cluster.poll(cluster.url, "a").getFirst().attemptId();
            assertEquals(first.attemptEpoch() + 1, second.attemptEpoch());
            assertEquals(List.of(AttemptDirective.FENCED, AttemptDirective.CONTINUE), cluster.heartbeat("a", first, second));
            cluster.complete("a", first, 409);
            cluster.complete("a", second, 204);
            assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(run).status());
            assertEquals(List.of("LOST", "SUCCEEDED"), cluster.outcomes(run, 0));
            JsonNode shard = cluster.shards(run).get(0);
            assertEquals(0, shard.path("failureCount").asInt());
            assertEquals(0, shard.path("failoverCount").asInt());
        }
    }

    @Test
    void testOutOfOrderHeartbeatCannotReclaimNewlyGrantedLease() throws Exception {
        try (TestCluster cluster = new TestCluster(clock::get)) {
            cluster.register("a", "sync");
            cluster.jobs.saveJob(WindJobDefinition.builder("sync").manual().build());
            WorkerHeartbeatRequest latest = new WorkerHeartbeatRequest(APP, "a", 2, List.of(), List.of());
            cluster.request(cluster.url, "POST", WORKER + "heartbeat", latest, 200);
            String run = cluster.jobs.triggerJob("sync");
            ShardAttemptId attemptId = cluster.poll(cluster.url, "a").getFirst().attemptId();

            clock.set(Instant.EPOCH.plus(TestCluster.SETTINGS.unconfirmedClaimGrace()).plusMillis(1));
            WorkerHeartbeatRequest late = new WorkerHeartbeatRequest(APP, "a", 1, List.of(), List.of());
            JsonNode reply = cluster.request(cluster.url, "POST", WORKER + "heartbeat", late, 200);
            assertTrue(reply.path("directives").isEmpty());
            cluster.complete("a", attemptId, 204);
            assertEquals(List.of("SUCCEEDED"), cluster.outcomes(run, 0));
        }
    }

    @Test
    void testCrashAfterConfirmationTransfersOnceAndRejectsLateOwner() throws Exception {
        try (TestCluster cluster = new TestCluster(clock::get)) {
            cluster.register("a", "sync");
            cluster.jobs.saveJob(WindJobDefinition.builder("sync").manual().build());
            String run = cluster.jobs.triggerJob("sync");
            ShardAttemptId first = cluster.poll(cluster.url, "a").getFirst().attemptId();
            assertEquals(List.of(AttemptDirective.CONTINUE), cluster.heartbeat("a", first));

            clock.set(clock.get().plus(TestCluster.SETTINGS.leaseDuration()).plusMillis(1));
            TestCluster.await("过期分片重回待领取", () -> "PENDING".equals(cluster.shards(run).at("/0/status").asString()));
            cluster.complete("a", first, 409);
            cluster.register("b", "sync");
            ShardAttemptId current = cluster.poll(cluster.url, "b").getFirst().attemptId();
            assertEquals(new ShardAttemptId(run, 0, 2), current);
            assertEquals(List.of(AttemptDirective.FENCED), cluster.heartbeat("a", first));
            cluster.complete("a", first, 409);
            cluster.complete("b", current, 204);
            assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(run).status());
            assertEquals(List.of("LOST", "SUCCEEDED"), cluster.outcomes(run, 0));
            JsonNode shard = cluster.shards(run).get(0);
            assertEquals(0, shard.path("failureCount").asInt());
            assertEquals(1, shard.path("failoverCount").asInt());
        }
    }

    @Test
    void testServerHonorsLineLimitEvenWhenWorkerSendsUnboundedTail() throws Exception {
        try (TestCluster cluster = new TestCluster(clock::get)) {
            cluster.register("a", "export");
            cluster.jobs.saveJob(WindJobDefinition.builder("export").manual().build());
            String run = cluster.jobs.triggerJob("export");
            ShardAttemptId attemptId = cluster.poll(cluster.url, "a").getFirst().attemptId();
            WorkerCompleteRequest request = new WorkerCompleteRequest(APP, "a", attemptId, AttemptStatus.SUCCEEDED, false,
                    null, Collections.nCopies(1500, "记录"));
            cluster.request(cluster.url, "POST", WORKER + "complete", request, 204);
            assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(run).status());
            JsonNode logs = cluster.data("/runs/" + run + "/shards/0/attempts/1/logs");
            assertTrue(logs.size() <= 1000);
            assertEquals("记录", logs.get(0).asString());
            assertEquals("[TRUNCATED]", logs.get(logs.size() - 1).asString());
        }
    }

    @Test
    void testConcurrentServersDeduplicateDelayedTriggerAndGrantOneLease() throws Exception {
        try (TestCluster cluster = new TestCluster(clock::get);
             TianshuServerApplication replica = TianshuServerApplication.start(cluster.options, clock::get)) {
            String address = "http://127.0.0.1:" + replica.getPort();
            cluster.register("a", "export");
            cluster.register("b", "export");
            cluster.jobs.saveJob(WindJobDefinition.builder("export").manual().build());
            Duration delay = Duration.ofMillis(100);
            List<String> runs;
            try (HttpWindJobClient other = new HttpWindJobClient(address, APP)) {
                runs = race(() -> cluster.jobs.triggerJob("export", Map.of(), delay, "request"),
                        () -> other.triggerJob("export", Map.of(), delay, "request"));
            }
            assertEquals(runs.getFirst(), runs.getLast());
            assertEquals(1, cluster.data("/runs").path("total").asInt());
            assertTrue(cluster.poll(cluster.url, "a").isEmpty());

            clock.set(clock.get().plus(delay));
            List<List<ShardExecutionTask>> grants = race(() -> cluster.poll(cluster.url, "a"),
                    () -> cluster.poll(address, "b"));
            assertEquals(1, grants.getFirst().size() + grants.getLast().size());
            String winner = grants.getFirst().isEmpty() ? "b" : "a";
            ShardAttemptId attemptId = grants.stream().flatMap(List::stream).findFirst().orElseThrow().attemptId();
            assertEquals(new ShardAttemptId(runs.getFirst(), 0, 1), attemptId);
            cluster.complete(winner, attemptId, 204);
            assertEquals(List.of("SUCCEEDED"), cluster.outcomes(runs.getFirst(), 0));
        }
    }

    @Test
    void testConcurrentRerunOnTwoReplicasReplaysOneRunAndOneAudit() throws Exception {
        try (TestCluster cluster = new TestCluster(clock::get);
             TianshuServerApplication replica = TianshuServerApplication.start(cluster.options, clock::get);
             HttpWindJobClient other = new HttpWindJobClient("http://127.0.0.1:" + replica.getPort(), APP)) {
            cluster.jobs.saveJob(WindJobDefinition.builder("export").manual().build());
            String original = cluster.jobs.triggerJob("export", Map.of(), "request");
            cluster.jobs.cancelRun(original, "重新安排");
            int audits = cluster.data("/audits").path("total").asInt();
            List<String> runs = race(() -> cluster.jobs.rerun(original, RerunScope.UNSUCCEEDED, "request"),
                    () -> other.rerun(original, RerunScope.UNSUCCEEDED, "request"));
            assertEquals(runs.getFirst(), runs.getLast());
            assertEquals(original, cluster.jobs.findRun(runs.getFirst()).orElseThrow().sourceRunId());
            assertEquals(2, cluster.data("/runs").path("total").asInt());
            assertEquals(audits + 1, cluster.data("/audits").path("total").asInt());
        }
    }

    @Test
    void testGrantedLeaseCanBeRenewedAndCompletedAfterServingReplicaStops() throws Exception {
        try (TestCluster cluster = new TestCluster(clock::get)) {
            cluster.register("worker", "payments");
            cluster.jobs.saveJob(WindJobDefinition.builder("payments").manual().build());
            String run = cluster.jobs.triggerJob("payments");
            ShardAttemptId attemptId;
            try (TianshuServerApplication replica = TianshuServerApplication.start(cluster.options, clock::get)) {
                attemptId = cluster.poll("http://127.0.0.1:" + replica.getPort(), "worker").getFirst().attemptId();
            }
            Duration interval = TestCluster.SETTINGS.leaseDuration().dividedBy(2).plusMillis(5);
            clock.set(clock.get().plus(interval));
            assertEquals(List.of(AttemptDirective.CONTINUE), cluster.heartbeat("worker", attemptId));
            clock.set(clock.get().plus(interval));
            cluster.complete("worker", attemptId, 204);
            assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(run).status());
            assertEquals(List.of("SUCCEEDED"), cluster.outcomes(run, 0));
        }
    }

    private static <T> List<T> race(Callable<T> first, Callable<T> second) throws Exception {
        CyclicBarrier start = new CyclicBarrier(2);
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<T> left = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return first.call();
            });
            Future<T> right = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return second.call();
            });
            return List.of(left.get(15, TimeUnit.SECONDS), right.get(15, TimeUnit.SECONDS));
        }
    }
}
