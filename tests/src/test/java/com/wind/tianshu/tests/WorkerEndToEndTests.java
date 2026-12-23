package com.wind.tianshu.tests;

import com.wind.tianshu.WindDataflowJobHandler;
import com.wind.tianshu.WindJobContext;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.server.TianshuServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.wind.tianshu.tests.TestCluster.APP;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 开发者视角的端到端场景：真实 Server、真实 HTTP、嵌入式 Worker。
 */
class WorkerEndToEndTests {

    private final TestCluster cluster = new TestCluster();

    private final List<AutoCloseable> resources = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable resource : resources.reversed()) {
            resource.close();
        }
    }

    /**
     * 4 个分片的任务由两个 Worker 共同完成，每个分片拿到自己的分片参数，运行成功。
     */
    @Test
    void testShardedJobRunsAcrossTwoWorkers() throws Exception {
        TianshuServer server = start(cluster.startServer());
        Map<Integer, String> executedBy = new ConcurrentHashMap<>();
        Map<Integer, String> parameters = new ConcurrentHashMap<>();
        CountDownLatch bothStarted = new CountDownLatch(4);
        for (String name : List.of("w1", "w2")) {
            start(worker(server, name, 2).handler("settle", context -> {
                executedBy.put(context.shardIndex(), name);
                parameters.put(context.shardIndex(), context.shardParameter());
                bothStarted.countDown();
                // 等全部分片都被领取，确保分片确实分散在两个 Worker 上并行执行。
                bothStarted.await(5, TimeUnit.SECONDS);
            }).build());
        }
        TestCluster.createJob(server, Map.of("name", "settle", "handler", "settle", "shardingTotal", 4,
                "shardingParameters", Map.of("0", "north", "1", "south", "2", "east", "3", "west")));

        JsonNode detail = TestCluster.awaitRunFinished(server, TestCluster.trigger(server, "settle"));

        assertEquals("SUCCEEDED", detail.at("/run/state").asString());
        assertEquals(Map.of(0, "north", 1, "south", 2, "east", 3, "west"), parameters);
        assertEquals(Set.of("w1", "w2"), Set.copyOf(executedBy.values()));
    }

    /**
     * 流式数据流任务循环抓取直到没有数据，所有记录都被处理。
     */
    @Test
    void testStreamingDataflowProcessesAllRecords() throws Exception {
        TianshuServer server = start(cluster.startServer());
        ConcurrentLinkedQueue<Integer> source = new ConcurrentLinkedQueue<>(List.of(1, 2, 3, 4, 5));
        List<Integer> processed = new ArrayList<>();
        start(worker(server, "w1", 1).handler("sync", new WindDataflowJobHandler<Integer>() {

            @Override
            public List<Integer> fetch(WindJobContext context) {
                List<Integer> batch = new ArrayList<>();
                for (int i = 0; i < 2 && !source.isEmpty(); i++) {
                    batch.add(source.poll());
                }
                return batch;
            }

            @Override
            public void process(WindJobContext context, List<Integer> items) {
                processed.addAll(items);
            }

            @Override
            public boolean streaming() {
                return true;
            }
        }).build());
        TestCluster.createJob(server, Map.of("name", "sync", "handler", "sync"));

        JsonNode detail = TestCluster.awaitRunFinished(server, TestCluster.trigger(server, "sync"));

        assertEquals("SUCCEEDED", detail.at("/run/state").asString());
        assertEquals(List.of(1, 2, 3, 4, 5), processed);
    }

    /**
     * 只有失败的分片被重试，成功的分片不重跑；第二次执行看到的执行序号为 2。
     */
    @Test
    void testOnlyFailedShardIsRetried() throws Exception {
        TianshuServer server = start(cluster.startServer());
        Map<Integer, List<Integer>> attempts = new ConcurrentHashMap<>();
        start(worker(server, "w1", 2).handler("settle", context -> {
            attempts.computeIfAbsent(context.shardIndex(), index -> new ArrayList<>()).add(context.attempt());
            if (context.shardIndex() == 1 && context.attempt() == 1) {
                throw new IllegalStateException("下游暂时不可用");
            }
        }).build());
        TestCluster.createJob(server, Map.of("name", "settle", "handler", "settle", "shardingTotal", 2,
                "maxAttempts", 2));

        String runId = TestCluster.trigger(server, "settle");
        JsonNode detail = TestCluster.awaitRunFinished(server, runId);
        JsonNode shard1Attempts = TestCluster.call(server, "GET", "/api/v1/runs/" + runId + "/shards/1/attempts",
                null, 200);

        assertEquals("SUCCEEDED", detail.at("/run/state").asString());
        assertEquals(Map.of(0, List.of(1), 1, List.of(1, 2)), attempts);
        assertEquals("FAILED", shard1Attempts.at("/0/outcome").asString());
        assertTrue(shard1Attempts.at("/0/error").asString().contains("下游暂时不可用"));
    }

    /**
     * 取消运行后，处理器在下一次心跳后看到取消信号并退出，运行结束为取消。
     */
    @Test
    void testCancelReachesRunningHandler() throws Exception {
        TianshuServer server = start(cluster.startServer());
        CountDownLatch started = new CountDownLatch(1);
        start(worker(server, "w1", 1).handler("long", context -> {
            started.countDown();
            while (true) {
                context.checkCancelled();
                Thread.sleep(50);
            }
        }).build());
        TestCluster.createJob(server, Map.of("name", "long", "handler", "long"));
        String runId = TestCluster.trigger(server, "long");
        assertTrue(started.await(10, TimeUnit.SECONDS));

        TestCluster.call(server, "POST", "/api/v1/runs/" + runId + "/cancel", null, 200);
        JsonNode detail = TestCluster.awaitRunFinished(server, runId);

        assertEquals("CANCELLED", detail.at("/run/state").asString());
    }

    /**
     * 两个 Server 副本共享数据库：执行中关闭 Worker 正在访问的副本，Worker 切到另一个副本续租并回报，运行成功。
     */
    @Test
    void testServerReplicaFailover() throws Exception {
        TianshuServer primary = cluster.startServer();
        TianshuServer standby = start(cluster.startServer());
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger executions = new AtomicInteger();
        start(WindJobWorker.builder(TestCluster.url(primary) + "," + TestCluster.url(standby), APP)
                .workerId("w1").heartbeatInterval(TestCluster.HEARTBEAT).pollWait(Duration.ofSeconds(1))
                .handler("settle", context -> {
                    executions.incrementAndGet();
                    started.countDown();
                    release.await(10, TimeUnit.SECONDS);
                }).build());
        TestCluster.createJob(primary, Map.of("name", "settle", "handler", "settle"));
        String runId = TestCluster.trigger(primary, "settle");
        assertTrue(started.await(10, TimeUnit.SECONDS));

        primary.close();
        // 超过租约时长仍在执行：只有经由备用副本续租，分片才不会被判定为结果未知。
        Thread.sleep(TestCluster.SETTINGS.lease().plusSeconds(1).toMillis());
        release.countDown();
        JsonNode detail = TestCluster.awaitRunFinished(standby, runId);

        assertEquals("SUCCEEDED", detail.at("/run/state").asString());
        assertEquals(1, executions.get());
    }

    private WindJobWorker.Builder worker(TianshuServer server, String workerId, int capacity) {
        return WindJobWorker.builder(TestCluster.url(server), APP)
                .workerId(workerId)
                .capacity(capacity)
                .heartbeatInterval(TestCluster.HEARTBEAT)
                .pollWait(Duration.ofSeconds(1))
                .shutdownTimeout(Duration.ofSeconds(2));
    }

    private TianshuServer start(TianshuServer server) {
        resources.add(server);
        return server;
    }

    private void start(WindJobWorker worker) {
        worker.start();
        resources.add(worker);
    }
}
