package com.wind.tianshu.tests;

import com.wind.tianshu.core.WindCursorJobHandler;
import com.wind.tianshu.core.WindJob;
import com.wind.tianshu.core.WindJobContext;
import com.wind.tianshu.core.WindJobCursor;
import com.wind.tianshu.core.client.WindJobRunView;
import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.definition.WindJobRetryPolicy;
import com.wind.tianshu.core.enums.JobRunStatus;
import com.wind.tianshu.core.enums.RerunScope;
import com.wind.tianshu.core.enums.TriggerType;
import com.wind.tianshu.core.exception.WindJobNonRetryableException;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.tests.TestCluster.Handler;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerEndToEndTests {

    private static final Logger LOG = LoggerFactory.getLogger("order.export");

    /**
     * 先占用回环端口并以 TCP RST 拒绝连接，start 返回后释放端口并在原地址启动服务，验证后台注册自愈。
     */
    @Test
    void testWorkerRecoversAfterServerStartsLater() throws Exception {
        AtomicBoolean virtual = new AtomicBoolean();
        Handler handler = new Handler("recover", context -> virtual.set(Thread.currentThread().isVirtual()));
        try (ServerSocket unavailable = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
            int port = unavailable.getLocalPort();
            Thread rejector = Thread.ofVirtual().start(() -> {
                while (!unavailable.isClosed()) {
                    try (Socket accepted = unavailable.accept()) {
                        accepted.setSoLinger(true, 0);
                    } catch (IOException ignored) {
                        return;
                    }
                }
            });
            try (WindJobWorker worker = WindJobWorker.builder("http://127.0.0.1:" + port, TestCluster.APP)
                    .handler(handler).capacity(1).build()) {
                assertTimeoutPreemptively(Duration.ofSeconds(2), worker::start);
                unavailable.close();
                rejector.join(1_000);
                try (TestCluster cluster = new TestCluster(port)) {
                    cluster.jobs.saveJob(WindJobDefinition.builder("recover").manual().build());
                    String run = cluster.jobs.triggerJob("recover");
                    assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(run).status());
                    assertTrue(virtual.get());
                    assertEquals(List.of("SUCCEEDED"), cluster.outcomes(run, 0));
                    worker.close();
                }
            }
        }
    }

    /**
     * 冻结服务端时间，避免过期回收替代真实的失败回报。开启重试预算以验证 Error 不会重试。
     */
    @Test
    void testAssertionErrorEndsAttemptAndPreservesCauseAndStack() throws Exception {
        try (TestCluster cluster = new TestCluster(() -> Instant.EPOCH)) {
            cluster.start(cluster.worker("broken").handler(new Handler("verify", context -> {
                throw new AssertionError("校验失败" + "x".repeat(3000), new IllegalStateException("根因"));
            })));
            cluster.jobs.saveJob(WindJobDefinition.builder("verify").manual()
                    .retryPolicy(WindJobRetryPolicy.of(3, Duration.ZERO, true)).build());
            String run = cluster.jobs.triggerJob("verify");
            assertEquals(JobRunStatus.FAILED, cluster.finished(run).status());
            assertEquals(List.of("FAILED"), cluster.outcomes(run, 0));
            String attempts = "/runs/" + run + "/shards/0/attempts";
            String summary = cluster.data(attempts).at("/items/0/errorMessage").asString();
            assertTrue(summary.length() <= 2048);
            assertTrue(summary.contains("AssertionError") && summary.contains("校验失败"));
            assertTrue(summary.contains("IllegalStateException") && summary.contains("根因"));
            assertTrue(summary.contains("WorkerEndToEndTests"));
            JsonNode lines = cluster.data(attempts + "/1/logs");
            assertTrue(lines.toString().contains("AssertionError"));
            assertTrue(lines.toString().contains("at com.wind.tianshu.tests.WorkerEndToEndTests"));
            assertTrue(lines.toString().contains("IllegalStateException"));
        }
    }

    @Test
    void testPlainHandlerServesMultipleJobsWithMergedInputs() throws Exception {
        try (TestCluster cluster = new TestCluster()) {
            Map<String, Map<String, Object>> parameters = new ConcurrentHashMap<>();
            Handler handler = new Handler("export", context -> parameters.put(context.getJobCode(), context.getParameters()));
            cluster.start(cluster.worker("common").handler(handler));
            assertTrue(cluster.jobs.findJob(handler.getName()).isEmpty());

            for (String tenant : List.of("a", "b")) {
                String job = "daily-" + tenant;
                cluster.jobs.saveJob(WindJobDefinition.builder(job, handler.getName())
                        .manual().parameter("tenant", tenant).parameter("limit", 10).build());
                String run = cluster.jobs.triggerJob(job, Map.of("limit", 20), "first");
                assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(run).status());
                assertEquals(List.of("SUCCEEDED"), cluster.outcomes(run, 0));
                assertEquals(Map.of("tenant", tenant, "limit", 20), parameters.get(job));
            }
        }
    }

    @Test
    void testRegistrationHonorsOverwriteAndIgnoredProfiles() throws Exception {
        try (TestCluster cluster = new TestCluster()) {
            for (String job : List.of("managed", "local")) {
                cluster.jobs.saveJob(WindJobDefinition.builder(job).manual().parameter("source", "console").build());
            }
            cluster.start(cluster.worker("code").activeProfiles(Set.of("prod", "blue"))
                    .handler(new CodeJob("managed", false, Set.of()))
                    .handler(new CodeJob("local", true, Set.of()))
                    .handler(new CodeJob("created", false, Set.of()))
                    .handler(new CodeJob("excluded", true, Set.of("test", "blue"))));

            TestCluster.await("首次同步代码作业", () -> cluster.jobs.findJob("created").isPresent());
            assertEquals("console", cluster.jobs.findJob("managed").orElseThrow().definition().parameters().get("source"));
            assertEquals("code", cluster.jobs.findJob("local").orElseThrow().definition().parameters().get("source"));
            assertTrue(cluster.jobs.findJob("excluded").isEmpty());
            assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(cluster.jobs.triggerJob("created")).status());
        }
    }

    @Test
    void testCodeJobCursorsAreLocalToEachShard() throws Exception {
        try (TestCluster cluster = new TestCluster()) {
            ConcurrentLinkedQueue<String> consumed = new ConcurrentLinkedQueue<>();
            cluster.start(cluster.worker("sync").handler(new CursorSync(consumed)));
            TestCluster.await("游标作业注册", () -> cluster.jobs.findJob("sync").isPresent());

            String run = cluster.jobs.triggerJob("sync");
            assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(run).status());
            assertEquals(2, cluster.shards(run).size());
            assertEquals(List.of("east1", "east2", "west1", "west2"), consumed.stream().sorted().toList());
        }
    }

    @Test
    void testBroadcastExecutesExactlyOnceOnEachMatchingWorker() throws Exception {
        try (TestCluster cluster = new TestCluster()) {
            Map<Integer, String> owners = new ConcurrentHashMap<>();
            for (String id : List.of("pod-a", "pod-b")) {
                cluster.start(cluster.worker(id).handler(new Handler("refresh",
                        context -> owners.put(context.getShard().index(), id))));
            }
            cluster.start(cluster.worker("ineligible").handler(new Handler("other", context -> owners.put(-1, "other"))));
            TestCluster.await("三台节点在线", () -> cluster.data("/workers").path("total").asInt() == 3);
            cluster.jobs.saveJob(WindJobDefinition.builder("refresh").manual().broadcast().build());
            String run = cluster.jobs.triggerJob("refresh");

            assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(run).status());
            assertEquals(Set.of("pod-a", "pod-b"), Set.copyOf(owners.values()));
            JsonNode shards = cluster.shards(run);
            assertEquals(2, shards.size());
            for (JsonNode shard : shards) {
                int index = shard.path("shardIndex").asInt();
                assertEquals(shard.path("targetWorkerId").asString(), owners.get(index));
                assertEquals(List.of("SUCCEEDED"), cluster.outcomes(run, index));
            }
        }
    }

    @Test
    void testTransientFailureRetriesButPermanentFailureRequiresRerun() throws Exception {
        try (TestCluster cluster = new TestCluster()) {
            AtomicInteger transientCalls = new AtomicInteger();
            AtomicBoolean repaired = new AtomicBoolean();
            cluster.start(cluster.worker("importer").handler(new Handler("import", context -> {
                if (context.getShard().index() == 0 && transientCalls.incrementAndGet() == 1) {
                    throw new IllegalStateException("依赖暂时不可用");
                }
                if (context.getShard().index() == 1 && !repaired.get()) {
                    throw new WindJobNonRetryableException("输入需修正");
                }
            })));
            cluster.jobs.saveJob(WindJobDefinition.builder("import").manual().sharding("db0", "db1")
                    .retryPolicy(WindJobRetryPolicy.of(2, Duration.ofMillis(20), true)).build());

            String original = cluster.jobs.triggerJob("import", Map.of("year", 2025), "yearly");
            assertEquals(JobRunStatus.FAILED, cluster.finished(original).status());
            assertEquals(List.of("FAILED", "SUCCEEDED"), cluster.outcomes(original, 0));
            assertEquals(List.of("FAILED"), cluster.outcomes(original, 1));

            repaired.set(true);
            cluster.jobs.saveJob(WindJobDefinition.builder("import").manual().standalone().build());
            String partial = cluster.jobs.rerun(original, RerunScope.UNSUCCEEDED);
            WindJobRunView result = cluster.finished(partial);
            assertNotEquals(original, partial);
            assertEquals(original, result.sourceRunId());
            assertEquals(TriggerType.RERUN, result.triggerType());
            assertEquals(JobRunStatus.SUCCEEDED, result.status());
            assertEquals(2025, result.parameters().get("year"));
            JsonNode slices = cluster.shards(partial);
            assertEquals(1, slices.size());
            assertEquals(1, slices.at("/0/shardIndex").asInt());
            assertEquals(2, slices.at("/0/shardTotal").asInt());
            assertEquals("db1", slices.at("/0/shardParameter").asString());

            String full = cluster.jobs.rerun(original, RerunScope.ALL);
            assertNotEquals(original, full);
            assertNotEquals(partial, full);
            assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(full).status());
            assertEquals(2, cluster.shards(full).size());
            assertEquals(List.of("FAILED"), cluster.outcomes(original, 1));
        }
    }

    @Test
    void testHeartbeatAndCompletionLogsAreBoundedAndCorrelated() throws Exception {
        try (TestCluster cluster = new TestCluster()) {
            AtomicReference<String> trace = new AtomicReference<>();
            CountDownLatch release = new CountDownLatch(1);
            cluster.start(cluster.worker("writer").handler(new Handler("export", context -> {
                trace.set(MDC.get("traceId"));
                LOG.info("first batch");
                try {
                    if (!release.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("首批日志未送达");
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(ex);
                }
                String line = "数据".repeat(20);
                for (int index = 0; index < 1100; index++) {
                    LOG.info("{} {}", index, line);
                }
            })));
            cluster.jobs.saveJob(WindJobDefinition.builder("export").manual().build());
            String run = cluster.jobs.triggerJob("export");
            String attempts = "/runs/" + run + "/shards/0/attempts";
            String logs = attempts + "/1/logs";
            try {
                TestCluster.await("尝试开始", () -> !cluster.outcomes(run, 0).isEmpty());
                TestCluster.await("心跳上传首批日志", () -> !cluster.data(logs).isEmpty());
                assertEquals(JobRunStatus.RUNNING, cluster.jobs.findRun(run).orElseThrow().status());
            } finally {
                release.countDown();
            }
            assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(run).status());
            assertFalse(trace.get().isBlank());
            assertEquals(trace.get(), cluster.data(attempts).at("/items/0/traceId").asString());
            JsonNode lines = cluster.data(logs);
            assertTrue(lines.get(0).asString().contains("first batch"));
            assertEquals("[TRUNCATED]", lines.get(lines.size() - 1).asString());
            assertTrue(lines.size() <= 1000);
            int bytes = 0;
            for (JsonNode line : lines) {
                bytes += line.asString().getBytes(StandardCharsets.UTF_8).length;
            }
            assertTrue(bytes <= 65_536);
        }
    }

    /**
     * 配置由代码提供，执行时检查同步后的参数确实传回给处理器。
     */
    private record CodeJob(String name, boolean overwrite, Set<String> ignored) implements WindJob {

        @Override
        public String getName() {
            return name;
        }

        @Override
        public boolean isOverwrite() {
            return overwrite;
        }

        @Override
        public Set<String> getIgnoreProfiles() {
            return ignored;
        }

        @Override
        public void configure(WindJobDefinition.Builder job) {
            job.manual().parameter("source", "code");
        }

        @Override
        public void execute(WindJobContext context) {
            context.requireParameter("source");
        }
    }

    /**
     * 两个分片共享一个处理器，游标由每次执行独立推进。
     */
    private record CursorSync(ConcurrentLinkedQueue<String> consumed) implements WindJob, WindCursorJobHandler<Integer, Integer> {

        @Override
        public String getName() {
            return "sync";
        }

        @Override
        public void configure(WindJobDefinition.Builder job) {
            job.manual().sharding("east", "west");
        }

        @Override
        public WindJobCursor<Integer, Integer> next(WindJobContext context, @Nullable Integer cursor) {
            if (cursor == null) {
                return WindJobCursor.of(List.of(1), 2);
            }
            return WindJobCursor.last(List.of(cursor));
        }

        @Override
        public void consume(WindJobContext context, List<Integer> items) {
            for (Integer item : items) {
                consumed.add(context.getShard().parameter() + item);
            }
        }
    }
}
