package com.wind.tianshu;

import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.WorkerPhase;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.bootstrap.WindJobServerHost;
import com.wind.tianshu.server.bootstrap.WindJobServerOptions;
import com.wind.tianshu.server.http.WindJobManagementHttpHandler;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 通过真实管理 HTTP 观察 Worker；正式宿主、文件 Store 与 Worker 通信共同验证消费者契约。
 * 观察查询不刷新上报时间，也不把本地生命周期转成执行授权或业务结果。
 *
 * @author wuxp
 * @since 2026-11-04
 */
class WorkerManagementHttpTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private static final String APPLICATION = "billing";

    private static final String HANDLER = "scan";

    private static final HandlerCapability CAPABILITY = new HandlerCapability("worker-management-v1", RecoveryMode.NONE);

    @TempDir
    Path directory;

    /** 空闲、执行、排空与停止来自真实 Worker；排空未退出时仍占用容量，观察不能提前完成任务。 */
    @Test
    void testWorkerLifecycleRemainsObservableUntilBusinessActuallyExits() throws Exception {
        Path output = directory.resolve("business-result.txt");
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (Session session = new Session(directory.resolve("scheduler"), List.of());
             HttpSchedulerClient client = workerClient(session.port(), APPLICATION)) {
            HandlerBinding<String> binding = new HandlerBinding<>(HANDLER, CAPABILITY, value -> value, (input, execution) -> {
                entered.countDown();
                if (!release.await(15, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("业务处理未获得放行");
                }
                Files.writeString(output, input);
            });
            WindJobWorker worker = new WindJobWorker(client, APPLICATION, client.workerId(), List.of(binding), 1,
                    Duration.ofMillis(50), Duration.ofSeconds(1), Duration.ofMillis(100), Duration.ofMillis(50));
            try {
                worker.start();
                await(() -> hasStatus(session, WorkerPhase.RUNNING, 0));
                JsonNode idle = observation(session);
                assertEquals(MAPPER.valueToTree(CAPABILITY), idle.required("status").required("handlerCapabilities").required(HANDLER));
                assertEquals(1, idle.required("status").required("capacity").asInt());
                String runPath = createAndTrigger(session);
                assertTrue(entered.await(10, TimeUnit.SECONDS), "真实业务应已进入执行");
                await(() -> hasStatus(session, WorkerPhase.RUNNING, 1));
                JsonNode before = result(session.get(runPath), 200);
                String attemptsPath = attemptsPath(session, runPath);
                JsonNode active = result(session.get(attemptsPath), 200);
                assertEquals(1, active.size());
                assertEquals("ACTIVE", active.get(0).required("state").asString());

                worker.shutdown(Duration.ofSeconds(10));
                await(() -> hasStatus(session, WorkerPhase.DRAINING, 1));
                assertFalse(worker.awaitTermination(Duration.ofMillis(100)), "排空阶段不能伪报业务已退出");
                assertEquals(before, result(session.get(runPath), 200));
                assertEquals(active.get(0).required("attemptId"), result(session.get(attemptsPath), 200).get(0).required("attemptId"));
                assertFalse(Files.exists(output));

                release.countDown();
                assertTrue(worker.awaitTermination(Duration.ofSeconds(10)));
                assertTrue(hasStatus(session, WorkerPhase.STOPPED, 0));
                assertEquals("business-input", Files.readString(output));
                assertEquals("SUCCEEDED", result(session.get(runPath), 200).required("state").asString());
                JsonNode finished = result(session.get(attemptsPath), 200);
                assertEquals(1, finished.size());
                assertEquals(active.get(0).required("attemptId"), finished.get(0).required("attemptId"));
                assertEquals("SUCCEEDED", finished.get(0).required("state").asString());
            } finally {
                release.countDown();
                worker.shutdown(Duration.ofSeconds(2));
                assertTrue(worker.awaitTermination(Duration.ofSeconds(10)));
            }
        }
    }

    /** 应用中的斜杠、空格、加号及中文按路径段解码；另一应用的同名实例不能串入。 */
    @Test
    void testEncodedApplicationScopeSeparatesWorkerObservations() throws Exception {
        String application = "billing/业务 +";
        WorkerStatus expected = status(application, "same-worker");
        WorkerStatus other = status("other", "same-worker");
        try (Session session = new Session(directory.resolve("scheduler"), List.of(expected, other))) {
            JsonNode scoped = result(session.get(workers(application)), 200);
            assertEquals(1, scoped.size());
            assertEquals(expected, MAPPER.treeToValue(scoped.get(0).required("status"), WorkerStatus.class));
            JsonNode otherStatus = result(session.get(workers("other")), 200).get(0).required("status");
            assertEquals(other, MAPPER.treeToValue(otherStatus, WorkerStatus.class));
            assertEquals(scoped.get(0).required("status"), result(session.get(workers(application).replace("%2B", "+")), 200).get(0).required("status"));
            assertTrue(result(session.get(workers("missing")), 200).isEmpty());
        }
    }

    /** 默认页大小为 50；排他游标保留空格、加号和完整的 512 个 UTF-16 单元，不漏项或重复。 */
    @Test
    void testExclusivePaginationPreservesFullWorkerIdentity() throws Exception {
        String longest = "w".repeat(510) + "🙂";
        List<String> ids = new ArrayList<>(List.of("node A", "node+A", "node/A", longest, "z-tail"));
        for (int index = 0; index < 51; index++) {
            ids.add("worker-" + index);
        }
        List<String> expected = ids.stream().sorted().toList();
        List<WorkerStatus> initial = new ArrayList<>(ids.stream().map(value -> status(APPLICATION, value)).toList());
        initial.add(status("other", "another-worker"));
        try (Session session = new Session(directory.resolve("scheduler"), initial)) {
            assertEquals(expected.subList(0, 50), workerIds(result(session.get(workers(APPLICATION)), 200)));
            assertEquals(expected, workerIds(result(session.get(workers(APPLICATION) + "?limit=100"), 200)));
            List<String> paged = new ArrayList<>();
            String path = workers(APPLICATION) + "?limit=2";
            while (true) {
                List<String> page = workerIds(result(session.get(path), 200));
                if (page.isEmpty()) {
                    break;
                }
                paged.addAll(page);
                assertTrue(paged.size() <= expected.size(), "游标必须前进，不能重复返回旧页");
                path = workers(APPLICATION) + "?limit=2&afterWorkerId=" + encoded(page.getLast());
            }
            assertEquals(expected, paged);
            assertEquals(List.of("z-tail"), workerIds(result(session.get(workers(APPLICATION) + "?afterWorkerId=" + encoded(longest)), 200)));
            assertEquals(expected.subList(2, 4), workerIds(result(session.get(workers(APPLICATION) + "?limit=2&afterWorkerId=node+A"), 200)));
        }
    }

    /** 重复查询只重新采样存储时间；旧快照不续活，也不更新已授权尝试的租约或运行事实。 */
    @Test
    void testRepeatedQueryPreservesObservationAndExecutionAuthority() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), List.of());
             HttpSchedulerClient client = workerClient(session.port(), APPLICATION)) {
            client.declareHandler(APPLICATION, HANDLER, CAPABILITY);
            String runPath = createAndTrigger(session);
            var assignment = client.claimShards(new ClaimWorkRequest(APPLICATION, client.workerId(), "claim", Map.of(HANDLER, CAPABILITY), 1, true)).getFirst();
            client.startAttempt(assignment.context().attemptId(), client.workerId(), "start");
            client.reportWorkerStatus(status(APPLICATION, client.workerId()));
            String attemptsPath = attemptsPath(session, runPath);
            JsonNode attempt = result(session.get(attemptsPath), 200);
            JsonNode run = result(session.get(runPath), 200);
            JsonNode first = observation(session);
            Instant originalStoreTime = Instant.parse(first.required("storeTime").asString());
            await(() -> Instant.parse(observation(session).required("storeTime").asString()).isAfter(originalStoreTime));
            JsonNode repeated = observation(session);
            assertEquals(first.required("status"), repeated.required("status"));
            assertEquals(first.required("observedAt"), repeated.required("observedAt"));
            assertTrue(Instant.parse(repeated.required("storeTime").asString()).isAfter(originalStoreTime));
            assertEquals(attempt, result(session.get(attemptsPath), 200));
            assertEquals(run, result(session.get(runPath), 200));
        }
    }

    /** 不合法查询明确拒绝；实例集合只读且无子资源，不能把错误请求静默解释为第一页。 */
    @Test
    void testInvalidQueryMethodAndPathAreRejected() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), List.of())) {
            for (String query : List.of("?limit=0", "?limit=-1", "?limit=101", "?limit=no", "?limit=",
                    "?limit=1&limit=2", "?unknown=value", "?afterWorkerId=a&afterWorkerId=b", "?afterWorkerId=",
                    "?afterWorkerId=%20", "?afterWorkerId=%FF", "?afterWorkerId=" + "w".repeat(513),
                    "?afterWorkerId=" + encoded("🙂".repeat(257)))) {
                assertError(session.get(workers(APPLICATION) + query), 400, "REQUEST_CONFLICT");
            }
            for (String method : List.of("POST", "PUT", "DELETE")) {
                HttpResponse<String> response = session.raw(method, workers(APPLICATION), "", null);
                assertError(response, 405, "REQUEST_CONFLICT");
                assertEquals("GET", response.headers().firstValue("Allow").orElseThrow());
            }
            assertError(session.get(workers(APPLICATION) + "/worker"), 404, "NOT_FOUND");
            assertError(session.get(workers(APPLICATION) + "/"), 404, "NOT_FOUND");
            assertError(session.get(workers("a".repeat(257))), 400, "REQUEST_CONFLICT");
            assertTrue(result(session.get(workers(APPLICATION)), 200).isEmpty());
        }
    }

    /** 正式存储关闭后仍经真实 HTTP 显式报告 503，不将不可用伪装成没有 Worker。 */
    @Test
    void testUnavailableStoreDoesNotBecomeEmptyWorkerPage() throws Exception {
        Path database = directory.resolve("scheduler");
        EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(database, MAPPER, new SpringCronScheduleCalculator());
        HttpServer listener = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
        try (var executor = Executors.newFixedThreadPool(2); HttpClient http = HttpClient.newHttpClient()) {
            listener.setExecutor(executor);
            listener.createContext("/management/v1/", new WindJobManagementHttpHandler(new WindJobServer(store, Clock.systemDefaultZone(), Duration.ofSeconds(30))));
            listener.start();
            store.close();
            HttpResponse<String> response = http.send(HttpRequest.newBuilder(uri(listener.getAddress().getPort(), workers(APPLICATION)))
                    .timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
            assertError(response, 503, "UNAVAILABLE");
            assertEquals(Set.of("version", "error"), Set.copyOf(MAPPER.readTree(response.body()).propertyNames()));
            assertFalse(response.body().contains(database.toString()));
        } finally {
            listener.stop(0);
            store.close();
        }
    }

    private static WorkerStatus status(String application, String workerId) {
        return new WorkerStatus(application, workerId, 1, WorkerPhase.RUNNING, 1, 0, Map.of(HANDLER, CAPABILITY));
    }

    private static boolean hasStatus(Session session, WorkerPhase phase, int occupied) throws Exception {
        JsonNode observations = result(session.get(workers(APPLICATION)), 200);
        if (observations.isEmpty()) {
            return false;
        }
        JsonNode status = observations.get(0).required("status");
        return phase.name().equals(status.required("phase").asString()) && occupied == status.required("occupiedCapacity").asInt();
    }

    private static JsonNode observation(Session session) throws Exception {
        JsonNode observations = result(session.get(workers(APPLICATION)), 200);
        assertEquals(1, observations.size());
        return observations.get(0);
    }

    private static List<String> workerIds(JsonNode observations) {
        List<String> result = new ArrayList<>();
        for (JsonNode observation : observations) {
            result.add(observation.required("status").required("workerId").asString());
        }
        return result;
    }

    private static String createAndTrigger(Session session) throws Exception {
        String jobs = "/management/v1/applications/" + APPLICATION + "/jobs";
        ObjectNode request = MAPPER.createObjectNode().put("name", "daily").put("initialState", "ENABLED");
        ObjectNode spec = request.putObject("spec").put("handlerKey", HANDLER).put("parameters", "business-input");
        spec.putNull("schedule");
        spec.putObject("executionPolicy").put("maxAttempts", 1).put("recoveryMode", "NONE")
                .put("retryDelay", "PT0S").put("attemptTimeout", "PT1M").putNull("runTimeout");
        spec.putObject("sharding").put("count", 1).putObject("parameters");
        result(session.post(jobs, request), 200);
        JsonNode run = result(session.post(jobs + "/daily/runs", MAPPER.createObjectNode().put("requestId", "trigger").putNull("parameters")), 202);
        return jobs + "/daily/runs/" + run.required("runId").asString();
    }

    private static String attemptsPath(Session session, String runPath) throws Exception {
        JsonNode shards = result(session.get(runPath + "/shards"), 200);
        assertEquals(1, shards.size());
        return runPath + "/shards/" + shards.get(0).required("workItemId").asString() + "/attempts";
    }

    private static JsonNode result(HttpResponse<String> response, int status) {
        assertEquals(status, response.statusCode(), response.body());
        JsonNode root = MAPPER.readTree(response.body());
        assertEquals(1, root.required("version").asInt());
        return root.required("result");
    }

    private static void assertError(HttpResponse<String> response, int status, String code) {
        assertEquals(status, response.statusCode(), response.body());
        JsonNode root = MAPPER.readTree(response.body());
        assertEquals(1, root.required("version").asInt());
        assertEquals(code, root.required("error").asString());
        assertFalse(root.has("result"));
    }

    private static String workers(String application) {
        return "/management/v1/applications/" + encoded(application) + "/workers";
    }

    private static String encoded(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static URI uri(int port, String path) {
        return URI.create("http://127.0.0.1:" + port + path);
    }

    private static HttpSchedulerClient workerClient(int port, String application) {
        return new HttpSchedulerClient(uri(port, "/worker/v2/"), application, Duration.ofSeconds(5));
    }

    private static void await(Condition condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(12).toNanos();
        while (!condition.test()) {
            assertTrue(System.nanoTime() < deadline, "等待 Worker 管理查询结果超时");
            TimeUnit.MILLISECONDS.sleep(25);
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static final class Session implements AutoCloseable {

        private final WindJobServerHost host;

        private final HttpClient http;

        private Session(Path database, List<WorkerStatus> initial) {
            try (EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(database, MAPPER, new SpringCronScheduleCalculator())) {
                initial.forEach(store::reportWorkerStatus);
            }
            host = WindJobServerHost.start(new WindJobServerOptions(database, "127.0.0.1", 0, 6, Duration.ofSeconds(3)));
            http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        }

        private int port() {
            return host.address().getPort();
        }

        private HttpResponse<String> get(String path) throws Exception {
            return raw("GET", path, "", null);
        }

        private HttpResponse<String> post(String path, ObjectNode body) throws Exception {
            return raw("POST", path, MAPPER.writeValueAsString(body), "application/json");
        }

        private HttpResponse<String> raw(String method, String path, String body, String contentType) throws Exception {
            HttpRequest.Builder request = HttpRequest.newBuilder(uri(port(), path)).timeout(Duration.ofSeconds(5));
            if (contentType != null) {
                request.header("Content-Type", contentType);
            }
            request.method(method, HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        }

        @Override
        public void close() {
            http.close();
            host.close();
        }
    }
}
