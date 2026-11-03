package com.wind.tianshu;

import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.bootstrap.WindJobServerHost;
import com.wind.tianshu.server.bootstrap.WindJobServerOptions;
import com.wind.tianshu.server.http.WindJobManagementHttpHandler;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 管理端通过真实 HTTP 消费正式宿主与文件存储；业务创建、触发及详情不绕过管理接口。
 * 仅不可用案例自行组合监听与已关闭的正式 Store，以验证异常传播，不替换调度规则。
 *
 * @author wuxp
 * @since 2026-11-02
 */
class WindJobManagementHttpTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private static final HandlerCapability CAPABILITY = new HandlerCapability("management-v1", RecoveryMode.NONE);

    private static final String APPLICATION = "billing";

    private static final String HANDLER = "scan";

    @TempDir
    Path directory;

    /** 空库从管理HTTP创建、触发，两个HTTP Worker写业务结果；重开后原请求及执行明细仍可追溯。 */
    @Test
    void testManagementCreatesRunsAndQueriesRealWorkerBusinessAcrossRestart() throws Exception {
        Path database = directory.resolve("scheduler");
        Path output = Files.createDirectory(directory.resolve("business"));
        String job = job(APPLICATION, "daily");
        String runId;
        try (Session session = new Session(database, true);
             HttpSchedulerClient firstClient = workerClient(session.port(), APPLICATION);
             HttpSchedulerClient secondClient = workerClient(session.port(), APPLICATION)) {
            CountDownLatch entered = new CountDownLatch(2);
            CountDownLatch proceed = new CountDownLatch(1);
            HandlerBinding<String> binding = new HandlerBinding<>(HANDLER, CAPABILITY, value -> value, (input, execution) -> {
                entered.countDown();
                if (!proceed.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("业务处理未获得放行");
                }
                execution.checkActive();
                Files.writeString(output.resolve("part-" + execution.context().shardIndex()), input + ":" + execution.context().shardCount());
            });
            WindJobWorker first = worker(firstClient, APPLICATION, binding);
            WindJobWorker second = worker(secondClient, APPLICATION, binding);
            try {
                first.start();
                second.start();
                JsonNode created = result(session.post(jobs(APPLICATION), create("daily", 4, "default")), 200);
                assertEquals(4, created.required("sharding").required("count").asInt());
                JsonNode accepted = result(session.post(job + "/runs", trigger("request", "business")), 202);
                runId = accepted.required("runId").asString();
                assertTrue(entered.await(10, TimeUnit.SECONDS), "两个Worker应并行消费逻辑片");
                assertEquals("OPEN", result(session.get(job + "/runs/" + runId), 200).required("state").asString());
                proceed.countDown();
                await(() -> result(session.get(job + "/runs/" + runId), 200).required("state").asString().equals("SUCCEEDED"));
                verifySucceededDetails(session, job, runId, 4);
                JsonNode replay = result(session.post(job + "/runs", trigger("request", "business")), 202);
                assertEquals(runId, replay.required("runId").asString());
            } finally {
                proceed.countDown();
                first.shutdown(Duration.ofSeconds(2));
                second.shutdown(Duration.ofSeconds(2));
                assertTrue(first.awaitTermination(Duration.ofSeconds(10)));
                assertTrue(second.awaitTermination(Duration.ofSeconds(10)));
            }
        }
        try (Session reopened = new Session(database, false)) {
            JsonNode history = result(reopened.get(job + "/runs"), 200);
            assertEquals(1, history.size());
            assertEquals(runId, history.get(0).required("runId").asString());
            assertEquals(runId, result(reopened.post(job + "/runs", trigger("request", "business")), 202).required("runId").asString());
            verifySucceededDetails(reopened, job, runId, 4);
        }
        for (int index = 0; index < 4; index++) {
            assertEquals("business:4", Files.readString(output.resolve("part-" + index)));
        }
    }

    /** 创建按任务身份和完整配置重放，不需要凭据；不同内容不能覆盖已有配置。 */
    @Test
    void testCreationReplayAndConflictPreserveDefinition() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            ObjectNode request = create("daily", 2, "original");
            JsonNode first = result(session.post(jobs(APPLICATION), request), 200);
            assertEquals(first, result(session.post(jobs(APPLICATION), request), 200));
            assertError(session.post(jobs(APPLICATION), create("daily", 2, "changed")), 409, "REQUEST_CONFLICT");
            assertEquals(first, result(session.get(job(APPLICATION, "daily")), 200));
            assertEquals(1, result(session.get(jobs(APPLICATION)), 200).size());
        }
    }

    /** 并发触发复用同一个请求身份只受理一轮；null默认参数与显式空串不是同一个请求。 */
    @Test
    void testConcurrentTriggerReplaysOneRunAndPreservesParameterIdentity() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true);
             HttpSchedulerClient client = workerClient(session.port(), APPLICATION);
             var pool = Executors.newFixedThreadPool(2)) {
            client.declareHandler(APPLICATION, HANDLER, CAPABILITY);
            result(session.post(jobs(APPLICATION), create("daily", 1, "default")), 200);
            String path = job(APPLICATION, "daily") + "/runs";
            CountDownLatch start = new CountDownLatch(1);
            var left = pool.submit(() -> { start.await(); return session.post(path, trigger("request", null)); });
            var right = pool.submit(() -> { start.await(); return session.post(path, trigger("request", null)); });
            start.countDown();
            JsonNode first = result(left.get(10, TimeUnit.SECONDS), 202);
            JsonNode repeated = result(right.get(10, TimeUnit.SECONDS), 202);
            assertEquals(first.required("runId"), repeated.required("runId"));
            assertEquals("default", first.required("parameters").asString());
            assertEquals(1, result(session.get(path), 200).size());
            assertError(session.post(path, trigger("request", "")), 409, "REQUEST_CONFLICT");
            assertEquals(1, result(session.get(path), 200).size());
        }
    }

    /** 未声明Handler可保存NONE配置但不能受理；暂停定义也不能被HTTP触发绕过。 */
    @Test
    void testMissingCapabilityAndPausedDefinitionCannotBeTriggered() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true);
             HttpSchedulerClient client = workerClient(session.port(), APPLICATION)) {
            result(session.post(jobs(APPLICATION), create("daily", 1, "input")), 200);
            String path = job(APPLICATION, "daily") + "/runs";
            assertError(session.post(path, trigger("request", null)), 409, "STATE_CONFLICT");
            assertEquals(0, result(session.get(path), 200).size());
            client.declareHandler(APPLICATION, HANDLER, CAPABILITY);
            assertNotNull(result(session.post(path, trigger("request", null)), 202).required("runId"));
            ObjectNode paused = create("paused", 1, "input").put("initialState", "PAUSED");
            result(session.post(jobs(APPLICATION), paused), 200);
            assertError(session.post(job(APPLICATION, "paused") + "/runs", trigger("request", null)), 409, "STATE_CONFLICT");
            assertEquals(0, result(session.get(job(APPLICATION, "paused") + "/runs"), 200).size());
        }
    }

    /** HTTP中的Cron配置进入已有计划驱动，按指定时区建立运行而不要求另一个任务配置入口。 */
    @Test
    void testScheduleConfigurationDrivesAutomaticRun() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true);
             HttpSchedulerClient client = workerClient(session.port(), APPLICATION)) {
            client.declareHandler(APPLICATION, HANDLER, CAPABILITY);
            ObjectNode request = create("scheduled", 1, "input");
            ((ObjectNode) request.required("spec")).putObject("schedule")
                    .put("cron", "* * * * * *").put("zoneId", "Asia/Shanghai").put("misfirePolicy", "FIRE_ONCE");
            JsonNode definition = result(session.post(jobs(APPLICATION), request), 200);
            assertEquals("Asia/Shanghai", definition.required("schedule").required("zoneId").asString());
            String path = job(APPLICATION, "scheduled") + "/runs";
            await(() -> !result(session.get(path), 200).isEmpty());
            JsonNode run = result(session.get(path), 200).get(0);
            assertEquals("scheduled", run.required("jobKey").required("name").asString());
            assertEquals(definition.required("schedule"), run.required("schedule"));
            assertEquals(1, result(session.get(path), 200).size());
        }
    }

    /** Run和Shard必须属于URI中的应用及父资源；UUID正确也不能查询另一任务或另一轮的明细。 */
    @Test
    void testParentResourceScopeIsVerifiedForRunsShardsAndAttempts() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true);
             HttpSchedulerClient first = workerClient(session.port(), APPLICATION);
             HttpSchedulerClient other = workerClient(session.port(), "other-app")) {
            first.declareHandler(APPLICATION, HANDLER, CAPABILITY);
            other.declareHandler("other-app", HANDLER, CAPABILITY);
            result(session.post(jobs(APPLICATION), create("one", 1, "secret-one")), 200);
            result(session.post(jobs(APPLICATION), create("two", 1, "secret-two")), 200);
            result(session.post(jobs("other-app"), create("one", 1, "secret-other")), 200);
            String firstRun = result(session.post(job(APPLICATION, "one") + "/runs", trigger("first", null)), 202).required("runId").asString();
            String secondRun = result(session.post(job(APPLICATION, "two") + "/runs", trigger("second", null)), 202).required("runId").asString();
            String firstPath = job(APPLICATION, "one") + "/runs/" + firstRun;
            String secondPath = job(APPLICATION, "two") + "/runs/" + secondRun;
            String work = result(session.get(firstPath + "/shards"), 200).get(0).required("workItemId").asString();
            assertError(session.get(job("other-app", "one") + "/runs/" + firstRun), 404, "NOT_FOUND");
            assertError(session.get(job(APPLICATION, "two") + "/runs/" + firstRun), 404, "NOT_FOUND");
            assertError(session.get(secondPath + "/shards/" + work), 404, "NOT_FOUND");
            assertError(session.get(secondPath + "/shards/" + work + "/attempts"), 404, "NOT_FOUND");
            assertEquals(0, result(session.get(firstPath + "/shards/" + work + "/attempts"), 200).size());
            assertEquals(2, result(session.get(jobs(APPLICATION)), 200).size());
            assertEquals(1, result(session.get(jobs("other-app")), 200).size());
        }
    }

    /** 路径分段只解码一次，斜杠/百分号/加号和补充Unicode名称均保持原身份；游标沿Java顺序排他。 */
    @Test
    void testEncodedIdentityAndCursorPaginationKeepExactNames() throws Exception {
        String app = "应用+/x%2F";
        List<String> names = List.of("A", "a ", "a+b", "x/y", "%2F", "作业😀");
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            for (String name : names) {
                result(session.post(jobs(app), create(name, 1, "input")), 200);
                assertEquals(name, result(session.get(job(app, name)), 200).required("key").required("name").asString());
            }
            String plusLiteralPath = job(app, "a+b").replace("a%2Bb", "a+b");
            assertEquals("a+b", result(session.get(plusLiteralPath), 200).required("key").required("name").asString());
            List<String> observed = new ArrayList<>();
            String cursor = null;
            for (int page = 0; page < 8; page++) {
                String query = "?limit=2";
                if (cursor != null) {
                    query += "&afterName=" + encoded(cursor);
                }
                JsonNode result = result(session.get(jobs(app) + query), 200);
                if (result.isEmpty()) {
                    break;
                }
                for (JsonNode row : result) {
                    observed.add(row.required("key").required("name").asString());
                }
                cursor = observed.getLast();
            }
            assertEquals(names.stream().sorted(Comparator.naturalOrder()).toList(), observed);
        }
    }

    /** 未知/重复/类型错误/缺失字段在写入前被拒绝，嵌套策略不能借JSON默认值改变调度语义。 */
    @Test
    void testMalformedCreateRequestsNeverPersistPartialDefinitions() throws Exception {
        List<String> malformed = new ArrayList<>();
        String valid = MAPPER.writeValueAsString(create("daily", 1, "input"));
        malformed.add(valid.substring(0, valid.length() - 1));
        malformed.add(valid.replace("\"name\":\"daily\"", "\"name\":\"daily\",\"name\":\"other\""));
        malformed.add(valid.replace("\"initialState\":\"ENABLED\"", "\"initialState\":\"ENABLED\",\"unknown\":1"));
        malformed.add(valid.replace("\"maxAttempts\":1", "\"maxAttempts\":1,\"replaySafe\":false"));
        malformed.add(valid.replace("\"maxAttempts\":1", "\"maxAttempts\":\"1\""));
        malformed.add(valid.replace("\"schedule\":null,", ""));
        malformed.add(valid.replace("\"runTimeout\":null", "\"runTimeout\":false"));
        malformed.add(valid.replace("\"count\":1", "\"count\":1.5"));
        malformed.add("[]");
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            for (String json : malformed) {
                assertError(session.raw("POST", jobs(APPLICATION), json, "application/json"), 400, "REQUEST_CONFLICT");
                assertEquals(0, result(session.get(jobs(APPLICATION)), 200).size());
            }
        }
    }

    /** HTTP片数/请求体限制分别为400/413，核心单片输入拒绝映射409；各类拒绝均不能留下定义或截断参数。 */
    @Test
    void testRequestAndShardingBudgetsRejectWithoutWrites() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            assertError(session.post(jobs(APPLICATION), create("huge", 1025, "input")), 400, "REQUEST_CONFLICT");
            assertError(session.post(jobs(APPLICATION), create("input", 1, "a".repeat(128 * 1024))), 409, "REQUEST_CONFLICT");
            String oversized = "{\"padding\":\"" + "x".repeat(1024 * 1024) + "\"}";
            assertError(session.raw("POST", jobs(APPLICATION), oversized, "application/json"), 413, "REQUEST_CONFLICT");
            assertEquals(0, result(session.get(jobs(APPLICATION)), 200).size());
        }
    }

    /** 新HTTP身份只接收合法Unicode并遵循256单元上限；业务参数中的孤立代理项仍保持原文。 */
    @Test
    void testHttpIdentityBoundaryDoesNotNormalizeBusinessParameters() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            ObjectNode malformed = create("valid", 1, "input");
            String json = MAPPER.writeValueAsString(malformed).replace("\"name\":\"valid\"", "\"name\":\"bad\\ud800\"");
            assertError(session.raw("POST", jobs(APPLICATION), json, "application/json"), 400, "REQUEST_CONFLICT");
            assertError(session.post(jobs(APPLICATION), create("x".repeat(257), 1, "input")), 400, "REQUEST_CONFLICT");
            assertError(session.get("/management/v1/applications/%C3%28/jobs"), 400, "REQUEST_CONFLICT");
            String parameter = "business-\uD800";
            String request = MAPPER.writeValueAsString(create("parameters", 1, "placeholder")).replace("placeholder", "business-\\ud800");
            JsonNode created = result(session.raw("POST", jobs(APPLICATION), request, "application/json"), 200);
            assertEquals(parameter, created.required("parameters").asString());
            assertEquals(parameter, result(session.get(job(APPLICATION, "parameters")), 200).required("parameters").asString());
        }
    }

    /** 查询参数与方法按资源约束解释，坏limit/重复游标/未知字段不能静默变成默认查询。 */
    @Test
    void testQueryMethodAndMediaFailuresRemainExplicit() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            for (String query : List.of("?limit=0", "?limit=101", "?limit=1&limit=2", "?unknown=value", "?afterName=x&afterName=y")) {
                assertError(session.get(jobs(APPLICATION) + query), 400, "REQUEST_CONFLICT");
            }
            assertError(session.raw("POST", jobs(APPLICATION), MAPPER.writeValueAsString(create("daily", 1, "input")), "text/plain"), 415, "REQUEST_CONFLICT");
            HttpResponse<String> method = session.raw("DELETE", jobs(APPLICATION), "", null);
            assertEquals(405, method.statusCode());
            assertTrue(method.headers().firstValue("Allow").orElseThrow().contains("GET"));
            assertError(session.get(job(APPLICATION, "missing")), 404, "NOT_FOUND");
            assertEquals(0, result(session.get(jobs(APPLICATION)), 200).size());
        }
    }

    /** 各条定义合法但整页响应超过预算时明确失败；缩小limit可继续读取，不截断或返回假空页。 */
    @Test
    void testOversizedResponseRequiresSmallerPageWithoutLosingDefinitions() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            String parameters = "x".repeat(124 * 1024);
            for (int index = 0; index < 9; index++) {
                result(session.post(jobs(APPLICATION), create("job-" + index, 1, parameters)), 200);
            }
            assertError(session.get(jobs(APPLICATION) + "?limit=100"), 503, "UNAVAILABLE");
            JsonNode first = result(session.get(jobs(APPLICATION) + "?limit=1"), 200);
            assertEquals(1, first.size());
            assertEquals(parameters, first.get(0).required("parameters").asString());
            assertEquals("job-0", first.get(0).required("key").required("name").asString());
            JsonNode second = result(session.get(jobs(APPLICATION) + "?limit=1&afterName=job-0"), 200);
            assertEquals("job-1", second.get(0).required("key").required("name").asString());
        }
    }

    /** 存储不可用必须经HTTP报告503，不能伪装成不存在、空页或暴露原始异常。 */
    @Test
    void testUnavailableStoreDoesNotBecomeEmptyResult() throws Exception {
        Path data = directory.resolve("scheduler");
        EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(data, MAPPER, new SpringCronScheduleCalculator());
        HttpServer listener = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
        try (var executor = Executors.newFixedThreadPool(2); HttpClient http = HttpClient.newHttpClient()) {
            listener.setExecutor(executor);
            listener.createContext("/management/v1/", new WindJobManagementHttpHandler(new WindJobServer(store, Clock.systemDefaultZone(), Duration.ofSeconds(30))));
            listener.start();
            store.close();
            HttpResponse<String> response = http.send(HttpRequest.newBuilder(uri(listener.getAddress().getPort(), jobs(APPLICATION)))
                    .timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
            assertError(response, 503, "UNAVAILABLE");
            assertEquals(Set.of("version", "error"), Set.copyOf(MAPPER.readTree(response.body()).propertyNames()));
            assertFalse(response.body().contains(data.toString()));
        } finally {
            listener.stop(0);
            store.close();
        }
    }

    private static void verifySucceededDetails(Session session, String job, String runId, int count) throws Exception {
        JsonNode shards = result(session.get(job + "/runs/" + runId + "/shards"), 200);
        assertEquals(count, shards.size());
        for (JsonNode shard : shards) {
            assertEquals("SUCCEEDED", shard.required("state").asString());
            String workId = shard.required("workItemId").asString();
            String shardPath = job + "/runs/" + runId + "/shards/" + workId;
            assertEquals(shard, result(session.get(shardPath), 200));
            JsonNode attempts = result(session.get(shardPath + "/attempts?afterAttemptNumber=0&limit=1"), 200);
            assertEquals(1, attempts.size());
            assertEquals(workId, attempts.get(0).required("workItemId").asString());
            assertEquals("SUCCEEDED", attempts.get(0).required("state").asString());
            assertEquals(0, result(session.get(shardPath + "/attempts?afterAttemptNumber=1&limit=1"), 200).size());
        }
        JsonNode page = result(session.get(job + "/runs/" + runId + "/shards?limit=1"), 200);
        String first = page.get(0).required("workItemId").asString();
        JsonNode next = result(session.get(job + "/runs/" + runId + "/shards?limit=100&afterWorkItemId=" + encoded(first)), 200);
        assertEquals(count - 1, next.size());
    }

    private static ObjectNode create(String name, int shards, String parameters) {
        ObjectNode root = MAPPER.createObjectNode().put("name", name).put("initialState", "ENABLED");
        ObjectNode spec = root.putObject("spec").put("handlerKey", HANDLER).put("parameters", parameters);
        spec.putNull("schedule");
        ObjectNode policy = spec.putObject("executionPolicy").put("maxAttempts", 1).put("recoveryMode", "NONE")
                .put("retryDelay", "PT0S").put("attemptTimeout", "PT1M");
        policy.putNull("runTimeout");
        spec.putObject("sharding").put("count", shards).putObject("parameters");
        return root;
    }

    private static ObjectNode trigger(String request, String parameters) {
        ObjectNode root = MAPPER.createObjectNode().put("requestId", request);
        if (parameters == null) {
            root.putNull("parameters");
        } else {
            root.put("parameters", parameters);
        }
        return root;
    }

    private static JsonNode result(HttpResponse<String> response, int expectedStatus) {
        assertEquals(expectedStatus, response.statusCode(), response.body());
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

    private static String jobs(String application) {
        return "/management/v1/applications/" + encoded(application) + "/jobs";
    }

    private static String job(String application, String name) {
        return jobs(application) + "/" + encoded(name);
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

    private static WindJobWorker worker(HttpSchedulerClient client, String application, HandlerBinding<?> binding) {
        return new WindJobWorker(client, application, client.workerId(), List.of(binding), 1,
                Duration.ofMillis(50), Duration.ofSeconds(5), Duration.ofMillis(100));
    }

    /** 轮询公开状态直到可观察业务完成，不用固定等待时间推断执行顺序。 */
    private static void await(Condition condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(12).toNanos();
        while (!condition.test()) {
            assertTrue(System.nanoTime() < deadline, "等待管理HTTP外显结果超时");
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

        private Session(Path database, boolean initialize) {
            if (initialize) {
                try (EmbeddedSchedulerStore ignored = EmbeddedSchedulerStore.create(database, MAPPER, new SpringCronScheduleCalculator())) {
                    // 仅初始化空库；任务全部由本测试中的管理HTTP创建。
                }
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

        private HttpResponse<String> post(String path, ObjectNode value) throws Exception {
            return raw("POST", path, MAPPER.writeValueAsString(value), "application/json");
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
