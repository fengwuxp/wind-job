package com.wind.tianshu;

import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.exception.WindJobFailureException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.bootstrap.WindJobServerHost;
import com.wind.tianshu.server.bootstrap.WindJobServerOptions;
import com.wind.tianshu.server.http.WindJobManagementHttpHandler;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.AcceptJobRunRequest;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.JobWorkInput;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.InputStream;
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
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 人工核实管理 HTTP 的真实宿主、文件 Store 与 Worker 行为；不从数据库预填核实后的状态。
 * 业务后验确认、旧执行风险和原调度历史各自保持，历史读取与请求重放不产生新的执行。
 *
 * @author wuxp
 * @since 2026-11-05
 */
class WorkItemResolutionHttpTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final String APPLICATION = "billing";
    private static final String JOBS = "/management/v1/applications/" + APPLICATION + "/jobs";
    private static final HandlerCapability CAPABILITY = new HandlerCapability("resolution-http-v1", RecoveryMode.NONE);
    private static final Duration LEASE = Duration.ofSeconds(30);

    @TempDir
    Path directory;

    /** 真实业务写入后结果未知，HTTP 后验确认及更正均不改写原 Run、Attempt 或业务输出。 */
    @Test
    void testRealWorkerConfirmationAndRiskReleasePreserveExecutionFacts() throws Exception {
        Path output = directory.resolve("business-result.txt");
        try (Session session = new Session(directory.resolve("scheduler"), true);
             HttpSchedulerClient client = session.workerClient()) {
            HandlerBinding<String> binding = new HandlerBinding<>("scan", CAPABILITY, value -> value, (input, execution) -> {
                Files.writeString(output, execution.context().runId() + ":" + input);
                throw new WindJobFailureException(WindJobFailureException.Kind.UNCONFIRMED, "完成确认不可用");
            });
            WindJobWorker worker = new WindJobWorker(client, APPLICATION, client.workerId(), List.of(binding), 1,
                    Duration.ofMillis(40), Duration.ofSeconds(1), Duration.ofMillis(100));
            Target target;
            try {
                worker.start();
                String runPath = createRun(session, "日报 / +");
                await(() -> result(session.get(runPath), 200).required("state").asString().equals("UNKNOWN"));
                target = target(session, runPath);
            } finally {
                worker.shutdown(Duration.ofSeconds(2));
                assertTrue(worker.awaitTermination(Duration.ofSeconds(10)));
            }
            JsonNode run = result(session.get(target.runPath()), 200);
            JsonNode original = result(session.get(target.workPath()), 200);
            JsonNode attempts = result(session.get(target.attemptsPath()), 200);
            assertEquals(run.required("runId").asString() + ":business-input", Files.readString(output));
            assertEquals("UNCONFIRMED", attempts.get(0).required("state").asString());

            ObjectNode first = resolution(original, "first", "CONFIRM_SUCCEEDED", "business-row#v1");
            JsonNode confirmed = result(session.post(target.resolutionsPath(), first), 200);
            assertEquals("UNKNOWN", confirmed.required("state").asString());
            assertTrue(confirmed.required("unresolvedExecution").asBoolean());
            JsonNode safe = result(session.post(target.resolutionsPath(), resolution(confirmed, "safe", "CONFIRM_EXECUTION_SAFE", "isolation#v1")), 200);
            assertFalse(safe.required("unresolvedExecution").asBoolean());
            JsonNode corrected = result(session.post(target.resolutionsPath(), resolution(safe, "correction", "CONFIRM_FAILED", "business-row#v2")), 200);
            assertEquals("UNKNOWN", corrected.required("state").asString());
            assertFalse(corrected.required("unresolvedExecution").asBoolean());
            assertEquals(confirmed, result(session.post(target.resolutionsPath(), first), 200));
            assertEquals(corrected, result(session.get(target.workPath()), 200));
            assertEquals(run, result(session.get(target.runPath()), 200));
            assertEquals(attempts, result(session.get(target.attemptsPath()), 200));
            assertEquals(run.required("runId").asString() + ":business-input", Files.readString(output));
            JsonNode history = result(session.get(target.resolutionsPath()), 200);
            assertEquals(List.of("CONFIRM_SUCCEEDED", "CONFIRM_EXECUTION_SAFE", "CONFIRM_FAILED"), actions(history));
            JsonNode expectedRequest = MAPPER.readTree(MAPPER.writeValueAsString(first.deepCopy().put("workItemId", target.workId())));
            assertEquals(expectedRequest, history.get(0).required("request"));
            assertEquals(confirmed, history.get(0).required("result"));
        }
    }

    /** 放弃读取已提交响应，后续变化和宿主重开后仍按原身份回放；默认50条与版本游标不漏不重。 */
    @Test
    void testDiscardedResponseReplaysAcrossRestartAndHistoryPages() throws Exception {
        Path database = directory.resolve("scheduler");
        Target target;
        ObjectNode first;
        JsonNode accepted;
        JsonNode latest;
        JsonNode firstRecord;
        try (Session session = new Session(database, true)) {
            target = unknown(session, "history");
            JsonNode original = result(session.get(target.workPath()), 200);
            first = resolution(original, "lost-response", "CONFIRM_SUCCEEDED", "case#v1");
            session.discardResult(target.resolutionsPath(), first);
            accepted = result(session.get(target.workPath()), 200);
            firstRecord = result(session.get(target.resolutionsPath()), 200).get(0);
            latest = accepted;
            for (int index = 0; index < 51; index++) {
                latest = result(session.post(target.resolutionsPath(), resolution(latest, "reconfirm-" + index,
                        "CONFIRM_SUCCEEDED", "case#v1")), 200);
            }
            latest = result(session.post(target.resolutionsPath(), resolution(latest, "correct", "CONFIRM_FAILED", "case#v2")), 200);
        }
        try (Session reopened = new Session(database, false)) {
            assertEquals(accepted, result(reopened.post(target.resolutionsPath(), first), 200));
            assertEquals(latest, result(reopened.get(target.workPath()), 200));
            JsonNode page = result(reopened.get(target.resolutionsPath()), 200);
            assertEquals(50, page.size());
            assertEquals(firstRecord, page.get(0));
            long after = page.get(49).required("result").required("version").asLong();
            JsonNode remaining = result(reopened.get(target.resolutionsPath() + "?afterVersion=" + after + "&limit=100"), 200);
            assertEquals(3, remaining.size());
            assertTrue(remaining.get(0).required("result").required("version").asLong() > after);
            assertEquals(latest, remaining.get(2).required("result"));
            assertEquals("CONFIRM_FAILED", remaining.get(2).required("request").required("action").asString());
            assertTrue(result(reopened.get(target.resolutionsPath() + "?afterVersion=" + latest.required("version").asLong()), 200).isEmpty());
            assertEquals(53, result(reopened.get(target.resolutionsPath() + "?limit=100"), 200).size());
            assertEquals("UNKNOWN", result(reopened.get(target.runPath()), 200).required("state").asString());
            assertEquals(1, result(reopened.get(target.attemptsPath()), 200).size());
        }
    }

    /** 旧版本、同身份改内容和同依据改判都由原子规则拒绝，不追加处置或改写已确认事实。 */
    @Test
    void testResolutionConflictsDoNotModifyWorkOrAudit() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            Target target = unknown(session, "conflicts");
            JsonNode original = result(session.get(target.workPath()), 200);
            ObjectNode first = resolution(original, "first", "CONFIRM_SUCCEEDED", "case#v1");
            JsonNode confirmed = result(session.post(target.resolutionsPath(), first), 200);
            JsonNode history = result(session.get(target.resolutionsPath()), 200);
            assertError(session.post(target.resolutionsPath(), first.deepCopy().put("reason", "changed")), 409, "REQUEST_CONFLICT");
            assertError(session.post(target.resolutionsPath(), resolution(original, "stale", "CONFIRM_FAILED", "case#v2")), 409, "STATE_CONFLICT");
            assertError(session.post(target.resolutionsPath(), resolution(confirmed, "same-evidence", "CONFIRM_FAILED", "case#v1")), 409, "STATE_CONFLICT");
            assertError(session.post(target.resolutionsPath(), resolution(confirmed, "empty-evidence", "CONFIRM_FAILED", " ")), 409, "STATE_CONFLICT");
            assertError(session.post(target.resolutionsPath(), resolution(confirmed, "retry", "RETRY", "case#v2")), 409, "STATE_CONFLICT");
            assertEquals(confirmed, result(session.get(target.workPath()), 200));
            assertEquals(history, result(session.get(target.resolutionsPath()), 200));
        }
    }

    /** 应用、任务、运行和工作逐层核对；错用父路径的读取与提交均404且不能泄漏或修改原处置。 */
    @Test
    void testParentScopeRejectsReadsAndWritesWithoutChangingFacts() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            Target first = unknown(session, "first");
            Target second = unknown(session, "second");
            JsonNode original = result(session.get(first.workPath()), 200);
            ObjectNode request = resolution(original, "verify", "CONFIRM_SUCCEEDED", "case#v1");
            JsonNode accepted = result(session.post(first.resolutionsPath(), request), 200);
            JsonNode history = result(session.get(first.resolutionsPath()), 200);
            for (String wrong : List.of(first.resolutionsPath().replace("/applications/billing/", "/applications/other/"),
                    first.resolutionsPath().replace("/jobs/first/", "/jobs/second/"),
                    second.runPath() + "/shards/" + first.workId() + "/resolutions",
                    first.runPath() + "/shards/" + second.workId() + "/resolutions")) {
                assertError(session.get(wrong), 404, "NOT_FOUND");
                assertError(session.post(wrong, request), 404, "NOT_FOUND");
            }
            assertEquals(accepted, result(session.get(first.workPath()), 200));
            assertEquals(history, result(session.get(first.resolutionsPath()), 200));
            assertTrue(result(session.get(second.resolutionsPath()), 200).isEmpty());
        }
    }

    /** 旧工作只经公开存储协议形成BLOCKED；HTTP确认、风险解除后重试与放弃仍沿原规则执行。 */
    @Test
    void testLegacyBlockedActionsUseExistingSchedulerRules() throws Exception {
        Path database = directory.resolve("scheduler");
        List<Target> targets = new ArrayList<>();
        try (EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(database, MAPPER, new SpringCronScheduleCalculator())) {
            store.declareHandler(APPLICATION, "scan", CAPABILITY);
            for (String name : List.of("legacy-confirm", "legacy-retry", "legacy-abandon")) {
                var key = new JobKey(APPLICATION, name);
                var policy = new ExecutionPolicy(2, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(2), null);
                var definition = store.createJob(key, "scan", "input", policy, JobDefinitionState.ENABLED);
                var run = store.acceptRun(new AcceptJobRunRequest(definition, "legacy", Instant.EPOCH, List.of(new JobWorkInput("work", "input"))));
                var assignment = store.claim(new ClaimWorkRequest(APPLICATION, "legacy-worker", "claim-" + name, Map.of("scan", CAPABILITY), 1), LEASE).getFirst();
                store.reportAttempt(new ReportExecutionRequest(assignment.context().attemptId(), "legacy-worker", ExecutionOutcome.UNCONFIRMED, "未确认"));
                assertEquals("BLOCKED", store.findWorkItem(assignment.context().workItemId()).state().name());
                targets.add(new Target(JOBS + "/" + name + "/runs/" + run.runId(), assignment.context().workItemId()));
            }
        }
        try (Session session = new Session(database, false)) {
            for (int index = 0; index < targets.size(); index++) {
                Target target = targets.get(index);
                JsonNode attempts = result(session.get(target.attemptsPath()), 200);
                JsonNode work = result(session.get(target.workPath()), 200);
                if (index == 1) {
                    work = result(session.post(target.resolutionsPath(), resolution(work, "safe", "CONFIRM_EXECUTION_SAFE", "isolated")), 200);
                }
                String action = List.of("CONFIRM_SUCCEEDED", "RETRY", "ABANDON").get(index);
                String expected = List.of("SUCCEEDED", "READY", "ABANDONED").get(index);
                JsonNode resolved = result(session.post(target.resolutionsPath(), resolution(work, "resolve", action, "case-1")), 200);
                assertEquals(expected, resolved.required("state").asString());
                assertEquals(attempts, result(session.get(target.attemptsPath()), 200));
                assertEquals(index != 1, resolved.required("unresolvedExecution").asBoolean());
                JsonNode history = result(session.get(target.resolutionsPath()), 200);
                assertEquals(action, history.get(history.size() - 1).required("request").required("action").asString());
            }
        }
    }

    /** 解析错误不进入核实规则；限定方法、字段、身份和分页，错误不能默认为空历史或第一页。 */
    @Test
    void testMalformedResolutionRequestsAreRejected() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            Target target = unknown(session, "invalid");
            JsonNode work = result(session.get(target.workPath()), 200);
            ObjectNode valid = resolution(work, "verify", "CONFIRM_SUCCEEDED", "case#v1");
            ObjectNode missing = valid.deepCopy();
            missing.remove("evidence");
            for (ObjectNode invalid : List.of(valid.deepCopy().put("workItemId", target.workId()),
                    valid.deepCopy().put("expectedVersion", "1"), valid.deepCopy().put("expectedVersion", 1.5),
                    valid.deepCopy().put("action", "UNKNOWN"), valid.deepCopy().putNull("action"),
                    valid.deepCopy().put("operatorId", ""), valid.deepCopy().put("requestId", "r".repeat(257)),
                    valid.deepCopy().putNull("evidence"), missing)) {
                assertError(session.post(target.resolutionsPath(), invalid), 400, "REQUEST_CONFLICT");
            }
            String duplicate = MAPPER.writeValueAsString(valid).replace("\"evidence\":", "\"action\":\"CONFIRM_FAILED\",\"evidence\":");
            assertError(session.raw("POST", target.resolutionsPath(), duplicate, "application/json"), 400, "REQUEST_CONFLICT");
            assertError(session.raw("POST", target.resolutionsPath(), MAPPER.writeValueAsString(valid), "text/plain"), 415, "REQUEST_CONFLICT");
            assertError(session.post(target.resolutionsPath() + "?limit=1", valid), 400, "REQUEST_CONFLICT");
            for (String query : List.of("?afterVersion=-1", "?afterVersion=", "?afterVersion=9223372036854775808",
                    "?afterVersion=1&afterVersion=2", "?limit=0", "?limit=101", "?limit=1&limit=2", "?unknown=1")) {
                assertError(session.get(target.resolutionsPath() + query), 400, "REQUEST_CONFLICT");
            }
            for (String method : List.of("PUT", "DELETE")) {
                HttpResponse<String> response = session.raw(method, target.resolutionsPath(), "", null);
                assertError(response, 405, "REQUEST_CONFLICT");
                assertEquals("GET, POST", response.headers().firstValue("Allow").orElseThrow());
            }
            assertError(session.get(target.resolutionsPath() + "/extra"), 404, "NOT_FOUND");
            assertTrue(result(session.get(target.resolutionsPath() + "?afterVersion=2147483648"), 200).isEmpty());
            assertEquals(work, result(session.get(target.workPath()), 200));
            assertTrue(result(session.get(target.resolutionsPath()), 200).isEmpty());
        }
    }

    /** 正式Store不可用仍返回503，不能把核实历史或命令失败伪装成无记录或接受成功。 */
    @Test
    void testUnavailableStoreIsReportedForHistoryAndResolution() throws Exception {
        Path database = directory.resolve("scheduler");
        EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(database, MAPPER, new SpringCronScheduleCalculator());
        HttpServer listener = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
        try (var executor = Executors.newFixedThreadPool(2); HttpClient http = HttpClient.newHttpClient()) {
            listener.setExecutor(executor);
            listener.createContext("/management/v1/", new WindJobManagementHttpHandler(new WindJobServer(store, Clock.systemDefaultZone(), LEASE)));
            listener.start();
            store.close();
            URI uri = URI.create("http://127.0.0.1:" + listener.getAddress().getPort() + JOBS + "/daily/runs/run/shards/work/resolutions");
            ObjectNode body = MAPPER.createObjectNode().put("expectedVersion", 1).put("requestId", "verify").put("action", "CONFIRM_SUCCEEDED")
                    .put("operatorId", "operator").put("reason", "核实").put("evidence", "case#v1");
            for (String method : List.of("GET", "POST")) {
                HttpRequest.Builder request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5));
                if (method.equals("POST")) {
                    request.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(body)));
                }
                HttpResponse<String> response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
                assertError(response, 503, "UNAVAILABLE");
                assertEquals(Set.of("version", "error"), Set.copyOf(MAPPER.readTree(response.body()).propertyNames()));
                assertFalse(response.body().contains(database.toString()));
            }
        } finally {
            listener.stop(0);
            store.close();
        }
    }

    private static Target unknown(Session session, String name) throws Exception {
        try (HttpSchedulerClient client = session.workerClient()) {
            client.declareHandler(APPLICATION, "scan", CAPABILITY);
            String runPath = createRun(session, name);
            var assignment = client.claimShards(new ClaimWorkRequest(APPLICATION, client.workerId(), "claim-" + name,
                    Map.of("scan", CAPABILITY), 1, true)).getFirst();
            client.startAttempt(assignment.context().attemptId(), client.workerId(), "start");
            client.report(new ReportExecutionRequest(assignment.context().attemptId(), client.workerId(), ExecutionOutcome.UNCONFIRMED, "未确认"));
            assertEquals("UNKNOWN", result(session.get(runPath), 200).required("state").asString());
            return target(session, runPath);
        }
    }

    private static String createRun(Session session, String name) throws Exception {
        ObjectNode body = MAPPER.createObjectNode().put("name", name).put("initialState", "ENABLED");
        ObjectNode spec = body.putObject("spec").put("handlerKey", "scan").put("parameters", "business-input");
        spec.putObject("executionPolicy").put("maxAttempts", 1).put("recoveryMode", "NONE")
                .put("retryDelay", "PT0S").put("attemptTimeout", "PT2M").putNull("runTimeout");
        spec.putObject("sharding").put("count", 1).putObject("parameters");
        spec.putNull("schedule");
        result(session.post(JOBS, body), 200);
        String job = JOBS + "/" + URLEncoder.encode(name, StandardCharsets.UTF_8).replace("+", "%20");
        JsonNode run = result(session.post(job + "/runs", MAPPER.createObjectNode().put("requestId", "trigger").putNull("parameters")), 202);
        return job + "/runs/" + run.required("runId").asString();
    }

    private static Target target(Session session, String runPath) throws Exception {
        JsonNode works = result(session.get(runPath + "/shards"), 200);
        assertEquals(1, works.size());
        return new Target(runPath, works.get(0).required("workItemId").asString());
    }

    private static ObjectNode resolution(JsonNode work, String requestId, String action, String evidence) {
        return MAPPER.createObjectNode().put("expectedVersion", work.required("version").asLong()).put("requestId", requestId)
                .put("action", action).put("reason", "人工核实业务记录").put("evidence", evidence).put("operatorId", "operator");
    }

    private static List<String> actions(JsonNode history) {
        List<String> actions = new ArrayList<>();
        for (JsonNode item : history) {
            actions.add(item.required("request").required("action").asString());
        }
        return actions;
    }

    private static JsonNode result(HttpResponse<String> response, int expected) {
        assertEquals(expected, response.statusCode(), response.body());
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

    private static void await(Condition condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(12).toNanos();
        while (!condition.test()) {
            assertTrue(System.nanoTime() < deadline, "等待核实HTTP业务结果超时");
            TimeUnit.MILLISECONDS.sleep(25);
        }
    }

    private record Target(String runPath, String workId) {
        private String workPath() {
            return runPath + "/shards/" + workId;
        }

        private String resolutionsPath() {
            return workPath() + "/resolutions";
        }

        private String attemptsPath() {
            return workPath() + "/attempts";
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static final class Session implements AutoCloseable {
        private final WindJobServerHost host;
        private final HttpClient http;

        private Session(Path data, boolean initialize) {
            if (initialize) {
                try (EmbeddedSchedulerStore ignored = EmbeddedSchedulerStore.create(data, MAPPER, new SpringCronScheduleCalculator())) {
                    // 初始化空库；正式任务与核实均经管理HTTP进入。
                }
            }
            host = WindJobServerHost.start(new WindJobServerOptions(data, "127.0.0.1", 0, 6, Duration.ofSeconds(3)));
            http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        }

        private URI uri(String path) {
            return URI.create("http://127.0.0.1:" + host.address().getPort() + path);
        }

        private HttpSchedulerClient workerClient() {
            return new HttpSchedulerClient(uri("/worker/v2/"), APPLICATION, Duration.ofSeconds(5));
        }

        private HttpResponse<String> get(String path) throws Exception {
            return raw("GET", path, "", null);
        }

        private HttpResponse<String> post(String path, ObjectNode body) throws Exception {
            return raw("POST", path, MAPPER.writeValueAsString(body), "application/json");
        }

        private HttpResponse<String> raw(String method, String path, String body, String contentType) throws Exception {
            HttpRequest.Builder request = HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(5));
            if (contentType != null) {
                request.header("Content-Type", contentType);
            }
            request.method(method, HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        }

        private void discardResult(String path, ObjectNode body) throws Exception {
            HttpRequest request = HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(5)).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(body))).build();
            HttpResponse<InputStream> response = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
            assertEquals(200, response.statusCode());
            response.body().close();
        }

        @Override
        public void close() {
            http.close();
            host.close();
        }
    }
}
