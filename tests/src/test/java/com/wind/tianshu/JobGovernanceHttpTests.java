package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.server.bootstrap.WindJobServerHost;
import com.wind.tianshu.server.bootstrap.WindJobServerOptions;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 治理管理 HTTP 经正式宿主、文件 Store 与 Worker 执行，观察业务结果、原回执及历史。
 * 初始化只建立空库；配置、状态和取消全部由管理 HTTP 操作，不绕过管理接口拼最终状态。
 *
 * @author wuxp
 * @since 2026-11-02
 */
class JobGovernanceHttpTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final String JOBS = "/management/v1/applications/billing/jobs";
    private static final String JOB = JOBS + "/daily";
    private static final HandlerCapability CAPABILITY = new HandlerCapability("governance-v1", RecoveryMode.NONE);

    @TempDir
    Path directory;

    /** 运行中修改参数与片数只影响下一轮；暂停仍让旧快照完成，恢复后真实 Worker 使用新配置。 */
    @Test
    void testConfigurationSnapshotAndPauseResumeThroughRealWorker() throws Exception {
        Path data = directory.resolve("scheduler");
        Path output = Files.createDirectory(directory.resolve("business"));
        try (Session session = new Session(data, true);
             HttpSchedulerClient client = session.workerClient()) {
            CountDownLatch entered = new CountDownLatch(2);
            CountDownLatch proceed = new CountDownLatch(1);
            HandlerBinding<String> binding = new HandlerBinding<>("scan", CAPABILITY, value -> value, (value, execution) -> {
                if (value.equals("old")) {
                    entered.countDown();
                    if (!proceed.await(12, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("旧任务尚未放行");
                    }
                }
                execution.checkActive();
                Files.writeString(output.resolve(value + "-" + execution.context().shardIndex()), value + ":" + execution.context().shardCount());
            });
            WindJobWorker worker = new WindJobWorker(client, "billing", client.workerId(), List.of(binding), 2,
                    Duration.ofMillis(40), Duration.ofSeconds(5), Duration.ofMillis(100));
            try {
                worker.start();
                result(session.post(JOBS, create("daily", "old", 2)), 200);
                JsonNode old = result(session.post(JOB + "/runs", trigger("old-run")), 202);
                String oldRun = old.required("runId").asString();
                assertTrue(entered.await(10, TimeUnit.SECONDS));
                JsonNode changed = result(session.put(JOB + "/configuration", update(1, "configuration", spec("new", 3))), 200);
                JsonNode paused = result(session.post(JOB + "/state-changes", state(changed.required("version").asLong(), "pause", "PAUSED")), 200);
                assertError(session.post(JOB + "/runs", trigger("blocked")), 409, "STATE_CONFLICT");
                JsonNode frozen = result(session.get(JOB + "/runs/" + oldRun), 200);
                assertEquals("old", frozen.required("parameters").asString());
                assertEquals(2, frozen.required("sharding").required("count").asInt());
                proceed.countDown();
                await(() -> result(session.get(JOB + "/runs/" + oldRun), 200).required("state").asString().equals("SUCCEEDED"));
                assertEquals(1, result(session.get(JOB + "/runs"), 200).size());
                result(session.post(JOB + "/state-changes", state(paused.required("version").asLong(), "resume", "ENABLED")), 200);
                JsonNode next = result(session.post(JOB + "/runs", trigger("new-run")), 202);
                String newRun = next.required("runId").asString();
                await(() -> result(session.get(JOB + "/runs/" + newRun), 200).required("state").asString().equals("SUCCEEDED"));
                assertEquals("new", next.required("parameters").asString());
                assertEquals(3, result(session.get(JOB + "/runs/" + newRun + "/shards"), 200).size());
                assertEquals(1, result(session.get(JOB + "/configuration-changes"), 200).size());
                assertEquals(2, result(session.get(JOB + "/state-changes"), 200).size());
            } finally {
                proceed.countDown();
                worker.shutdown(Duration.ofSeconds(2));
                assertTrue(worker.awaitTermination(Duration.ofSeconds(10)));
            }
        }
        for (int index = 0; index < 2; index++) {
            assertEquals("old:2", Files.readString(output.resolve("old-" + index)));
        }
        for (int index = 0; index < 3; index++) {
            assertEquals("new:3", Files.readString(output.resolve("new-" + index)));
        }
    }

    /** 已成功片与未知片不被取消覆盖；最后一片成功后 UNKNOWN 收尾，原取消回执仍返回首次 OPEN 快照。 */
    @Test
    void testCancellationPreservesResultsAndOriginalReceiptAcrossRestart() throws Exception {
        Path data = directory.resolve("scheduler");
        String runPath;
        ObjectNode cancellation;
        JsonNode accepted;
        try (Session session = new Session(data, true); HttpSchedulerClient client = session.workerClient()) {
            client.declareHandler("billing", "scan", CAPABILITY);
            result(session.post(JOBS, create("daily", "input", 3)), 200);
            JsonNode run = result(session.post(JOB + "/runs", trigger("run")), 202);
            runPath = JOB + "/runs/" + run.required("runId").asString();
            var claimed = client.claimShards(new ClaimWorkRequest("billing", client.workerId(), "claim", Map.of("scan", CAPABILITY), 3, true));
            assertEquals(3, claimed.size());
            for (var assignment : claimed) {
                client.startAttempt(assignment.context().attemptId(), client.workerId(), "start-" + assignment.context().attemptId());
            }
            client.report(new ReportExecutionRequest(claimed.get(0).context().attemptId(), client.workerId(), ExecutionOutcome.SUCCEEDED, "business completed", false));
            client.report(new ReportExecutionRequest(claimed.get(1).context().attemptId(), client.workerId(), ExecutionOutcome.UNCONFIRMED, "business uncertain", false));
            cancellation = control(run.required("version").asLong(), "cancel");
            accepted = result(session.post(runPath + "/cancellations", cancellation), 202);
            assertEquals("OPEN", accepted.required("state").asString());
            assertFalse(accepted.required("cancelRequestedAt").isNull());
            client.report(new ReportExecutionRequest(claimed.get(2).context().attemptId(), client.workerId(), ExecutionOutcome.SUCCEEDED, "late success", false));
            JsonNode latest = result(session.get(runPath), 200);
            assertEquals("UNKNOWN", latest.required("state").asString());
            JsonNode works = result(session.get(runPath + "/shards"), 200);
            int successful = 0;
            int unknown = 0;
            for (JsonNode work : works) {
                if (work.required("state").asString().equals("SUCCEEDED")) {
                    successful++;
                } else if (work.required("state").asString().equals("UNKNOWN")) {
                    unknown++;
                    assertTrue(work.required("unresolvedExecution").asBoolean());
                }
            }
            assertEquals(2, successful);
            assertEquals(1, unknown);
            assertEquals(accepted, result(session.post(runPath + "/cancellations", cancellation), 202));
            assertEquals(latest, result(session.post(runPath + "/cancellations", control(latest.required("version").asLong(), "terminal")), 202));
            assertError(session.post(runPath + "/cancellations", control(run.required("version").asLong(), "stale")), 409, "STATE_CONFLICT");
        }
        try (Session reopened = new Session(data, false)) {
            assertEquals(accepted, result(reopened.post(runPath + "/cancellations", cancellation), 202));
            JsonNode history = result(reopened.get(runPath + "/cancellations?limit=1"), 200);
            assertEquals(1, history.size());
            assertEquals(accepted, history.get(0).required("after"));
            assertEquals(2, result(reopened.get(runPath + "/cancellations?afterSequence=1&limit=1"), 200).get(0).required("sequence").asLong());
            assertEquals("UNKNOWN", result(reopened.get(runPath), 200).required("state").asString());
        }
    }

    /** 调用方收到响应头后放弃读取配置结果体，后续暂停并重启仍可用原请求找回首次配置结果。 */
    @Test
    void testDiscardedConfigurationResponseReplaysAfterLaterChangeAndRestart() throws Exception {
        Path data = directory.resolve("scheduler");
        ObjectNode update = update(1, "lost-result", spec("changed", 1));
        JsonNode snapshot;
        JsonNode paused;
        try (Session session = new Session(data, true)) {
            result(session.post(JOBS, create("daily", "original", 1)), 200);
            session.discardPutResult(JOB + "/configuration", update);
            snapshot = result(session.get(JOB), 200);
            assertEquals("changed", snapshot.required("parameters").asString());
            paused = result(session.post(JOB + "/state-changes", state(snapshot.required("version").asLong(), "pause", "PAUSED")), 200);
        }
        try (Session session = new Session(data, false)) {
            assertEquals(snapshot, result(session.put(JOB + "/configuration", update), 200));
            assertEquals(paused, result(session.get(JOB), 200));
            JsonNode changes = result(session.get(JOB + "/configuration-changes?afterVersion=0&limit=1"), 200);
            assertEquals(1, changes.size());
            assertEquals(snapshot, changes.get(0).required("after"));
            assertTrue(result(session.get(JOB + "/configuration-changes?afterVersion=" + snapshot.required("version").asLong()), 200).isEmpty());
            ObjectNode conflict = update.deepCopy().put("reason", "changed reason");
            assertError(session.put(JOB + "/configuration", conflict), 409, "REQUEST_CONFLICT");
        }
    }

    /** 无变化请求使用独立审计序号；相同请求跨恢复后仍返回原结果且不能改写最新状态。 */
    @Test
    void testNoOpStateHistoryUsesSequenceAndReplaysOriginalState() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            JsonNode initial = result(session.post(JOBS, create("daily", "input", 1)), 200);
            ObjectNode first = state(1, "noop-z", "ENABLED");
            assertEquals(initial, result(session.post(JOB + "/state-changes", first), 200));
            assertEquals(initial, result(session.post(JOB + "/state-changes", state(1, "noop-a", "ENABLED")), 200));
            JsonNode paused = result(session.post(JOB + "/state-changes", state(1, "pause", "PAUSED")), 200);
            assertEquals(initial, result(session.post(JOB + "/state-changes", first), 200));
            assertEquals(paused, result(session.get(JOB), 200));
            JsonNode a = result(session.get(JOB + "/state-changes?limit=1"), 200).get(0);
            JsonNode b = result(session.get(JOB + "/state-changes?afterSequence=1&limit=1"), 200).get(0);
            assertEquals(1, a.required("sequence").asLong());
            assertEquals(2, b.required("sequence").asLong());
            assertEquals(a.required("after").required("version"), b.required("after").required("version"));
            assertEquals("noop-z", a.required("request").required("requestId").asString());
            assertEquals("noop-a", b.required("request").required("requestId").asString());
            assertError(session.post(JOB + "/state-changes", first.deepCopy().put("operatorId", "other")), 409, "REQUEST_CONFLICT");
            assertEquals(3, result(session.get(JOB + "/state-changes"), 200).size());
        }
    }

    /** 治理入口在调用规则前拒绝坏类型/未知字段/父级串用，冲突也不能产生审计或覆盖配置。 */
    @Test
    void testGovernanceValidationAndParentScopeDoNotChangeFacts() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true); HttpSchedulerClient client = session.workerClient()) {
            client.declareHandler("billing", "scan", CAPABILITY);
            JsonNode initial = result(session.post(JOBS, create("daily", "input", 1)), 200);
            result(session.post(JOBS, create("other", "input", 1)), 200);
            JsonNode run = result(session.post(JOB + "/runs", trigger("run")), 202);
            String runId = run.required("runId").asString();
            ObjectNode state = state(1, "state", "PAUSED");
            assertError(session.post(JOB + "/state-changes", state.deepCopy().put("unexpected", true)), 400, "REQUEST_CONFLICT");
            assertError(session.post(JOB + "/state-changes", state.deepCopy().put("expectedVersion", "1")), 400, "REQUEST_CONFLICT");
            assertError(session.post(JOB + "/state-changes", state.deepCopy().put("operatorId", "")), 400, "REQUEST_CONFLICT");
            assertError(session.post(JOB + "/state-changes", state.deepCopy().put("expectedVersion", 999)), 409, "STATE_CONFLICT");
            ObjectNode oversized = update(1, "update", spec("new", 1025));
            assertError(session.put(JOB + "/configuration", oversized), 400, "REQUEST_CONFLICT");
            assertError(session.post(JOBS + "/other/runs/" + runId + "/cancellations", control(1, "cancel")), 404, "NOT_FOUND");
            assertError(session.get("/management/v1/applications/other/jobs/daily/runs/" + runId + "/cancellations"), 404, "NOT_FOUND");
            assertError(session.get(JOB + "/state-changes?afterSequence=-1"), 400, "REQUEST_CONFLICT");
            assertTrue(result(session.get(JOB + "/state-changes?afterSequence=2147483648"), 200).isEmpty());
            assertError(session.get(JOB + "/state-changes?afterSequence=9223372036854775808"), 400, "REQUEST_CONFLICT");
            assertError(session.get(JOB + "/configuration-changes?afterVersion=9223372036854775808"), 400, "REQUEST_CONFLICT");
            assertEquals(initial, result(session.get(JOB), 200));
            assertTrue(result(session.get(JOB + "/state-changes"), 200).isEmpty());
            assertTrue(result(session.get(JOB + "/configuration-changes"), 200).isEmpty());
            assertTrue(result(session.get(JOB + "/runs/" + runId + "/cancellations"), 200).isEmpty());
        }
    }

    private static ObjectNode spec(String input, int count) {
        ObjectNode spec = MAPPER.createObjectNode().put("handlerKey", "scan").put("parameters", input);
        spec.putObject("executionPolicy").put("maxAttempts", 1).put("recoveryMode", "NONE")
                .put("retryDelay", "PT0S").put("attemptTimeout", "PT1M").putNull("runTimeout");
        spec.putObject("sharding").put("count", count).putObject("parameters");
        spec.putNull("schedule");
        return spec;
    }

    private static ObjectNode create(String name, String input, int count) {
        ObjectNode body = MAPPER.createObjectNode().put("name", name).put("initialState", "ENABLED");
        body.set("spec", spec(input, count));
        return body;
    }

    private static ObjectNode control(long version, String request) {
        return MAPPER.createObjectNode().put("expectedVersion", version).put("requestId", request)
                .put("operatorId", "operator").put("reason", "routine control");
    }

    private static ObjectNode update(long version, String request, ObjectNode spec) {
        ObjectNode body = control(version, request);
        body.set("spec", spec);
        return body;
    }

    private static ObjectNode state(long version, String request, String next) {
        return control(version, request).put("nextState", next);
    }

    private static ObjectNode trigger(String request) {
        return MAPPER.createObjectNode().put("requestId", request).putNull("parameters");
    }

    private static JsonNode result(HttpResponse<String> response, int expected) {
        assertEquals(expected, response.statusCode(), response.body());
        JsonNode body = MAPPER.readTree(response.body());
        assertEquals(1, body.required("version").asInt());
        return body.required("result");
    }

    private static void assertError(HttpResponse<String> response, int status, String error) {
        assertEquals(status, response.statusCode(), response.body());
        JsonNode body = MAPPER.readTree(response.body());
        assertEquals(error, body.required("error").asString());
        assertFalse(body.has("result"));
    }

    private static void await(Condition condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(12).toNanos();
        while (!condition.test()) {
            assertTrue(System.nanoTime() < deadline, "等待治理业务结果超时");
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

        private Session(Path data, boolean initialize) {
            if (initialize) {
                try (EmbeddedSchedulerStore ignored = EmbeddedSchedulerStore.create(data, MAPPER, new SpringCronScheduleCalculator())) {
                    // 仅初始化空库，业务定义通过HTTP建立。
                }
            }
            host = WindJobServerHost.start(new WindJobServerOptions(data, "127.0.0.1", 0, 6, Duration.ofSeconds(3)));
            http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        }

        private URI uri(String path) {
            return URI.create("http://127.0.0.1:" + host.address().getPort() + path);
        }

        private HttpSchedulerClient workerClient() {
            return new HttpSchedulerClient(uri("/worker/v2/"), "billing", Duration.ofSeconds(5));
        }

        private HttpResponse<String> get(String path) throws Exception {
            return request("GET", path, null);
        }

        private HttpResponse<String> post(String path, ObjectNode body) throws Exception {
            return request("POST", path, body);
        }

        private HttpResponse<String> put(String path, ObjectNode body) throws Exception {
            return request("PUT", path, body);
        }

        private HttpResponse<String> request(String method, String path, ObjectNode body) throws Exception {
            HttpRequest.Builder builder = HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(5));
            if (body == null) {
                builder.GET();
            } else {
                builder.header("Content-Type", "application/json").method(method,
                        HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(body), StandardCharsets.UTF_8));
            }
            return http.send(builder.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        }

        private void discardPutResult(String path, ObjectNode body) throws Exception {
            HttpRequest request = HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(5)).header("Content-Type", "application/json")
                    .PUT(HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(body), StandardCharsets.UTF_8)).build();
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
