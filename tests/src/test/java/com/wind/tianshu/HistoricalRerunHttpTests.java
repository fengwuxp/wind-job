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
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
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
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 历史重跑管理 HTTP 的正式宿主、文件 Store 与真实 HTTP Worker 行为。
 * 受理、执行、核实及重启均走公开契约，不预填合法后继或复制核心规则。
 *
 * @author wuxp
 * @since 2026-11-07
 */
class HistoricalRerunHttpTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final String APPLICATION = "billing";
    private static final String JOBS = "/management/v1/applications/" + APPLICATION + "/jobs";
    private static final HandlerCapability CAPABILITY = new HandlerCapability("rerun-http-v1", RecoveryMode.NONE);
    private static final Duration LEASE = Duration.ofSeconds(30);

    @TempDir
    Path directory;

    /**
     * 原四片完成后编辑为八片和新参数，重跑仅处理旧日期的 1/4、3/4；再次重跑不扩回完整范围。
     */
    @Test
    void testRealWorkerKeepsSourceSnapshotAndSparseRangeAfterConfigurationChange() throws Exception {
        Path business = Files.createDirectory(directory.resolve("business"));
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            Target source = createRun(session, "日报 / +", 4);
            execute(session, source, business);
            JsonNode originalRun = result(session.get(source.runPath()), 200);
            List<JsonNode> originalShards = shards(session, source);
            Map<String, JsonNode> originalAttempts = attempts(session, source, originalShards);
            JsonNode updated = update(session, source, 1, 8, "business-date=2026-11-07");
            ObjectNode request = rerun(updated.required("version").asLong(), originalShards, Set.of(1, 3), "selected");

            JsonNode accepted = result(session.post(source.rerunsPath(), request), 202);
            Target next = new Target(source.jobPath(), accepted.required("runId").asString());

            assertEquals("OPEN", accepted.required("state").asString());
            assertNotEquals(source.runId(), next.runId());
            assertEquals(source.runId(), accepted.required("sourceRunId").asString());
            assertEquals("RERUN", accepted.required("trigger").asString());
            for (String field : List.of("definitionVersion", "handlerKey", "parameters", "executionPolicy", "sharding",
                    "handlerCapability", "schedule", "scheduledAt")) {
                assertEquals(originalRun.required(field), accepted.required(field), field);
            }
            assertTrue(accepted.required("cancelRequestedAt").isNull());
            for (JsonNode work : shards(session, next)) {
                assertEquals("READY", work.required("state").asString());
                assertTrue(result(session.get(next.runPath() + "/shards/" + work.required("workItemId").asString() + "/attempts"), 200).isEmpty());
            }
            JsonNode audit = result(session.get(next.auditPath()), 200);
            assertEquals(accepted, audit.required("run"));
            assertEquals(accepted.required("acceptedAt"), audit.required("recordedAt"));
            ObjectNode expectedRequest = request.deepCopy().put("sourceRunId", source.runId());
            expectedRequest.set("jobKey", originalRun.required("jobKey"));
            assertEquals(MAPPER.readTree(MAPPER.writeValueAsString(expectedRequest)), audit.required("request"));

            execute(session, next, business);
            assertEquals(Set.of("business-date=2026-11-05|1/4|west", "business-date=2026-11-05|3/4|east"), outputs(business, next));
            List<JsonNode> selected = shards(session, next);
            assertEquals(Set.of(1, 3), indices(selected));
            assertEquals(originalRun, result(session.get(source.runPath()), 200));
            assertEquals(originalShards, shards(session, source));
            assertEquals(originalAttempts, attempts(session, source, originalShards));
            assertEquals(4, outputs(business, source).size());
            assertEquals(accepted, result(session.post(source.rerunsPath(), request), 202));
            assertEquals(audit, result(session.get(next.auditPath()), 200));

            ObjectNode absent = rerun(2, originalShards, Set.of(0), "absent-from-direct-source");
            assertError(session.post(next.rerunsPath(), absent), 409, "STATE_CONFLICT");
            JsonNode again = result(session.post(next.rerunsPath(), rerun(2, selected, Set.of(1, 3), "again")), 202);
            Target last = new Target(source.jobPath(), again.required("runId").asString());
            assertEquals(next.runId(), again.required("sourceRunId").asString());
            assertEquals(Set.of(1, 3), indices(shards(session, last)));
            assertEquals(4, again.required("sharding").required("count").asInt());
        }
    }

    /**
     * 放弃读取受理正文，完成并暂停任务后重启；原请求仍回放 OPEN 快照，实际运行保持已完成。
     */
    @Test
    void testDiscardedResponseReplaysOriginalReceiptAcrossRestartAndPause() throws Exception {
        Path database = directory.resolve("scheduler");
        Path business = Files.createDirectory(directory.resolve("business"));
        Target source;
        Target next;
        ObjectNode request;
        JsonNode audit;
        JsonNode completed;
        try (Session session = new Session(database, true)) {
            source = cancelledSource(session, "replay", 1);
            request = rerun(1, shards(session, source), Set.of(0), "lost-response");
            session.discardResult(source.rerunsPath(), request);
            JsonNode runs = result(session.get(source.jobPath() + "/runs"), 200);
            assertEquals(2, runs.size());
            String nextId = null;
            for (JsonNode run : runs) {
                if (run.required("trigger").asString().equals("RERUN")) {
                    nextId = run.required("runId").asString();
                }
            }
            assertTrue(nextId != null);
            next = new Target(source.jobPath(), nextId);
            audit = result(session.get(next.auditPath()), 200);
            execute(session, next, business);
            completed = result(session.get(next.runPath()), 200);
            ObjectNode pause = MAPPER.createObjectNode().put("expectedVersion", 1).put("requestId", "pause")
                    .put("nextState", "PAUSED").put("operatorId", "operator").put("reason", "结束补跑窗口");
            result(session.post(source.jobPath() + "/state-changes", pause), 200);
        }
        try (Session reopened = new Session(database, false)) {
            JsonNode replay = result(reopened.post(source.rerunsPath(), request), 202);
            assertEquals(audit.required("run"), replay);
            assertEquals("OPEN", replay.required("state").asString());
            assertEquals(completed, result(reopened.get(next.runPath()), 200));
            assertEquals(audit, result(reopened.get(next.auditPath()), 200));
            assertEquals(2, result(reopened.get(source.jobPath() + "/runs"), 200).size());
            assertEquals(1, outputs(business, next).size());
            assertError(reopened.post(source.rerunsPath(), request.deepCopy().put("reason", "内容改变")), 409, "REQUEST_CONFLICT");
        }
    }

    /**
     * UNKNOWN 的业务确认和旧执行风险独立校验；任一缺失或版本过期都不建立新运行。
     */
    @Test
    void testUnknownPrerequisitesAndStaleVersionsRejectWithoutNewRun() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            for (String firstAction : List.of("CONFIRM_SUCCEEDED", "CONFIRM_EXECUTION_SAFE")) {
                Target source = unknownSource(session, firstAction);
                JsonNode originalRun = result(session.get(source.runPath()), 200);
                JsonNode originalWork = shards(session, source).getFirst();
                Map<String, JsonNode> originalAttempts = attempts(session, source, List.of(originalWork));
                assertRejectedWithoutRun(session, source, rerun(1, List.of(originalWork), Set.of(0), "no-resolution"));
                JsonNode first = resolve(session, source, originalWork, firstAction, "first");
                assertRejectedWithoutRun(session, source, rerun(1, List.of(first), Set.of(0), "one-prerequisite"));
                String secondAction = firstAction.equals("CONFIRM_SUCCEEDED") ? "CONFIRM_EXECUTION_SAFE" : "CONFIRM_SUCCEEDED";
                JsonNode both = resolve(session, source, first, secondAction, "second");
                assertRejectedWithoutRun(session, source, rerun(1, List.of(first), Set.of(0), "stale-shard"));
                update(session, source, 1, 1, "current-parameters");
                assertRejectedWithoutRun(session, source, rerun(1, List.of(both), Set.of(0), "stale-definition"));

                JsonNode accepted = result(session.post(source.rerunsPath(), rerun(2, List.of(both), Set.of(0), "confirmed")), 202);

                assertEquals(source.runId(), accepted.required("sourceRunId").asString());
                assertEquals(originalRun, result(session.get(source.runPath()), 200));
                assertEquals(List.of(both), shards(session, source));
                assertEquals("UNKNOWN", both.required("state").asString());
                assertFalse(both.required("unresolvedExecution").asBoolean());
                assertEquals(originalAttempts, attempts(session, source, List.of(both)));
                assertEquals(2, result(session.get(source.runPath() + "/shards/" + both.required("workItemId").asString() + "/resolutions"), 200).size());
                cancel(session, new Target(source.jobPath(), accepted.required("runId").asString()));
            }
        }
    }

    /**
     * 相同请求身份比较完整正文，Map 顺序不改变回执；冲突不得追加运行或改写原审计。
     */
    @Test
    void testCompleteRequestIdentityAndMapOrderPreserveFirstAcceptance() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            Target source = cancelledSource(session, "identity", 4);
            List<JsonNode> original = shards(session, source);
            ObjectNode request = rerun(1, original, Set.of(1, 3), "same-request");
            JsonNode accepted = result(session.post(source.rerunsPath(), request), 202);
            Target next = new Target(source.jobPath(), accepted.required("runId").asString());
            JsonNode audit = result(session.get(next.auditPath()), 200);
            ObjectNode reversed = request.deepCopy();
            ObjectNode selection = reversed.putObject("sourceShardVersions");
            selection.set("3", request.required("sourceShardVersions").required("3"));
            selection.set("1", request.required("sourceShardVersions").required("1"));
            assertEquals(accepted, result(session.post(source.rerunsPath(), reversed), 202));
            for (ObjectNode changed : List.of(request.deepCopy().put("expectedDefinitionVersion", 2),
                    request.deepCopy().put("operatorId", "other"), request.deepCopy().put("reason", "不同原因"),
                    rerun(1, original, Set.of(1), "same-request"))) {
                assertError(session.post(source.rerunsPath(), changed), 409, "REQUEST_CONFLICT");
            }
            ObjectNode changedVersion = request.deepCopy();
            ((ObjectNode) changedVersion.required("sourceShardVersions")).put("1", 999);
            assertError(session.post(source.rerunsPath(), changedVersion), 409, "REQUEST_CONFLICT");
            assertError(session.post(next.rerunsPath(), request), 409, "REQUEST_CONFLICT");
            assertEquals(2, result(session.get(source.jobPath() + "/runs"), 200).size());
            assertEquals(audit, result(session.get(next.auditPath()), 200));
            assertEquals(original, shards(session, source));
        }
    }

    /**
     * 来源实际集合超过默认一页，逐页读完整 1024 片后显式提交；1025 项在协议边界拒绝。
     */
    @Test
    void testPagedWholeSourceSelectionAccepts1024AndRejects1025() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            Target source = cancelledSource(session, "all-pages", 1024);
            assertEquals(50, result(session.get(source.runPath() + "/shards"), 200).size());
            List<JsonNode> all = shards(session, source);
            assertEquals(1024, all.size());
            ObjectNode request = rerun(1, all, indices(all), "all");
            ObjectNode tooMany = request.deepCopy();
            ((ObjectNode) tooMany.required("sourceShardVersions")).put("1024", 1);
            assertError(session.post(source.rerunsPath(), tooMany), 400, "REQUEST_CONFLICT");
            assertEquals(1, result(session.get(source.jobPath() + "/runs"), 200).size());

            JsonNode accepted = result(session.post(source.rerunsPath(), request), 202);
            Target next = new Target(source.jobPath(), accepted.required("runId").asString());
            List<JsonNode> selected = shards(session, next);
            assertEquals(indices(all), indices(selected));
            assertEquals(1024, selected.size());
            assertEquals(MAPPER.readTree(MAPPER.writeValueAsString(request)).required("sourceShardVersions"), result(session.get(next.auditPath()), 200)
                    .required("request").required("sourceShardVersions"));
        }
    }

    /**
     * 不可信 JSON 必须准确保留片号和整数版本；缺字段、类型转换、重复及非规范键不能被静默接受。
     */
    @Test
    void testMalformedBodiesAndShardMapRejectWithoutAcceptance() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            Target source = cancelledSource(session, "invalid", 1);
            ObjectNode valid = rerun(1, shards(session, source), Set.of(0), "invalid-request");
            List<ObjectNode> invalid = new ArrayList<>();
            for (String field : List.of("expectedDefinitionVersion", "sourceShardVersions", "requestId", "operatorId", "reason")) {
                ObjectNode missing = valid.deepCopy();
                missing.remove(field);
                invalid.add(missing);
                invalid.add(valid.deepCopy().putNull(field));
            }
            for (String field : List.of("jobKey", "sourceRunId", "application", "parameters", "sharding")) {
                invalid.add(valid.deepCopy().put(field, "must-not-override-path-or-snapshot"));
            }
            invalid.add(valid.deepCopy().put("expectedDefinitionVersion", "1"));
            invalid.add(valid.deepCopy().put("expectedDefinitionVersion", 1.0));
            invalid.add(valid.deepCopy().put("expectedDefinitionVersion", 0));
            invalid.add(valid.deepCopy().put("expectedDefinitionVersion", -1));
            invalid.add(valid.deepCopy().put("requestId", "r".repeat(257)));
            invalid.add(valid.deepCopy().put("operatorId", " "));
            invalid.add(valid.deepCopy().put("reason", " "));
            for (ObjectNode body : invalid) {
                assertError(session.post(source.rerunsPath(), body), 400, "REQUEST_CONFLICT");
            }
            for (String map : List.of("{}", "[]", "1", "{\"0\":\"1\"}", "{\"0\":1.0}", "{\"0\":1e0}",
                    "{\"0\":true}", "{\"0\":null}", "{\"0\":0}", "{\"0\":-1}", "{\"0\":9223372036854775808}",
                    "{\"-1\":1}", "{\"-0\":1}", "{\"+0\":1}", "{\"00\":1}", "{\" 0\":1}", "{\"0 \":1}",
                    "{\"0.0\":1}", "{\"０\":1}", "{\"2147483648\":1}", "{\"0\":1,\"0\":2}", "{\"0\":1,\"00\":1}")) {
                String body = "{\"expectedDefinitionVersion\":1,\"sourceShardVersions\":" + map
                        + ",\"requestId\":\"invalid-map\",\"operatorId\":\"operator\",\"reason\":\"重跑\"}";
                assertError(session.raw("POST", source.rerunsPath(), body, "application/json"), 400, "REQUEST_CONFLICT");
            }
            String serialized = MAPPER.writeValueAsString(valid);
            String duplicate = serialized.replace("\"expectedDefinitionVersion\":", "\"expectedDefinitionVersion\":1,\"expectedDefinitionVersion\":");
            assertError(session.raw("POST", source.rerunsPath(), duplicate, "application/json"), 400, "REQUEST_CONFLICT");
            assertError(session.raw("POST", source.rerunsPath(), serialized.replace("\"expectedDefinitionVersion\":1", "\"expectedDefinitionVersion\":9223372036854775808"), "application/json"), 400, "REQUEST_CONFLICT");
            assertError(session.raw("POST", source.rerunsPath(), serialized, "text/plain"), 415, "REQUEST_CONFLICT");
            assertError(session.post(source.rerunsPath(), valid.deepCopy().put("reason", "x".repeat(1024 * 1024))), 413, "REQUEST_CONFLICT");
            ObjectNode intBoundary = valid.deepCopy();
            intBoundary.putObject("sourceShardVersions").put(Integer.toString(Integer.MAX_VALUE), Long.MAX_VALUE);
            assertError(session.post(source.rerunsPath(), intBoundary), 409, "STATE_CONFLICT");
            assertError(session.post(source.rerunsPath(), valid.deepCopy().put("expectedDefinitionVersion", Long.MAX_VALUE)), 409, "STATE_CONFLICT");
            assertEquals(1, result(session.get(source.jobPath() + "/runs"), 200).size());
            assertError(session.get(source.auditPath()), 404, "NOT_FOUND");
        }
    }

    /**
     * 路径是唯一目标身份，父级不匹配返回404；写读方法和查询参数各自受限。
     */
    @Test
    void testScopeMethodsAndQueriesAreStrictForRerunAndAudit() throws Exception {
        try (Session session = new Session(directory.resolve("scheduler"), true)) {
            Target source = cancelledSource(session, "scope", 1);
            cancelledSource(session, "other", 1);
            ObjectNode request = rerun(1, shards(session, source), Set.of(0), "scope-request");
            assertError(session.get(source.auditPath()), 404, "NOT_FOUND");
            assertError(session.post(source.rerunsPath() + "?limit=1", request), 400, "REQUEST_CONFLICT");
            JsonNode accepted = result(session.post(source.rerunsPath(), request), 202);
            Target next = new Target(source.jobPath(), accepted.required("runId").asString());
            for (String path : List.of(source.rerunsPath().replace("/applications/billing/", "/applications/other/"),
                    source.rerunsPath().replace("/jobs/scope/", "/jobs/other/"), source.jobPath() + "/runs/missing/reruns")) {
                assertError(session.post(path, request), 404, "NOT_FOUND");
            }
            for (String path : List.of(next.auditPath().replace("/applications/billing/", "/applications/other/"),
                    next.auditPath().replace("/jobs/scope/", "/jobs/other/"), source.jobPath() + "/runs/missing/rerun")) {
                assertError(session.get(path), 404, "NOT_FOUND");
            }
            for (String method : List.of("GET", "PUT", "DELETE")) {
                HttpResponse<String> response = session.raw(method, source.rerunsPath(), "", null);
                assertError(response, 405, "REQUEST_CONFLICT");
                assertEquals("POST", response.headers().firstValue("Allow").orElseThrow());
            }
            for (String method : List.of("POST", "PUT", "DELETE")) {
                HttpResponse<String> response = session.raw(method, next.auditPath(), "", null);
                assertError(response, 405, "REQUEST_CONFLICT");
                assertEquals("GET", response.headers().firstValue("Allow").orElseThrow());
            }
            assertError(session.get(next.auditPath() + "?limit=1"), 400, "REQUEST_CONFLICT");
            assertError(session.get(next.auditPath() + "/extra"), 404, "NOT_FOUND");
            assertError(session.post(source.rerunsPath() + "/extra", request), 404, "NOT_FOUND");
            assertEquals(2, result(session.get(source.jobPath() + "/runs"), 200).size());
        }
    }

    /**
     * 正式 Store 关闭时提交和审计查询均503，不伪装为空历史且不泄露数据库路径或异常正文。
     */
    @Test
    void testUnavailableStoreDoesNotLeakOrPretendAcceptance() throws Exception {
        Path database = directory.resolve("scheduler");
        EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(database, MAPPER, new SpringCronScheduleCalculator());
        HttpServer listener = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
        try (var executor = Executors.newFixedThreadPool(2); HttpClient http = HttpClient.newHttpClient()) {
            listener.setExecutor(executor);
            listener.createContext("/management/v1/", new WindJobManagementHttpHandler(new WindJobServer(store, Clock.systemDefaultZone(), LEASE)));
            listener.start();
            store.close();
            ObjectNode body = MAPPER.createObjectNode().put("expectedDefinitionVersion", 1).put("requestId", "unavailable")
                    .put("operatorId", "operator").put("reason", "重跑");
            body.putObject("sourceShardVersions").put("0", 1);
            for (String method : List.of("GET", "POST")) {
                String resource = method.equals("GET") ? "rerun" : "reruns";
                URI uri = URI.create("http://127.0.0.1:" + listener.getAddress().getPort() + JOBS + "/daily/runs/source/" + resource);
                HttpRequest.Builder request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5));
                if (method.equals("POST")) {
                    request.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(body)));
                }
                HttpResponse<String> response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
                assertError(response, 503, "UNAVAILABLE");
                assertEquals(Set.of("version", "error"), Set.copyOf(MAPPER.readTree(response.body()).propertyNames()));
                assertFalse(response.body().contains(database.toString()));
                assertFalse(response.body().contains("Exception"));
            }
        } finally {
            listener.stop(0);
            store.close();
        }
    }

    private static Target createRun(Session session, String name, int count) throws Exception {
        try (HttpSchedulerClient client = session.workerClient()) {
            client.declareHandler(APPLICATION, "scan", CAPABILITY);
        }
        ObjectNode body = MAPPER.createObjectNode().put("name", name).put("initialState", "ENABLED");
        body.set("spec", spec(count, "default-date"));
        result(session.post(JOBS, body), 200);
        String job = JOBS + "/" + URLEncoder.encode(name, StandardCharsets.UTF_8).replace("+", "%20");
        JsonNode run = result(session.post(job + "/runs", MAPPER.createObjectNode().put("requestId", "source")
                .put("parameters", "business-date=2026-11-05")), 202);
        return new Target(job, run.required("runId").asString());
    }

    private static ObjectNode spec(int count, String parameters) {
        ObjectNode spec = MAPPER.createObjectNode().put("handlerKey", "scan").put("parameters", parameters);
        spec.putObject("executionPolicy").put("maxAttempts", 1).put("recoveryMode", "NONE")
                .put("retryDelay", "PT0S").put("attemptTimeout", "PT2M").putNull("runTimeout");
        ObjectNode shardParameters = spec.putObject("sharding").put("count", count).putObject("parameters");
        if (count >= 4) {
            shardParameters.put("1", "west").put("3", "east");
        }
        spec.putNull("schedule");
        return spec;
    }

    private static JsonNode update(Session session, Target source, long version, int count, String parameters) throws Exception {
        ObjectNode body = MAPPER.createObjectNode().put("expectedVersion", version).put("requestId", "edit")
                .put("operatorId", "operator").put("reason", "调整后续运行");
        body.set("spec", spec(count, parameters));
        return result(session.raw("PUT", source.jobPath() + "/configuration", MAPPER.writeValueAsString(body), "application/json"), 200);
    }

    private static Target cancelledSource(Session session, String name, int count) throws Exception {
        Target source = createRun(session, name, count);
        cancel(session, source);
        return source;
    }

    private static void cancel(Session session, Target target) throws Exception {
        JsonNode run = result(session.get(target.runPath()), 200);
        ObjectNode body = MAPPER.createObjectNode().put("expectedVersion", run.required("version").asLong()).put("requestId", "cancel")
                .put("operatorId", "operator").put("reason", "结束原运行");
        result(session.post(target.runPath() + "/cancellations", body), 202);
        await(() -> result(session.get(target.runPath()), 200).required("state").asString().equals("CANCELLED"));
    }

    private static Target unknownSource(Session session, String name) throws Exception {
        Target source = createRun(session, name, 1);
        try (HttpSchedulerClient client = session.workerClient()) {
            var assignment = client.claimShards(new ClaimWorkRequest(APPLICATION, client.workerId(), "claim-" + name,
                    Map.of("scan", CAPABILITY), 1, true)).getFirst();
            assertEquals(source.runId(), assignment.context().runId());
            client.startAttempt(assignment.context().attemptId(), client.workerId(), "start");
            client.report(new ReportExecutionRequest(assignment.context().attemptId(), client.workerId(), ExecutionOutcome.UNCONFIRMED, "完成确认不可用"));
        }
        await(() -> result(session.get(source.runPath()), 200).required("state").asString().equals("UNKNOWN"));
        return source;
    }

    private static void execute(Session session, Target target, Path business) throws Exception {
        try (HttpSchedulerClient client = session.workerClient()) {
            HandlerBinding<String> binding = new HandlerBinding<>("scan", CAPABILITY, value -> value, (input, execution) -> {
                var context = execution.context();
                String output = input + "|" + context.shardIndex() + "/" + context.shardCount() + "|" + context.shardParameter();
                Files.writeString(business.resolve(context.runId() + "-" + context.shardIndex() + ".txt"), output, StandardOpenOption.CREATE_NEW);
            });
            WindJobWorker worker = new WindJobWorker(client, APPLICATION, client.workerId(), List.of(binding), 4,
                    Duration.ofMillis(40), Duration.ofSeconds(1), Duration.ofMillis(100));
            try {
                worker.start();
                await(() -> result(session.get(target.runPath()), 200).required("state").asString().equals("SUCCEEDED"));
            } finally {
                worker.shutdown(Duration.ofSeconds(2));
                assertTrue(worker.awaitTermination(Duration.ofSeconds(10)));
            }
        }
    }

    private static Set<String> outputs(Path business, Target target) throws Exception {
        Set<String> output = new HashSet<>();
        try (var paths = Files.list(business)) {
            for (Path path : paths.filter(value -> value.getFileName().toString().startsWith(target.runId() + "-")).toList()) {
                output.add(Files.readString(path));
            }
        }
        return output;
    }

    private static List<JsonNode> shards(Session session, Target target) throws Exception {
        List<JsonNode> all = new ArrayList<>();
        String cursor = "";
        while (true) {
            JsonNode page = result(session.get(target.runPath() + "/shards?limit=100" + cursor), 200);
            page.forEach(all::add);
            if (page.size() < 100) {
                return all;
            }
            assertTrue(all.size() <= 1024, "分片分页必须有界收敛");
            cursor = "&afterWorkItemId=" + page.get(99).required("workItemId").asString();
        }
    }

    private static Set<Integer> indices(List<JsonNode> works) {
        Set<Integer> result = new HashSet<>();
        for (JsonNode work : works) {
            assertTrue(result.add(work.required("shard").required("index").asInt()), "分片分页不能重复");
        }
        return result;
    }

    private static Map<String, JsonNode> attempts(Session session, Target target, List<JsonNode> works) throws Exception {
        Map<String, JsonNode> result = new HashMap<>();
        for (JsonNode work : works) {
            String id = work.required("workItemId").asString();
            result.put(id, result(session.get(target.runPath() + "/shards/" + id + "/attempts"), 200));
        }
        return result;
    }

    private static ObjectNode rerun(long version, List<JsonNode> works, Set<Integer> indices, String requestId) {
        ObjectNode request = MAPPER.createObjectNode().put("expectedDefinitionVersion", version).put("requestId", requestId)
                .put("operatorId", "operator").put("reason", "人工重新处理旧日期");
        ObjectNode selection = request.putObject("sourceShardVersions");
        for (JsonNode work : works) {
            int index = work.required("shard").required("index").asInt();
            if (indices.contains(index)) {
                selection.put(Integer.toString(index), work.required("version").asLong());
            }
        }
        assertEquals(indices.size(), selection.size());
        return request;
    }

    private static JsonNode resolve(Session session, Target source, JsonNode work, String action, String requestId) throws Exception {
        ObjectNode body = MAPPER.createObjectNode().put("expectedVersion", work.required("version").asLong()).put("requestId", requestId)
                .put("action", action).put("operatorId", "operator").put("reason", "核实业务及执行隔离").put("evidence", "case#" + requestId);
        return result(session.post(source.runPath() + "/shards/" + work.required("workItemId").asString() + "/resolutions", body), 200);
    }

    private static void assertRejectedWithoutRun(Session session, Target source, ObjectNode request) throws Exception {
        List<JsonNode> before = shards(session, source);
        JsonNode runs = result(session.get(source.jobPath() + "/runs"), 200);
        assertError(session.post(source.rerunsPath(), request), 409, "STATE_CONFLICT");
        assertEquals(runs, result(session.get(source.jobPath() + "/runs"), 200));
        assertEquals(before, shards(session, source));
        assertError(session.get(source.auditPath()), 404, "NOT_FOUND");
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
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.test()) {
            assertTrue(System.nanoTime() < deadline, "等待历史重跑 HTTP 业务结果超时");
            TimeUnit.MILLISECONDS.sleep(25);
        }
    }

    private record Target(String jobPath, String runId) {
        private String runPath() {
            return jobPath + "/runs/" + runId;
        }

        private String rerunsPath() {
            return runPath() + "/reruns";
        }

        private String auditPath() {
            return runPath() + "/rerun";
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
                    // 仅初始化空库；运行、状态变化与重跑均经正式 HTTP 入口。
                }
            }
            host = WindJobServerHost.start(new WindJobServerOptions(data, "127.0.0.1", 0, 6, Duration.ofSeconds(3)));
            http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        }

        private URI uri(String path) {
            return URI.create("http://127.0.0.1:" + host.address().getPort() + path);
        }

        private HttpSchedulerClient workerClient() {
            return new HttpSchedulerClient(uri("/worker/v2/"), APPLICATION, Duration.ofSeconds(10));
        }

        private HttpResponse<String> get(String path) throws Exception {
            return raw("GET", path, "", null);
        }

        private HttpResponse<String> post(String path, ObjectNode body) throws Exception {
            return raw("POST", path, MAPPER.writeValueAsString(body), "application/json");
        }

        private HttpResponse<String> raw(String method, String path, String body, String contentType) throws Exception {
            HttpRequest.Builder request = HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(20));
            if (contentType != null) {
                request.header("Content-Type", contentType);
            }
            request.method(method, HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        }

        private void discardResult(String path, ObjectNode body) throws Exception {
            HttpRequest request = HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(10)).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(body))).build();
            HttpResponse<InputStream> response = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
            try (InputStream ignored = response.body()) {
                assertEquals(202, response.statusCode());
            }
        }

        @Override
        public void close() {
            http.close();
            host.close();
        }
    }
}
