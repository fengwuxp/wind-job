package com.wind.job.server.http;

import com.wind.job.server.ServerOptions;
import com.wind.job.server.WindJobServerApplication;
import com.wind.job.server.service.SchedulerSettings;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 通过原始 JSON 请求验证控制台边界，避免客户端构造器提前拦截服务端应拒绝的输入。
 */
class HttpBoundaryTests {

    private static final String APPS = "/wind-job/api/v1/apps";
    private static final String APP = APPS + "/alpha";
    private static final String JOBS = APP + "/jobs";
    private static final String WORKER = "/wind-job/worker/v1/";
    private static final String DEFINITION = """
            {"jobCode":"daily","handlerName":"report","trigger":{"type":"MANUAL"},"enabled":true}
            """;
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final WindJobServerApplication server;
    private final HttpClient client;

    HttpBoundaryTests() throws IOException {
        String url = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        server = WindJobServerApplication.start(new ServerOptions(0, url, null, null, SchedulerSettings.defaults()));
        client = HttpClient.newHttpClient();
    }

    @AfterEach
    void stop() {
        try {
            server.close();
        } finally {
            client.close();
        }
    }

    @Test
    void testCreateOnlyConflictsWhileSaveWithoutOverwritePreservesTheFirstDefinition() throws Exception {
        String create = JOBS + "?expectedVersion=0&overwrite=false";
        JsonNode initial = request("POST", create, DEFINITION, 200);
        String changed = DEFINITION.replace("report", "replacement");
        request("POST", create, changed, 409);
        JsonNode saved = request("POST", JOBS + "?overwrite=false", changed, 200);

        assertEquals(initial, saved);
        assertEquals("report", get(JOBS + "/daily").at("/definition/handlerName").asString());
        assertEquals(1, get(JOBS).path("total").asInt());
        assertEquals("operator-a", get(APP + "/audits").at("/items/0/operator").asString());
    }

    @Test
    void testMalformedAndIncompleteDefinitionsNeverCreateJobsOrAudits() throws Exception {
        for (String invalid : List.of("{", "null", "{}", """
                {"handlerName":"report","trigger":{"type":"MANUAL"},"enabled":true}
                """, """
                {"jobCode":"daily","trigger":{"type":"MANUAL"},"enabled":true}
                """, """
                {"jobCode":"daily","handlerName":"report","enabled":true}
                """, """
                {"jobCode":"daily","handlerName":"report","trigger":{"type":"CRON","expression":"bad"},"enabled":true}
                """, """
                {"jobCode":"daily","handlerName":"report","trigger":{"type":"MANUAL"},"dispatch":{"mode":"SHARDING","shardCount":10001},"enabled":true}
                """, """
                {"jobCode":"daily","name":"%s","handlerName":"report","trigger":{"type":"MANUAL"},"enabled":true}
                """.formatted("n".repeat(257)), """
                {"jobCode":"daily","description":"%s","handlerName":"report","trigger":{"type":"MANUAL"},"enabled":true}
                """.formatted("d".repeat(4097)), """
                {"jobCode":"daily","handlerName":"report","trigger":{"type":"MANUAL"},"executionTimeout":"P366D","enabled":true}
                """, """
                {"jobCode":"daily","handlerName":"report","trigger":{"type":"MANUAL"},"retryPolicy":{"maxRetries":1,"backoff":"P366D","failover":true},"enabled":true}
                """)) {
            request("POST", JOBS, invalid, 400);
        }
        request("POST", JOBS + "?overwrite=maybe", DEFINITION, 400);
        request("POST", JOBS, " ".repeat(1024 * 1024 + 1), 413);
        assertEquals(0, get(JOBS).path("total").asInt());
        assertEquals(0, get(APP + "/audits").path("total").asInt());
    }

    @Test
    void testRejectsAmbiguousWriteTargetsAndIncompleteRerunScope() throws Exception {
        JsonNode initial = request("POST", JOBS, DEFINITION, 200);
        String job = JOBS + "/daily";
        request("PUT", job, DEFINITION, 400);
        request("PUT", job + "?expectedVersion=0", DEFINITION, 400);
        request("PUT", job + "?expectedVersion=1&expectedVersion=2", DEFINITION, 400);
        request("PUT", job + "?expectedVersion=1", DEFINITION.replace("daily", "other"), 400);
        request("POST", job + "/trigger", "{\"jobCode\":\"other\"}", 400);
        request("POST", job + "/trigger", "{\"delay\":\"PT-1S\"}", 400);
        request("POST", job + "/trigger", "{\"delay\":\"P366D\"}", 400);
        requestWithOperator("POST", job + "/trigger", "{}", "o".repeat(257), 400);
        requestWithOperator("POST", job + "/trigger", "{}", "ops\tbad", 400);
        request("POST", job + "/disable/extra", null, 404);
        assertEquals(initial, get(job));
        assertEquals(0, get(APP + "/runs").path("total").asInt());

        String run = request("POST", job + "/trigger", null, 200).asString();
        String path = APP + "/runs/" + run;
        request("POST", path + "/cancel", "{\"reason\":\"" + "r".repeat(2049) + "\"}", 400);
        request("POST", path + "/cancel", null, 200);
        request("POST", path + "/cancel", "{\"reason\":\"" + "r".repeat(2049) + "\"}", 400);
        request("POST", path + "/rerun", "{}", 400);
        assertEquals(1, get(APP + "/runs").path("total").asInt());

        String chunkedJob = """
                {"jobCode":"bigBatch","handlerName":"report","trigger":{"type":"MANUAL"},"dispatch":{"mode":"SHARDING","shardCount":1205},"enabled":true}
                """;
        request("POST", JOBS, chunkedJob, 200);
        String bigRun = request("POST", JOBS + "/bigBatch/trigger", null, 200).asString();
        assertEquals(1205, get(APP + "/runs/" + bigRun + "/shards?page=1&size=1").path("total").asInt());
    }

    @Test
    void testPageBoundariesAndApplicationScopedRunDetails() throws Exception {
        request("POST", JOBS, DEFINITION, 200);
        request("POST", JOBS, DEFINITION.replace("daily", "weekly"), 200);
        request("POST", APPS + "/beta/jobs", DEFINITION, 200);
        assertEquals(2, get(APPS).size());

        JsonNode second = get(JOBS + "?page=2&size=1");
        assertEquals(2, second.path("total").asInt());
        assertEquals("weekly", second.at("/items/0/definition/jobCode").asString());
        JsonNode empty = get(JOBS + "?page=3&size=1");
        assertEquals(0, empty.path("items").size());
        assertEquals(2, empty.path("total").asInt());
        for (String query : List.of("page=0", "size=-1", "size=201", "page=invalid")) {
            request("GET", JOBS + "?" + query, null, 400);
        }
        String run = request("POST", JOBS + "/daily/trigger", "{}", 200).asString();
        assertEquals(0, get(APP + "/runs?jobCode=weekly").path("total").asInt());
        assertEquals(run, get(APP + "/runs?jobCode=daily").at("/items/0/runId").asString());
        assertEquals(1, get(APP + "/runs?status=RUNNING").path("total").asInt());
        assertEquals(0, get(APP + "/runs?status=FAILED").path("total").asInt());
        request("GET", APP + "/runs?status=INVALID", null, 400);
        request("GET", APP + "/runs?status=", null, 400);
        request("GET", APP + "/runs?status=FAILED&status=RUNNING", null, 400);
        request("POST", JOBS + "/weekly/trigger", null, 200);
        request("POST", APPS + "/beta/jobs/daily/trigger", null, 200);
        JsonNode filtered = get(APP + "/runs?jobCode=daily&status=RUNNING&size=1");
        assertEquals(1, filtered.path("total").asInt());
        assertEquals(run, filtered.at("/items/0/runId").asString());
        assertEquals(0, get(APP + "/runs?jobCode=daily&status=CANCELLED").path("total").asInt());
        assertEquals(1, get(APP + "/runs/" + run + "/shards").path("total").asInt());
        String foreign = APPS + "/beta/runs/" + run + "/shards";
        request("GET", foreign, null, 404);
        request("GET", foreign + "/0/attempts", null, 404);
        request("GET", foreign + "/0/attempts/1/logs", null, 404);
        request("GET", JOBS + "/absent", null, 404);
    }

    @Test
    void testWorkerRejectsIncompleteIdentityLeaseAndUnauthorizedOutcome() throws Exception {
        request("POST", WORKER + "register", """
                {"workerId":"node","handlers":["report"],"capacity":1}
                """, 400);
        request("POST", WORKER + "register", """
                {"appCode":"alpha","workerId":"node","handlers":["report"],"capacity":1,"jobs":[{"overwrite":true}]}
                """, 400);
        request("POST", WORKER + "poll", """
                {"appCode":"alpha","maxShards":1,"waitMillis":0}
                """, 400);
        request("POST", WORKER + "poll", """
                {"appCode":"alpha","workerId":"node","maxShards":1,"waitMillis":0}
                """, 404);
        request("POST", WORKER + "heartbeat", """
                {"appCode":"alpha","workerId":"node","sequence":0,"running":[]}
                """, 400);
        request("POST", WORKER + "heartbeat", """
                {"appCode":"alpha","workerId":"node","sequence":1,"running":[]}
                """, 404);
        request("POST", WORKER + "heartbeat", """
                {"appCode":"alpha","workerId":"node","sequence":1,"running":[],"logs":[{"lines":["abc"]}]}
                """, 400);
        request("POST", WORKER + "complete", """
                {"appCode":"alpha","workerId":"node","status":"SUCCEEDED","retryable":false}
                """, 400);
        String missingStatus = """
                {"appCode":"alpha","workerId":"node","attemptId":{"runId":"r","shardIndex":0,"attemptEpoch":1},"retryable":false}
                """;
        request("POST", WORKER + "complete", missingStatus, 400);
        request("POST", WORKER + "complete", missingStatus.replace("\"retryable\"", "\"status\":\"LOST\",\"retryable\""), 400);
        assertEquals(0, get(APP + "/workers").path("total").asInt());
    }

    private JsonNode get(String path) throws IOException, InterruptedException {
        return request("GET", path, null, 200);
    }

    private JsonNode request(String method, String path, @Nullable String body, int expected)
            throws IOException, InterruptedException {
        return requestWithOperator(method, path, body, "operator-a", expected);
    }

    private JsonNode requestWithOperator(String method, String path, @Nullable String body, String operator, int expected)
            throws IOException, InterruptedException {
        HttpRequest.BodyPublisher input = body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body);
        URI uri = URI.create("http://127.0.0.1:" + server.getPort() + path);
        HttpRequest request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json").header("X-Operator", operator)
                .method(method, input).build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(expected, response.statusCode(), () -> method + " " + path + " " + response.body());
        JsonNode envelope = JSON.readTree(response.body());
        assertEquals(expected == 200, envelope.path("success").asBoolean());
        assertFalse(envelope.path("traceId").asString().isBlank());
        if (expected >= 400) {
            assertTrue(envelope.path("data").isNull());
            String errorCode = envelope.path("errorCode").asString();
            if (expected == 413) {
                assertEquals("PAYLOAD_TOO_LARGE", errorCode);
            } else if (expected == 400) {
                assertEquals("INVALID_ARGUMENT", errorCode);
            } else if (expected == 404 && path.startsWith(WORKER)) {
                assertEquals("WORKER_UNREGISTERED", errorCode);
            } else {
                assertFalse(errorCode.isBlank());
            }
            assertFalse(envelope.path("errorMessage").asString().isBlank());
        }
        return envelope.path("data");
    }
}
