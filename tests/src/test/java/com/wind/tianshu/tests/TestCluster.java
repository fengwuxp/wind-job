package com.wind.tianshu.tests;

import com.wind.tianshu.server.ServerOptions;
import com.wind.tianshu.server.TianshuServer;
import com.wind.tianshu.server.service.SchedulerSettings;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * 端到端测试底座：真实 HTTP 的 Server（H2 内存库）与管理 API 调用。心跳与租约缩短到秒级以加快测试。
 */
final class TestCluster {

    static final String APP = "order";

    static final Duration HEARTBEAT = Duration.ofSeconds(1);

    static final SchedulerSettings SETTINGS = new SchedulerSettings(Duration.ofSeconds(3), HEARTBEAT,
            Duration.ofSeconds(30), Duration.ofSeconds(1), Duration.ofMillis(100), Duration.ofMinutes(5), 100);

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private static final HttpClient HTTP = HttpClient.newHttpClient();

    final String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";

    TianshuServer startServer() throws Exception {
        return TianshuServer.start(new ServerOptions(0, jdbcUrl, null, null, SETTINGS), Clock.systemUTC());
    }

    static String url(TianshuServer server) {
        return "http://127.0.0.1:" + server.port();
    }

    static JsonNode createJob(TianshuServer server, Map<String, Object> job) throws Exception {
        return call(server, "POST", "/api/v1/apps/" + APP + "/jobs", job, 201);
    }

    static String trigger(TianshuServer server, String job) throws Exception {
        return call(server, "POST", "/api/v1/apps/" + APP + "/jobs/" + job + "/trigger",
                Map.of("requestId", UUID.randomUUID().toString()), 200).get("runId").asString();
    }

    static JsonNode run(TianshuServer server, String runId) throws Exception {
        return call(server, "GET", "/api/v1/runs/" + runId, null, 200);
    }

    static JsonNode call(TianshuServer server, String method, String path, Object body, int expectedStatus)
            throws Exception {
        HttpRequest.BodyPublisher publisher = body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(body));
        HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(URI.create(url(server) + path))
                .method(method, publisher).header("Content-Type", "application/json").build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(expectedStatus, response.statusCode(), response.body());
        return MAPPER.readTree(response.body());
    }

    /**
     * 等待运行进入终态并返回运行详情。
     */
    static JsonNode awaitRunFinished(TianshuServer server, String runId) throws Exception {
        Instant deadline = Instant.now().plusSeconds(20);
        while (Instant.now().isBefore(deadline)) {
            JsonNode detail = run(server, runId);
            if (!"RUNNING".equals(detail.at("/run/state").asString())) {
                return detail;
            }
            Thread.sleep(100);
        }
        return fail("运行未在 20s 内结束：" + runId);
    }

    static void await(String description, BooleanSupplier condition) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(20);
        while (!condition.getAsBoolean()) {
            if (Instant.now().isAfter(deadline)) {
                fail("等待超时：" + description);
            }
            Thread.sleep(50);
        }
    }
}
