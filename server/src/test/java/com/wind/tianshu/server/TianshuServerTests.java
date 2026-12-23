package com.wind.tianshu.server;

import com.wind.tianshu.protocol.CompleteRequest;
import com.wind.tianshu.protocol.ExecutionOutcome;
import com.wind.tianshu.protocol.HeartbeatRequest;
import com.wind.tianshu.protocol.PollRequest;
import com.wind.tianshu.protocol.PollResponse;
import com.wind.tianshu.protocol.ShardAssignment;
import com.wind.tianshu.protocol.WorkerApi;
import com.wind.tianshu.server.service.SchedulerSettings;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TianshuServerTests {

    private final JsonMapper mapper = JsonMapper.builder().build();

    private final HttpClient client = HttpClient.newHttpClient();

    private TianshuServer server;

    @BeforeEach
    void setUp() throws Exception {
        server = TianshuServer.start(new ServerOptions(0, "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1",
                null, null, SchedulerSettings.defaults()), Clock.systemUTC());
    }

    @AfterEach
    void tearDown() {
        server.close();
    }

    /**
     * 通过 HTTP 走完整链路：管理 API 创建并触发任务，Worker 协议领取、心跳与回报，再从管理 API 查到运行成功。
     */
    @Test
    void testManagementAndWorkerApiEndToEnd() throws Exception {
        HttpResponse<String> created = send("POST", "/api/v1/apps/order/jobs", Map.of("name", "settle",
                "handler", "settleHandler", "shardingTotal", 2, "shardingParameters", Map.of("1", "east"),
                "retryBackoff", "PT5S"));
        assertEquals(201, created.statusCode(), created.body());
        assertEquals("PT5S", mapper.readTree(created.body()).at("/config/retryBackoff").asString());

        HttpResponse<String> triggered = send("POST", "/api/v1/apps/order/jobs/settle/trigger",
                Map.of("requestId", "q1", "jobParameter", "2026-12-22"));
        String runId = mapper.readTree(triggered.body()).get("runId").asString();

        send("POST", WorkerApi.HEARTBEAT, new HeartbeatRequest("order", "w1", Set.of("settleHandler"), 4, List.of()));
        HttpResponse<String> polled = send("POST", WorkerApi.POLL,
                new PollRequest("order", "w1", Set.of("settleHandler"), 4, 0));
        List<ShardAssignment> assignments = mapper.readValue(polled.body(), PollResponse.class).assignments();
        assertEquals(2, assignments.size());
        assertEquals("east", assignments.get(1).shardParameter());
        assertEquals("2026-12-22", assignments.get(1).jobParameter());

        for (ShardAssignment assignment : assignments) {
            HttpResponse<String> completed = send("POST", WorkerApi.COMPLETE,
                    new CompleteRequest("w1", assignment.ref(), ExecutionOutcome.SUCCEEDED, false, null));
            assertEquals(204, completed.statusCode());
        }
        HttpResponse<String> stale = send("POST", WorkerApi.COMPLETE,
                new CompleteRequest("w1", assignments.getFirst().ref(), ExecutionOutcome.SUCCEEDED, false, null));

        JsonNode detail = mapper.readTree(send("GET", "/api/v1/runs/" + runId, null).body());
        assertEquals(409, stale.statusCode());
        assertEquals("SUCCEEDED", detail.at("/run/state").asString());
        assertEquals("SUCCEEDED", detail.at("/shards/1/state").asString());
    }

    /**
     * 参数错误返回 400，对象不存在返回 404，版本冲突返回 409。
     */
    @Test
    void testErrorStatusMapping() throws Exception {
        send("POST", "/api/v1/apps/order/jobs", Map.of("name", "settle", "handler", "settleHandler"));

        assertEquals(400, send("POST", "/api/v1/apps/order/jobs", Map.of("name", "bad", "handler", "x",
                "cron", "not-a-cron")).statusCode());
        assertEquals(404, send("GET", "/api/v1/apps/order/jobs/missing", null).statusCode());
        assertEquals(409, send("PUT", "/api/v1/apps/order/jobs/settle", Map.of("handler", "settleHandler",
                "version", 7)).statusCode());
        assertEquals(200, send("GET", "/health", null).statusCode());
    }

    private HttpResponse<String> send(String method, String path, Object body) throws Exception {
        HttpRequest.BodyPublisher publisher = body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body));
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.port() + path))
                .method(method, publisher)
                .header("Content-Type", "application/json")
                .build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
