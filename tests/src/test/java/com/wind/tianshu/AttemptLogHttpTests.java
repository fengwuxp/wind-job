package com.wind.tianshu;

import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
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

import java.net.URI;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * 日志接入使用真实宿主和执行归属；日志迟到、查询和重放不改变业务执行事实。
 *
 * @author wuxp
 * @since 2026-11-07
 */
class AttemptLogHttpTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final HandlerCapability CAPABILITY = new HandlerCapability("logs-v1", RecoveryMode.NONE);

    @TempDir
    Path directory;

    /** 队列满时不在调度HTTP线程排空恶意或停顿的正文；连接拒绝可由原批重试恢复。 */
    @Test
    void testSaturatedLogQueueDoesNotBlockWorker() throws Exception {
        Path data = directory.resolve("scheduler");
        try (var ignored = EmbeddedSchedulerStore.create(data, MAPPER, new SpringCronScheduleCalculator())) {
        }
        var options = new WindJobServerOptions(data, "127.0.0.1", 0, 1, Duration.ofSeconds(5),
                new WindJobServerOptions.LogOptions(directory.resolve("logs"), Duration.ofDays(1), 32768, 262144));
        List<Socket> requests = new ArrayList<>();
        try (WindJobServerHost host = WindJobServerHost.start(options);
             HttpSchedulerClient worker = new HttpSchedulerClient(root(host).resolve("worker/v2/"), "billing", Duration.ofSeconds(2))) {
            try {
                for (int index = 0; index < 65; index++) {
                    requests.add(slowUpload(host, worker.workerId()));
                    // 每个提交后由同一调度线程完成正常声明，观察慢正文没有占用它。
                    worker.declareHandler("billing", "scan", CAPABILITY);
                }
                try (Socket rejected = slowUpload(host, worker.workerId())) {
                    rejected.setSoTimeout(2000);
                    assertEquals(-1, rejected.getInputStream().read(), "饱和时直接拒绝连接，不在调度线程等待正文");
                    worker.declareHandler("billing", "still-responsive", CAPABILITY);
                }
            } finally {
                for (Socket request : requests) {
                    request.close();
                }
            }
        }
    }

    private static Socket slowUpload(WindJobServerHost host, String worker) throws Exception {
        Socket socket = new Socket("127.0.0.1", host.address().getPort());
        String headers = "PUT /logs/v1/attempts/missing/batches/1 HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 2\r\nX-Wind-Application: billing\r\nX-Wind-Worker: " + worker + "\r\n\r\n";
        socket.getOutputStream().write(headers.getBytes(StandardCharsets.UTF_8));
        socket.getOutputStream().flush();
        return socket;
    }

    /** 未传完的日志正文只能占日志线程；单 HTTP 线程仍能完成探针和 Worker 声明。 */
    @Test
    void testSlowLogBodyDoesNotOccupySchedulerHttpThread() throws Exception {
        Path data = directory.resolve("scheduler");
        try (var ignored = EmbeddedSchedulerStore.create(data, MAPPER, new SpringCronScheduleCalculator())) {
        }
        var options = new WindJobServerOptions(data, "127.0.0.1", 0, 1, Duration.ofSeconds(5),
                new WindJobServerOptions.LogOptions(directory.resolve("logs"), Duration.ofDays(1), 32768, 262144));
        try (WindJobServerHost host = WindJobServerHost.start(options); HttpClient http = HttpClient.newHttpClient()) {
            try (Socket slow = new Socket("127.0.0.1", host.address().getPort());
                 HttpSchedulerClient worker = new HttpSchedulerClient(root(host).resolve("worker/v2/"), "billing", Duration.ofSeconds(2))) {
                String headers = "PUT /logs/v1/attempts/missing/batches/1 HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 2\r\nX-Wind-Application: billing\r\nX-Wind-Worker: " + worker.workerId() + "\r\n\r\n";
                slow.getOutputStream().write(headers.getBytes(StandardCharsets.UTF_8));
                slow.getOutputStream().flush();
                var waiting = http.sendAsync(HttpRequest.newBuilder(root(host).resolve("management/v1/applications/billing/attempt-logs/missing"))
                        .timeout(Duration.ofSeconds(3)).GET().build(), HttpResponse.BodyHandlers.ofString());
                assertThrows(TimeoutException.class, () -> waiting.get(150, TimeUnit.MILLISECONDS));
                worker.declareHandler("billing", "scan", CAPABILITY);
                assertEquals(200, http.send(HttpRequest.newBuilder(root(host).resolve("health/ready"))
                        .timeout(Duration.ofSeconds(2)).GET().build(), HttpResponse.BodyHandlers.ofString()).statusCode());
                slow.getOutputStream().write("{}".getBytes(StandardCharsets.UTF_8));
                slow.getOutputStream().flush();
                assertEquals(404, waiting.get(3, TimeUnit.SECONDS).statusCode());
            }
        }
    }

    /** 独立发行可以显式启用归档，不靠代码注入；未配置时保持原宿主行为。 */
    @Test
    void testExplicitLogEnvironmentConfiguration() {
        assertEquals(null, WindJobServerOptions.fromEnvironment(Map.of()).logs());
        assertThrows(IllegalArgumentException.class, () -> new WindJobServerOptions.LogOptions(directory, Duration.ofDays(1), 4096, 4096));
        assertEquals(6144, new WindJobServerOptions.LogOptions(directory, Duration.ofDays(1), 4096, 6144).maxTotalBytes());
        assertThrows(IllegalArgumentException.class, () -> WindJobServerOptions.fromEnvironment(Map.of("TIANSHU_LOG_ENABLED", "true")));
        var options = WindJobServerOptions.fromEnvironment(Map.of("TIANSHU_DATA_DIR", directory.toString(),
                "TIANSHU_LOG_ENABLED", "true", "TIANSHU_LOG_RETENTION_DAYS", "2",
                "TIANSHU_LOG_MAX_ATTEMPT_BYTES", "32768", "TIANSHU_LOG_MAX_TOTAL_BYTES", "262144"));
        assertEquals(Duration.ofDays(2), options.logs().retention());
        assertEquals(directory.resolve("logs"), options.logs().directory());
    }

    /** 已完成尝试的日志可迟到上报，关闭 Worker 和 Server 后仍可读；原批重放只有一份正文。 */
    @Test
    void testLateLogSurvivesWorkerExitAndServerReopen() throws Exception {
        Path data = directory.resolve("scheduler");
        try (var store = EmbeddedSchedulerStore.create(data, MAPPER, new SpringCronScheduleCalculator())) {
            store.declareHandler("billing", "scan", CAPABILITY);
            store.createJob(new JobKey("billing", "logs"), "scan", "input",
                    new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null),
                    JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
            store.acceptShardRun(new JobKey("billing", "logs"), 1, "first", Instant.now(), null);
        }
        var options = new WindJobServerOptions(data, "127.0.0.1", 0, 2, Duration.ofSeconds(10),
                new WindJobServerOptions.LogOptions(directory.resolve("logs"), Duration.ofDays(1), 32768, 262144));
        String attemptId;
        String workerId;
        ObjectNode batch;
        try (WindJobServerHost host = WindJobServerHost.start(options);
             HttpSchedulerClient worker = new HttpSchedulerClient(root(host).resolve("worker/v2/"), "billing", Duration.ofSeconds(2));
             HttpClient http = HttpClient.newHttpClient()) {
            workerId = worker.workerId();
            var grant = worker.claimShards(new ClaimWorkRequest("billing", workerId, "claim", Map.of("scan", CAPABILITY), 1, true)).getFirst();
            attemptId = grant.context().attemptId();
            worker.startAttempt(attemptId, workerId, "start");
            worker.report(new ReportExecutionRequest(attemptId, workerId, ExecutionOutcome.SUCCEEDED, null));
            batch = MAPPER.createObjectNode().put("lastSequence", 2).put("finished", true);
            batch.putArray("events").addObject().put("sequence", 2).put("time", Instant.now().toString())
                    .put("level", "INFO").put("logger", "business.logs").put("message", "完成业务 <script>纯文本</script>").put("truncated", false);
            var first = put(http, root(host), workerId, attemptId, batch);
            assertEquals(200, first.statusCode(), first.body());
            assertEquals(attemptId, MAPPER.readTree(first.body()).path("result").path("attemptId").asString());
            assertEquals(200, put(http, root(host), workerId, attemptId, batch).statusCode());
            ObjectNode different = batch.deepCopy().put("lastSequence", 3);
            assertEquals(409, put(http, root(host), workerId, attemptId, different).statusCode());
            assertEquals(403, put(http, root(host), UUID.randomUUID().toString(), attemptId, batch).statusCode());
            assertEquals(400, put(http, root(host), workerId, attemptId, batch.deepCopy().put("extra", true)).statusCode());
            assertEquals(400, put(http, root(host), workerId, attemptId, batch.deepCopy().put("lastSequence", "2")).statusCode());
        }
        try (WindJobServerHost host = WindJobServerHost.start(options); HttpClient http = HttpClient.newHttpClient()) {
            var response = http.send(HttpRequest.newBuilder(root(host).resolve("management/v1/applications/billing/attempt-logs/" + attemptId)).GET().build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(200, response.statusCode(), response.body());
            JsonNode page = MAPPER.readTree(response.body()).required("result");
            assertEquals("ENDED", page.required("state").asString());
            assertEquals(1, page.required("events").size());
            assertEquals(1, page.required("droppedCount").asLong());
            assertEquals(2, page.required("lastSequence").asLong());
            assertEquals("完成业务 <script>纯文本</script>", page.required("events").get(0).required("message").asString());
            assertFalse(page.required("hasMore").asBoolean());
            assertEquals(200, put(http, root(host), workerId, attemptId, batch).statusCode());
        }
        try (var store = EmbeddedSchedulerStore.open(data, MAPPER, new SpringCronScheduleCalculator())) {
            assertEquals("SUCCEEDED", store.findAttempt(attemptId).state().name());
            assertTrue(store.findAttempt(attemptId).finishedAt() != null);
        }
    }

    private static URI root(WindJobServerHost host) {
        return URI.create("http://127.0.0.1:" + host.address().getPort() + "/");
    }

    private static HttpResponse<String> put(HttpClient http, URI root, String workerId, String attemptId, JsonNode batch) throws Exception {
        return http.send(HttpRequest.newBuilder(root.resolve("logs/v1/attempts/" + attemptId + "/batches/1"))
                .timeout(Duration.ofSeconds(5)).header("Content-Type", "application/json")
                .header("X-Wind-Application", "billing").header("X-Wind-Worker", workerId)
                .PUT(HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(batch))).build(), HttpResponse.BodyHandlers.ofString());
    }
}
