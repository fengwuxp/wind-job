package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.WindJobServer;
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

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 近期运行的真实管理 HTTP 消费验证，使用正式文件存储与正常受理、授权、回报生成历史。
 *
 * @author wuxp
 * @since 2026-11-06
 */
class RecentRunHttpTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final JobKey KEY = new JobKey("billing", "daily +");
    private static final String PATH = "/management/v1/applications/billing/jobs/daily%20%2B/runs";

    @TempDir
    Path directory;

    /** 新模式按受理时间倒序完整分页；旧模式继续按 ID 升序，状态与受理窗口先筛选再限量。 */
    @Test
    void testRecentPaginationAndFiltersPreserveLegacyOrder() throws Exception {
        try (Session session = new Session(directory)) {
            List<JobRun> descending = session.runs.stream().sorted(Comparator.comparing(JobRun::acceptedAt)
                    .thenComparing(JobRun::runId).reversed()).toList();
            List<String> actual = new ArrayList<>();
            String cursor = null;
            do {
                String query = "?order=acceptedAtDesc&limit=2";
                if (cursor != null) {
                    query += "&cursor=" + encode(cursor);
                }
                JsonNode page = session.result(PATH + query);
                page.required("items").forEach(value -> actual.add(value.required("runId").asString()));
                cursor = page.required("nextCursor").isNull() ? null : page.required("nextCursor").asString();
                assertTrue(actual.size() <= descending.size());
            } while (cursor != null);
            assertEquals(descending.stream().map(JobRun::runId).toList(), actual);

            List<String> legacy = new ArrayList<>();
            session.result(PATH).forEach(value -> legacy.add(value.required("runId").asString()));
            assertEquals(session.runs.stream().map(JobRun::runId).sorted().toList(), legacy);
            JobRun lower = session.runs.get(2);
            JobRun upper = session.runs.get(8);
            JsonNode filtered = session.result(PATH + "?order=acceptedAtDesc&state=UNKNOWN&acceptedFrom="
                    + encode(lower.acceptedAt().toString()) + "&acceptedUntil=" + encode(upper.acceptedAt().toString()));
            List<String> expected = descending.stream().filter(run -> run.state().name().equals("UNKNOWN"))
                    .filter(run -> !run.acceptedAt().isBefore(lower.acceptedAt()) && run.acceptedAt().isBefore(upper.acceptedAt()))
                    .map(JobRun::runId).toList();
            List<String> found = new ArrayList<>();
            filtered.required("items").forEach(value -> found.add(value.required("runId").asString()));
            assertEquals(expected, found);
            assertTrue(filtered.required("nextCursor").isNull());
        }
    }

    /** 游标不能串用任务或条件；非法时间、重复参数、混合旧游标与不支持排序明确拒绝。 */
    @Test
    void testCursorIsBoundToScopeAndFilters() throws Exception {
        try (Session session = new Session(directory)) {
            JsonNode page = session.result(PATH + "?order=acceptedAtDesc&state=FAILED&limit=1");
            String cursor = encode(page.required("nextCursor").asString());
            assertEquals(1, session.result(PATH + "?order=acceptedAtDesc&state=FAILED&limit=1&cursor=" + cursor).required("items").size());
            for (String path : List.of(PATH + "?order=acceptedAtDesc&state=UNKNOWN&cursor=" + cursor,
                    PATH.replace("daily%20%2B", "other") + "?order=acceptedAtDesc&state=FAILED&cursor=" + cursor,
                    PATH.replace("billing", "other-app") + "?order=acceptedAtDesc&state=FAILED&cursor=" + cursor)) {
                assertEquals(400, session.get(path).statusCode());
            }
            for (String query : List.of("?order=other", "?order=acceptedAtDesc&cursor=invalid", "?order=acceptedAtDesc&afterRunId=x",
                    "?order=acceptedAtDesc&cursor=ew", "?order=acceptedAtDesc&cursor=bnVsbA", "?order=acceptedAtDesc&cursor=e30",
                    "?state=FAILED", "?order=acceptedAtDesc&state=bad", "?order=acceptedAtDesc&state=FAILED&state=UNKNOWN",
                    "?order=acceptedAtDesc&limit=101", "?order=acceptedAtDesc&limit=0", "?order=acceptedAtDesc&acceptedFrom=bad",
                    "?order=acceptedAtDesc&acceptedFrom=2026-01-02T00:00:00Z&acceptedUntil=2026-01-01T00:00:00Z")) {
                assertEquals(400, session.get(PATH + query).statusCode(), query);
            }
            assertEquals(404, session.get(PATH.replace("daily%20%2B", "missing") + "?order=acceptedAtDesc").statusCode());
            JsonNode empty = session.result(PATH + "?order=acceptedAtDesc&state=CANCELLED");
            assertTrue(empty.required("items").isEmpty());
            assertTrue(empty.required("nextCursor").isNull());
        }
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static final class Session implements AutoCloseable {
        private final WindJobServerHost host;
        private final HttpClient http = HttpClient.newHttpClient();
        private final List<JobRun> runs = new ArrayList<>();

        private Session(Path directory) {
            JsonMapper mapper = JsonMapper.builder().build();
            try (EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(directory, mapper, new SpringCronScheduleCalculator())) {
                WindJobServer server = new WindJobServer(store, Clock.systemUTC(), Duration.ofSeconds(30));
                HandlerCapability capability = new HandlerCapability("recent-v1", RecoveryMode.NONE);
                server.declareHandler(KEY.application(), "scan", capability);
                server.createJob(KEY, "scan", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                        Duration.ofMinutes(1), null), JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
                for (int index = 0; index < 9; index++) {
                    JobRun run = server.triggerJob(KEY, "run-" + index, null);
                    var grant = server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "claim-" + index,
                            Map.of("scan", capability), 1, true)).getFirst();
                    server.startAttempt(grant.context().attemptId(), "worker", "start-" + index);
                    ExecutionOutcome outcome = List.of(ExecutionOutcome.SUCCEEDED, ExecutionOutcome.FAILED, ExecutionOutcome.UNCONFIRMED).get(index % 3);
                    server.report(new ReportExecutionRequest(grant.context().attemptId(), "worker", outcome, "受控摘要"));
                    runs.add(server.findRun(run.runId()));
                }
            }
            host = WindJobServerHost.start(new WindJobServerOptions(directory, "127.0.0.1", 0, 4, Duration.ofSeconds(5)));
        }

        private HttpResponse<String> get(String path) throws Exception {
            return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + host.address().getPort() + path))
                    .timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
        }

        private JsonNode result(String path) throws Exception {
            HttpResponse<String> response = get(path);
            assertEquals(200, response.statusCode(), response.body());
            JsonNode envelope = MAPPER.readTree(response.body());
            assertEquals(1, envelope.required("version").asInt());
            return envelope.required("result");
        }

        @Override
        public void close() {
            http.close();
            host.close();
        }
    }
}
