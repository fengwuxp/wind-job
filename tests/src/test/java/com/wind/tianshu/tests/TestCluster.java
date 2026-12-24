package com.wind.tianshu.tests;

import com.wind.tianshu.core.WindJobContext;
import com.wind.tianshu.core.WindJobHandler;
import com.wind.tianshu.core.client.WindJobClient;
import com.wind.tianshu.core.client.WindJobRunView;
import com.wind.tianshu.core.enums.AttemptStatus;
import com.wind.tianshu.core.enums.JobRunStatus;
import com.wind.tianshu.client.HttpWindJobClient;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.core.protocol.ShardAttemptDirective;
import com.wind.tianshu.core.protocol.ShardAttemptId;
import com.wind.tianshu.core.protocol.ShardExecutionTask;
import com.wind.tianshu.core.protocol.WindTransportAuthenticator;
import com.wind.tianshu.core.protocol.WorkerCompleteRequest;
import com.wind.tianshu.core.protocol.WorkerHeartbeatRequest;
import com.wind.tianshu.core.protocol.WorkerHeartbeatResponse;
import com.wind.tianshu.core.protocol.WorkerPollRequest;
import com.wind.tianshu.core.protocol.WorkerPollResponse;
import com.wind.tianshu.core.protocol.WorkerRegisterRequest;
import com.wind.tianshu.core.protocol.enums.AttemptDirective;
import com.wind.tianshu.server.ServerOptions;
import com.wind.tianshu.server.TianshuServerApplication;
import com.wind.tianshu.server.clock.WindAuthoritativeClock;
import com.wind.tianshu.server.service.SchedulerSettings;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * 每个用例独占 H2 内存库和随机端口，多个 Server 只通过共享数据库协作。
 * 管理命令经 Java 客户端发送，控制台查询和故障注入经真实 HTTP 发送。
 */
final class TestCluster implements AutoCloseable {

    static final String APP = "order";

    static final String API = "/tianshu/api/v1/apps/" + APP;

    static final String WORKER = "/tianshu/worker/v1/";

    static final Duration HEARTBEAT = Duration.ofMillis(200);

    static final SchedulerSettings SETTINGS = new SchedulerSettings(Duration.ofSeconds(3), HEARTBEAT,
            Duration.ofSeconds(30), Duration.ofSeconds(2), Duration.ofMillis(40), Duration.ofMinutes(5), 100, 3);

    static final JsonMapper JSON = JsonMapper.builder().build();

    final ServerOptions options;

    final WindJobClient jobs;

    final String url;

    private final List<WindJobWorker> workers = new ArrayList<>();

    private final Map<String, Long> sequences = new HashMap<>();

    private final HttpClient http = HttpClient.newHttpClient();

    private final TianshuServerApplication server;

    private final Runnable closeManagement;

    TestCluster() throws IOException {
        this(0);
    }

    TestCluster(int port) throws IOException {
        this(port, null, new WindTransportAuthenticator.Noop());
    }

    TestCluster(WindAuthoritativeClock clock) throws IOException {
        this(clock, new WindTransportAuthenticator.Noop());
    }

    TestCluster(@Nullable WindAuthoritativeClock clock, WindTransportAuthenticator authenticator) throws IOException {
        this(0, clock, authenticator);
    }

    private TestCluster(int port, @Nullable WindAuthoritativeClock clock, WindTransportAuthenticator authenticator) throws IOException {
        options = new ServerOptions("127.0.0.1", port, "jdbc:h2:mem:" + UUID.randomUUID(), null, null, SETTINGS);
        server = TianshuServerApplication.start(options, clock, authenticator);
        url = "http://127.0.0.1:" + server.getPort();
        HttpWindJobClient management = new HttpWindJobClient(url, APP, authenticator);
        jobs = management;
        closeManagement = management::close;
    }

    WindJobWorker.Builder worker(String id) {
        return WindJobWorker.builder(url, APP).workerId(id).capacity(4)
                .heartbeatInterval(HEARTBEAT).pollWait(Duration.ofSeconds(1))
                .shutdownAwaitTimeout(Duration.ofMillis(100));
    }

    void start(WindJobWorker.Builder builder) {
        WindJobWorker worker = builder.build();
        workers.add(worker);
        worker.start();
    }

    JsonNode data(String path) throws Exception {
        JsonNode envelope = request(url, "GET", API + path, null, 200);
        assertTrue(envelope.path("success").asBoolean(), envelope::toString);
        assertFalse(envelope.path("traceId").asString().isBlank());
        return envelope.path("data");
    }

    JsonNode request(String base, String method, String path, @Nullable Object body, int expectedStatus)
            throws IOException, InterruptedException {
        HttpRequest.BodyPublisher publisher = body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body));
        HttpRequest request = HttpRequest.newBuilder(URI.create(base + path))
                .timeout(Duration.ofSeconds(10)).method(method, publisher)
                .header("Content-Type", "application/json").build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(expectedStatus, response.statusCode(), () -> method + " " + path + " " + response.body());
        return JSON.readTree(response.body());
    }

    JsonNode shards(String runId) throws Exception {
        return data("/runs/" + runId + "/shards").path("items");
    }

    void register(String worker, String handler) throws Exception {
        WorkerRegisterRequest registration = new WorkerRegisterRequest(APP, worker, Set.of(handler), 4, List.of());
        request(url, "POST", WORKER + "register", registration, 200);
        sequences.remove(worker);
    }

    List<ShardExecutionTask> poll(String address, String worker) throws Exception {
        WorkerPollRequest poll = new WorkerPollRequest(APP, worker, 4, 0);
        JsonNode response = request(address, "POST", WORKER + "poll", poll, 200);
        return JSON.treeToValue(response, WorkerPollResponse.class).tasks();
    }

    List<AttemptDirective> heartbeat(String worker, ShardAttemptId... attemptIds) throws Exception {
        long sequence = sequences.merge(worker, 1L, Long::sum);
        WorkerHeartbeatRequest beat = new WorkerHeartbeatRequest(APP, worker, sequence, List.of(attemptIds), List.of());
        JsonNode response = request(url, "POST", WORKER + "heartbeat", beat, 200);
        Map<ShardAttemptId, AttemptDirective> commands = JSON.treeToValue(response, WorkerHeartbeatResponse.class)
                .directives().stream().collect(Collectors.toMap(ShardAttemptDirective::attemptId, ShardAttemptDirective::directive));
        assertEquals(Set.copyOf(beat.running()), commands.keySet());
        return beat.running().stream().map(commands::get).toList();
    }

    void complete(String worker, ShardAttemptId attemptId, int expectedStatus) throws Exception {
        WorkerCompleteRequest request = new WorkerCompleteRequest(APP, worker, attemptId, AttemptStatus.SUCCEEDED,
                false, null, List.of());
        JsonNode response = request(url, "POST", WORKER + "complete", request, expectedStatus);
        if (expectedStatus == 409) {
            assertEquals("LEASE_FENCED", response.path("errorCode").asString());
        }
    }

    List<String> outcomes(String runId, int shardIndex) throws Exception {
        JsonNode items = data("/runs/" + runId + "/shards/" + shardIndex + "/attempts").path("items");
        List<String> outcomes = new ArrayList<>();
        for (JsonNode attempt : items) {
            outcomes.add(attempt.path("status").asString());
        }
        return outcomes;
    }

    WindJobRunView finished(String runId) throws Exception {
        await("运行终结 " + runId, () -> jobs.findRun(runId).orElseThrow().status() != JobRunStatus.RUNNING);
        return jobs.findRun(runId).orElseThrow();
    }

    static void await(String description, Callable<Boolean> condition) throws Exception {
        long started = System.nanoTime();
        while (!condition.call()) {
            if (System.nanoTime() - started > Duration.ofSeconds(10).toNanos()) {
                fail("等待超时 " + description);
            }
            Thread.sleep(25);
        }
    }

    @Override
    public void close() {
        for (WindJobWorker worker : workers.reversed()) {
            worker.close();
        }
        closeManagement.run();
        http.close();
        server.close();
    }

    /**
     * 让测试场景可以单独指定处理器标识和可观察的业务动作。
     */
    record Handler(String name, Consumer<WindJobContext> action) implements WindJobHandler {

        @Override
        public String getName() {
            return name;
        }

        @Override
        public void execute(WindJobContext context) {
            action.accept(context);
        }
    }
}
