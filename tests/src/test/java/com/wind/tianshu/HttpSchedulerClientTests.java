package com.wind.tianshu;

import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkerPhase;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.http.WindJobHttpHandler;
import com.wind.tianshu.spi.SchedulerClient;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.ObjectNode;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * 缺省无鉴权的可信内网 HTTP v2：验证声明范围、原子执行归属和通信故障，不宣称身份认证。
 * 使用真实回环 HTTP 与 H2，不证明跨主机部署或生产 TLS。
 *
 * @author wuxp
 * @since 2026-10-30
 */
class HttpSchedulerClientTests extends AbstractJdbcTests {

    private static final String APPLICATION = "warehouse";

    private static final HandlerCapability CAPABILITY = new HandlerCapability("scan-v1", RecoveryMode.NONE);

    private final AtomicReference<HttpHandler> endpoint = new AtomicReference<>();

    private HttpServer http;

    private ExecutorService requests;

    private WindJobServer server;

    private URI address;

    @BeforeEach
    void openEndpoint() throws Exception {
        server = new WindJobServer(store, clock, Duration.ofSeconds(30));
        endpoint.set(new WindJobHttpHandler(server));
        http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        requests = Executors.newVirtualThreadPerTaskExecutor();
        http.setExecutor(requests);
        http.createContext("/worker/", exchange -> endpoint.get().handle(exchange));
        http.start();
        address = URI.create("http://127.0.0.1:" + http.getAddress().getPort() + "/worker/v2/");
    }

    @AfterEach
    void closeEndpoint() throws InterruptedException {
        if (http != null) {
            http.stop(0);
        }
        if (requests != null) {
            requests.shutdownNow();
            assertTrue(requests.awaitTermination(5, TimeUnit.SECONDS));
        }
        if (server != null) {
            server.shutdownReconciliation();
            assertTrue(server.awaitReconciliationTermination(Duration.ofSeconds(5)));
        }
    }

    /** 无凭据即可完成业务；回报已提交但响应失败后切换 Server，不重新调用 Handler。 */
    @Test
    void testWorkerCompletesOverHttpAfterReportResponseIsLost() throws Exception {
        jdbc.execute("CREATE TABLE http_job_record (id INTEGER PRIMARY KEY, processed_count INTEGER NOT NULL)");
        jdbc.update("INSERT INTO http_job_record VALUES (0, 0), (1, 0), (2, 0), (3, 0)");
        AtomicBoolean lost = new AtomicBoolean();
        SchedulerClient fault = mock(SchedulerClient.class, delegatesTo(server));
        WindJobServer nextServer = new WindJobServer(peer, clock, Duration.ofSeconds(30));
        doAnswer(invocation -> {
            server.report(invocation.getArgument(0));
            if (lost.compareAndSet(false, true)) {
                endpoint.set(new WindJobHttpHandler(nextServer));
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "测试提交后响应丢失");
            }
            return null;
        }).when(fault).report(any());
        endpoint.set(new WindJobHttpHandler(fault));

        try (HttpSchedulerClient remote = client()) {
            HandlerBinding<String> binding = new HandlerBinding<>("scan", CAPABILITY, value -> value, (value, execution) -> {
                execution.checkActive();
                var context = execution.context();
                jdbc.update("UPDATE http_job_record SET processed_count = processed_count + 1 WHERE MOD(id, ?) = ?",
                        context.shardCount(), context.shardIndex());
            });
            WindJobWorker worker = new WindJobWorker(remote, APPLICATION, remote.workerId(), List.of(binding), 2,
                    Duration.ofMillis(25), Duration.ofSeconds(5), Duration.ofMillis(100));
            try {
                worker.start();
                server.createJob(job(), "scan", "input", policy(), JobDefinitionState.ENABLED, new Sharding(2, Map.of()));
                var run = server.triggerJob(job(), "http-trigger", null);
                awaitSucceeded(run.runId());
                assertTrue(lost.get());
                assertEquals(List.of(1, 1, 1, 1), jdbc.queryForList("SELECT processed_count FROM http_job_record ORDER BY id", Integer.class));
                var shards = server.queryWorkItems(run.runId(), null, 10);
                assertEquals(2, shards.size());
                for (var shard : shards) {
                    assertEquals(1, server.queryAttempts(shard.workItemId(), 0, 10).size());
                }
            } finally {
                worker.shutdown(Duration.ofSeconds(2));
                assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
            }
        } finally {
            jdbc.execute("DROP TABLE http_job_record");
        }
    }

    /** 跨 Server 重放领取仍须等待原 Worker 的开始许可，旧的非门控请求不能绕过 HTTP v2。 */
    @Test
    void testClaimsAndReportsReplayAcrossServersWithoutSession() {
        try (HttpSchedulerClient remote = client()) {
            String workerId = remote.workerId();
            remote.declareHandler(APPLICATION, "scan", CAPABILITY);
            server.createJob(job(), "scan", "input", policy(), JobDefinitionState.ENABLED);
            var run = server.triggerJob(job(), "claim-trigger", null);
            var legacy = new ClaimWorkRequest(APPLICATION, workerId, "same-claim", Map.of("scan", CAPABILITY), 1);
            assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class, () -> remote.claimShards(legacy)).getError());
            var shard = server.queryWorkItems(run.runId(), null, 1).getFirst();
            assertTrue(server.queryAttempts(shard.workItemId(), 0, 1).isEmpty());

            ClaimWorkRequest request = claim(workerId, "same-claim");
            var first = remote.claimShards(request).getFirst();
            assertEquals(shard.workItemId(), first.context().shardRunId());
            assertEquals(ExecutionAttemptState.GRANTED, store.findAttempt(first.context().attemptId()).state());
            endpoint.set(new WindJobHttpHandler(new WindJobServer(peer, clock, Duration.ofSeconds(30))));
            var replay = remote.claimShards(request).getFirst();
            assertEquals(first.context().attemptId(), replay.context().attemptId());
            assertEquals(ExecutionAttemptState.GRANTED, peer.findAttempt(replay.context().attemptId()).state());
            clock.advance(Duration.ofSeconds(3));
            remote.startAttempt(first.context().attemptId(), workerId, "start");
            assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(first.context().attemptId()).state());
            assertEquals(workerId, remote.workerId());
            assertTrue(remote.renew(first.context().attemptId(), workerId).leaseExpiresAt().isAfter(clock.instant()));
            server.cancelRun(first.context().runId());
            assertTrue(remote.renew(first.context().attemptId(), workerId).stopRequested());
            var report = new ReportExecutionRequest(first.context().attemptId(), workerId, ExecutionOutcome.SUCCEEDED, null);
            remote.report(report);
            remote.report(report);
            assertEquals(JobRunState.SUCCEEDED, server.findRun(first.context().runId()).state());
        }
    }

    /** 不同实例的正常声明不能续用对方授权；这不是抵御主动冒用声明身份的认证。 */
    @Test
    void testAttemptOwnershipAndReleaseRemainEnforced() {
        try (HttpSchedulerClient first = client(); HttpSchedulerClient second = client()) {
            assertNotEquals(first.workerId(), second.workerId());
            first.declareHandler(APPLICATION, "scan", CAPABILITY);
            assertEquals(SchedulerError.ACCESS_DENIED, assertThrows(SchedulerException.class,
                    () -> first.declareHandler("other-app", "scan", CAPABILITY)).getError());
            server.createJob(job(), "scan", "input", policy(), JobDefinitionState.ENABLED);
            server.triggerJob(job(), "owner-trigger", null);
            var assignment = first.claimShards(claim(first.workerId(), "claim")).getFirst();
            assertEquals(SchedulerError.EXECUTION_EXPIRED, assertThrows(SchedulerException.class,
                    () -> second.startAttempt(assignment.context().attemptId(), second.workerId(), "start")).getError());
            assertEquals(ExecutionAttemptState.GRANTED, store.findAttempt(assignment.context().attemptId()).state());
            first.releaseNotStarted(assignment.context().attemptId(), first.workerId(), "release", "关闭前让出");
            first.releaseNotStarted(assignment.context().attemptId(), first.workerId(), "release", "关闭前让出");
            assertEquals(1, server.queryAttempts(assignment.context().shardRunId(), 0, 10).size());
        }
    }

    /** 同一原始进程 ID 在不同应用下必须生成不同归属；声明范围内也不能修改请求体的应用。 */
    @Test
    void testRawDeclaredApplicationScopeDoesNotAliasAnotherApplication() throws Exception {
        String workerId = UUID.randomUUID().toString();
        try (HttpClient raw = HttpClient.newHttpClient()) {
            ObjectNode declaration = message().put("handlerKey", "scan");
            declaration.set("capability", mapper.valueToTree(CAPABILITY));
            assertEquals(200, raw(raw, "declarations", APPLICATION, workerId, declaration).statusCode());
            assertEquals(200, raw(raw, "declarations", "other-app", workerId, declaration).statusCode());
            server.createJob(job(), "scan", "input", policy(), JobDefinitionState.ENABLED);
            var run = server.triggerJob(job(), "raw-trigger", null);
            ObjectNode request = message().put("requestId", "same-id").put("capacity", 1);
            request.set("handlerCapabilities", mapper.valueToTree(Map.of("scan", CAPABILITY)));
            var foreign = raw(raw, "claims", "other-app", workerId, request);
            assertEquals(200, foreign.statusCode());
            assertTrue(mapper.readTree(foreign.body()).required("result").isEmpty());
            var granted = raw(raw, "claims", APPLICATION, workerId, request);
            assertEquals(200, granted.statusCode());
            String attemptId = mapper.readTree(granted.body()).required("result").get(0).required("context").required("attemptId").stringValue();
            ObjectNode start = message().put("attemptId", attemptId).put("requestId", "start");
            assertEquals(409, raw(raw, "starts", "other-app", workerId, start).statusCode());
            assertEquals(ExecutionAttemptState.GRANTED, store.findAttempt(attemptId).state());
            assertEquals(200, raw(raw, "starts", APPLICATION, workerId, start).statusCode());
            ObjectNode report = message().put("attemptId", attemptId).put("outcome", "SUCCEEDED").put("retryable", false);
            report.putNull("detail");
            assertEquals(409, raw(raw, "reports", "other-app", workerId, report).statusCode());
            assertEquals(200, raw(raw, "reports", APPLICATION, workerId, report).statusCode());
            assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
            declaration.put("application", "other-app");
            assertEquals(400, raw(raw, "declarations", APPLICATION, workerId, declaration).statusCode());
        }
    }

    /** 缺省请求不附加凭据，也不读写旧认证记录；旧记录仍可用于迁移后的审计。 */
    @Test
    void testDefaultTransportNeedsNoCredentialsOrRegistrationRecords() {
        jdbc.update("INSERT INTO simulation_record VALUES ('worker', 'historical-worker', 'historical-value')");
        jdbc.update("INSERT INTO simulation_record VALUES ('worker_registration', 'historical-request', 'historical-id')");
        endpoint.set(exchange -> {
            assertNull(exchange.getRequestHeaders().getFirst("Authorization"));
            new WindJobHttpHandler(server).handle(exchange);
        });
        try (HttpSchedulerClient remote = client()) {
            remote.declareHandler(APPLICATION, "scan", CAPABILITY);
            assertTrue(remote.claimShards(claim(remote.workerId(), "empty")).isEmpty());
            assertEquals(2, jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record WHERE record_kind IN ('worker', 'worker_registration')", Integer.class));
            assertEquals("historical-value", jdbc.queryForObject("SELECT record_value FROM simulation_record WHERE record_kind = 'worker'", String.class));
            assertEquals("historical-id", jdbc.queryForObject("SELECT record_value FROM simulation_record WHERE record_kind = 'worker_registration'", String.class));
        }
    }

    /** 外部宿主可提供认证检查；拒绝应发生在能力声明持久化之前，不触发任何登录刷新。 */
    @Test
    void testOptionalAuthenticationBoundaryRejectsBeforeMutation() {
        endpoint.set(new WindJobHttpHandler(server, (exchange, application) -> {
            assertEquals(APPLICATION, application);
            throw new SchedulerException(SchedulerError.ACCESS_DENIED, "测试宿主拒绝请求");
        }));
        try (HttpSchedulerClient remote = client()) {
            assertEquals(SchedulerError.ACCESS_DENIED, assertThrows(SchedulerException.class,
                    () -> remote.declareHandler(APPLICATION, "scan", CAPABILITY)).getError());
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record", Integer.class));
        }
    }

    /** 缺少声明身份属于输入错误；旧认证端点和旧版本消息不能悄悄采用无鉴权语义。 */
    @Test
    void testMissingIdentityAndOldProtocolAreRejected() throws Exception {
        try (HttpClient raw = HttpClient.newHttpClient()) {
            String workerId = UUID.randomUUID().toString();
            ObjectNode declaration = message().put("handlerKey", "scan");
            declaration.set("capability", mapper.valueToTree(CAPABILITY));
            assertEquals(400, raw(raw, "declarations", APPLICATION, null, declaration).statusCode());
            assertEquals(404, raw(raw, "registrations", APPLICATION, workerId, message()).statusCode());
            declaration.put("version", 1);
            assertEquals(426, raw(raw, "declarations", APPLICATION, workerId, declaration).statusCode());
            URI oldAddress = address.resolve("../v1/declarations");
            HttpRequest old = HttpRequest.newBuilder(oldAddress).timeout(Duration.ofSeconds(2)).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(declaration))).build();
            assertEquals(404, raw.send(old, HttpResponse.BodyHandlers.ofString()).statusCode());
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record", Integer.class));
        }
    }

    /** 状态传输使用与执行一致的应用归属，重放和旧快照不改变后续观察。 */
    @Test
    void testWorkerStatusOverHttpKeepsOrderingAndApplicationScope() throws Exception {
        try (HttpSchedulerClient remote = client(); HttpClient raw = HttpClient.newHttpClient()) {
            WorkerStatus running = new WorkerStatus(APPLICATION, remote.workerId(), 1, WorkerPhase.RUNNING, 2, 1, Map.of("scan", CAPABILITY));
            remote.reportWorkerStatus(running);
            String owner = APPLICATION.length() + ":" + APPLICATION + ":" + remote.workerId();
            var first = server.queryWorkers(APPLICATION, null, 10).getFirst();
            assertEquals(owner, first.status().workerId());
            assertEquals(1, first.status().occupiedCapacity());
            clock.advance(Duration.ofSeconds(2));
            remote.reportWorkerStatus(running);
            assertEquals(first.observedAt(), server.queryWorkers(APPLICATION, null, 10).getFirst().observedAt());
            WorkerStatus draining = new WorkerStatus(APPLICATION, remote.workerId(), 3, WorkerPhase.DRAINING, 2, 1, Map.of("scan", CAPABILITY));
            remote.reportWorkerStatus(draining);
            remote.reportWorkerStatus(new WorkerStatus(APPLICATION, remote.workerId(), 2, WorkerPhase.RUNNING, 2, 0, Map.of()));
            assertEquals(WorkerPhase.DRAINING, server.queryWorkers(APPLICATION, null, 10).getFirst().status().phase());
            assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class, () -> remote.reportWorkerStatus(
                    new WorkerStatus(APPLICATION, remote.workerId(), 4, WorkerPhase.RUNNING, 2, 0, Map.of()))).getError());

            ObjectNode other = message().put("sequence", 1).put("phase", "RUNNING").put("capacity", 1).put("occupiedCapacity", 0);
            other.set("handlerCapabilities", mapper.createObjectNode());
            assertEquals(200, raw(raw, "status", "other-app", remote.workerId(), other).statusCode());
            assertEquals(1, server.queryWorkers("other-app", null, 10).size());
            assertEquals(3, server.queryWorkers(APPLICATION, null, 10).getFirst().status().sequence());
            other.put("sequence", -1);
            assertEquals(400, raw(raw, "status", APPLICATION, remote.workerId(), other).statusCode());
            assertEquals(3, server.queryWorkers(APPLICATION, null, 10).getFirst().status().sequence());
        }
    }

    /** 空闲 HTTP Worker 自动上报并在真实资源退出后给出停止观察。 */
    @Test
    void testIdleHttpWorkerPublishesStatusAndStops() throws Exception {
        try (HttpSchedulerClient remote = client()) {
            HandlerBinding<String> binding = new HandlerBinding<>("scan", CAPABILITY, value -> value, (parameters, execution) -> { });
            WindJobWorker worker = new WindJobWorker(remote, APPLICATION, remote.workerId(), List.of(binding), 1,
                    Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(10), Duration.ofMillis(25));
            try {
                worker.start();
                long until = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (server.queryWorkers(APPLICATION, null, 1).isEmpty() && System.nanoTime() < until) {
                    TimeUnit.MILLISECONDS.sleep(10);
                }
                assertEquals(WorkerPhase.RUNNING, server.queryWorkers(APPLICATION, null, 1).getFirst().status().phase());
                worker.shutdown();
                assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
                var stopped = server.queryWorkers(APPLICATION, null, 1).getFirst();
                assertEquals(WorkerPhase.STOPPED, stopped.status().phase());
                assertEquals(0, stopped.status().occupiedCapacity());
                assertEquals(Map.of("scan", CAPABILITY), stopped.status().handlerCapabilities());
            } finally {
                worker.shutdown();
                assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
            }
        }
    }

    /** 已返回响应头但消息体不结束仍须超时，不得伪装成空领取。 */
    @Test
    void testWholeResponseTimeoutDoesNotBecomeEmptyClaim() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try (HttpSchedulerClient remote = new HttpSchedulerClient(address, APPLICATION, Duration.ofMillis(250))) {
            endpoint.set(exchange -> {
                try (exchange) {
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, 0);
                    exchange.getResponseBody().write('{');
                    exchange.getResponseBody().flush();
                    try {
                        release.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            long start = System.nanoTime();
            assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class,
                    () -> remote.claimShards(claim(remote.workerId(), "timeout"))).getError());
            assertTrue(Duration.ofNanos(System.nanoTime() - start).compareTo(Duration.ofSeconds(3)) < 0);
        } finally {
            release.countDown();
        }
    }

    /** 真实 HTTP 响应体卡住时，关闭宽限仍须终止本地等待并保留未确认结果。 */
    @Test
    void testWorkerShutdownCancelsInFlightHttpReportWithinGrace() throws Exception {
        CountDownLatch reportEntered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger businessCalls = new AtomicInteger();
        HttpHandler delegate = new WindJobHttpHandler(server);
        endpoint.set(exchange -> {
            if (!exchange.getRequestURI().getPath().endsWith("/reports")) {
                delegate.handle(exchange);
                return;
            }
            try (exchange) {
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, 0);
                exchange.getResponseBody().write('{');
                exchange.getResponseBody().flush();
                reportEntered.countDown();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        try (HttpSchedulerClient remote = new HttpSchedulerClient(address, APPLICATION, Duration.ofSeconds(5))) {
            HandlerBinding<String> binding = new HandlerBinding<>("scan", CAPABILITY, value -> value,
                    (parameters, execution) -> businessCalls.incrementAndGet());
            WindJobWorker worker = new WindJobWorker(remote, APPLICATION, remote.workerId(), List.of(binding), 1,
                    Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(10));
            try {
                worker.start();
                server.createJob(job(), "scan", "input", policy(), JobDefinitionState.ENABLED);
                var run = server.triggerJob(job(), "blocked-http-report", null);
                assertTrue(reportEntered.await(5, TimeUnit.SECONDS));
                worker.shutdown(Duration.ofMillis(150));
                assertTrue(worker.awaitTermination(Duration.ofSeconds(2)), "关闭不能等待五秒的完整 HTTP 超时");
                assertEquals(1, businessCalls.get());
                assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
            } finally {
                release.countDown();
                worker.shutdown();
                assertTrue(worker.awaitTermination(Duration.ofSeconds(6)));
            }
        } finally {
            release.countDown();
        }
    }

    /** 缺失时间样本或空续租响应不能成为有效授权。 */
    @Test
    void testInvalidLeaseResponsesAreRejected() {
        try (HttpSchedulerClient remote = client()) {
            for (String payload : List.of("{\"version\":2,\"result\":null}",
                    "{\"version\":2,\"result\":{\"leaseExpiresAt\":\"2026-10-13T00:01:00Z\",\"stopRequested\":false}}")) {
                endpoint.set(response(payload));
                assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class,
                        () -> remote.renew("attempt", remote.workerId())).getError());
            }
        }
    }

    /** 版本溢出、旧版本、错误确认形状及超大消息都不能清除待确认回报。 */
    @Test
    void testMalformedReportAcknowledgementRemainsUnconfirmed() {
        try (HttpSchedulerClient remote = client()) {
            var report = new ReportExecutionRequest("attempt", remote.workerId(), ExecutionOutcome.SUCCEEDED, null);
            for (String payload : List.of("{\"version\":4294967298,\"result\":null}", "{\"version\":1,\"result\":null}",
                    "{\"version\":2,\"result\":false}", "{\"version\":2,\"result\":{}}",
                    "{\"version\":2,\"result\":null,\"error\":\"UNAVAILABLE\"}",
                    "{\"version\":2,\"result\":\"" + "x".repeat(1024 * 1024) + "\"}")) {
                endpoint.set(response(payload));
                assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class, () -> remote.report(report)).getError());
            }
        }
    }

    private HttpHandler response(String payload) {
        return exchange -> {
            try (exchange) {
                byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        };
    }

    private HttpResponse<String> raw(HttpClient client, String operation, String application, @Nullable String workerId, ObjectNode body) throws Exception {
        var request = HttpRequest.newBuilder(address.resolve(operation)).timeout(Duration.ofSeconds(2))
                .header("Content-Type", "application/json").header("X-Wind-Application", application)
                .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)));
        if (workerId != null) {
            request.header("X-Wind-Worker", workerId);
        }
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private ObjectNode message() {
        return mapper.createObjectNode().put("version", 2);
    }

    private HttpSchedulerClient client() {
        return new HttpSchedulerClient(address, APPLICATION, Duration.ofSeconds(2));
    }

    private ClaimWorkRequest claim(String workerId, String requestId) {
        return ClaimWorkRequest.withStartPermit(APPLICATION, workerId, requestId, Map.of("scan", CAPABILITY), 1);
    }

    private JobKey job() {
        return new JobKey(APPLICATION, "daily-scan");
    }

    private ExecutionPolicy policy() {
        return new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null);
    }

    /** 最坏 JSON 转义下仍能交付；capacity 为上限，大输入按字节分批，不能因裁剪数量丢失原请求内容。 */
    @Test
    void testEscapedInputFitsMessageAndLargeCapacityReturnsOneShard() {
        server.declareHandler(APPLICATION, "scan", CAPABILITY);
        JobKey key = new JobKey(APPLICATION, "escaped-input");
        String input = "\u0000".repeat(130_000);
        server.createJob(key, "scan", input, new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED, new Sharding(2, Map.of()));
        var run = server.triggerJob(key, "trigger", null);
        try (HttpSchedulerClient client = new HttpSchedulerClient(address, APPLICATION, Duration.ofSeconds(5))) {
            for (int i = 0; i < 2; i++) {
                var claim = new ClaimWorkRequest(APPLICATION, client.workerId(), "escaped-" + i, Map.of("scan", CAPABILITY), 128, true);
                var assignments = client.claimShards(claim);
                assertEquals(1, assignments.size());
                var assignment = assignments.getFirst();
                assertEquals(input, assignment.parameters());
                assertEquals(assignment.context(), client.claimShards(claim).getFirst().context());
                var changedCapacity = new ClaimWorkRequest(APPLICATION, client.workerId(), "escaped-" + i, Map.of("scan", CAPABILITY), 1, true);
                assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class, () -> client.claimShards(changedCapacity)).getError());
                client.startAttempt(assignment.context().attemptId(), client.workerId(), "start-" + i);
                client.report(new ReportExecutionRequest(assignment.context().attemptId(), client.workerId(), ExecutionOutcome.SUCCEEDED, "完成", false));
            }
        }
        assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
    }

    /** 小输入仍可批量领取；字节预算不把所有请求机械退化为单片。 */
    @Test
    void testSmallInputsStillClaimAsOneBatch() {
        server.declareHandler(APPLICATION, "scan", CAPABILITY);
        JobKey key = new JobKey(APPLICATION, "small-batch");
        server.createJob(key, "scan", "small", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED, new Sharding(2, Map.of()));
        var run = server.triggerJob(key, "trigger", null);
        try (HttpSchedulerClient client = new HttpSchedulerClient(address, APPLICATION, Duration.ofSeconds(5))) {
            var claim = new ClaimWorkRequest(APPLICATION, client.workerId(), "batch", Map.of("scan", CAPABILITY), 128, true);
            var assignments = client.claimShards(claim);
            assertEquals(2, assignments.size());
            assertEquals(assignments.stream().map(value -> value.context().attemptId()).toList(),
                    client.claimShards(claim).stream().map(value -> value.context().attemptId()).toList());
            for (var assignment : assignments) {
                client.startAttempt(assignment.context().attemptId(), client.workerId(), "start-" + assignment.context().shardIndex());
                client.report(new ReportExecutionRequest(assignment.context().attemptId(), client.workerId(), ExecutionOutcome.SUCCEEDED, "完成", false));
            }
        }
        assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
    }

    private void awaitSucceeded(String runId) throws InterruptedException {
        long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < until) {
            if (server.findRun(runId).state() == JobRunState.SUCCEEDED) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(10);
        }
        fail("HTTP 执行未在期限内完成");
    }
}
