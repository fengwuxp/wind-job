package com.wind.job.server.observability;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.definition.WindJobRetryPolicy;
import com.wind.job.core.enums.AttemptStatus;
import com.wind.job.core.enums.JobRunStatus;
import com.wind.job.core.enums.TriggerType;
import com.wind.job.core.protocol.JobRegistration;
import com.wind.job.core.protocol.ShardExecutionTask;
import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.core.protocol.WorkerCompleteRequest;
import com.wind.job.core.protocol.WorkerHeartbeatRequest;
import com.wind.job.core.protocol.WorkerPollRequest;
import com.wind.job.core.protocol.WorkerRegisterRequest;
import com.wind.job.server.ServerOptions;
import com.wind.job.server.WindJobServerApplication;
import com.wind.job.server.service.Scheduler;
import com.wind.job.server.service.SchedulerSettings;
import com.wind.job.server.spi.JobAlertEvent;
import com.wind.job.server.spi.WindJobAlertNotifier;
import com.wind.job.server.spi.WindJobTriggerStrategy;
import com.wind.job.server.spi.WindShardAllocationStrategy;
import com.wind.job.server.store.Store;
import com.wind.job.server.store.StoreSchema;
import org.h2.jdbcx.JdbcDataSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证 Prometheus {@code /metrics} 端点、事务回滚指标隔离、异常终态告警事件及 HMAC-SHA256 签名 Webhook 行为。
 */
class ObservabilityEndToEndTests {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final String TOKEN = "metrics-secret-token";
    private static final String READONLY_METRICS_TOKEN = "prometheus-readonly-token";
    private static final String HMAC_SECRET = "webhook-signing-secret";
    private static final String APP = "billing";

    @Test
    void testPrometheusMetricsEndpointEnforcesAuthAndExposesCountersAndGauges() throws Exception {
        SchedulerSettings settings = new SchedulerSettings(Duration.ofSeconds(30), Duration.ofSeconds(10),
                Duration.ofSeconds(30), Duration.ofSeconds(15), Duration.ofSeconds(1), Duration.ofMinutes(5),
                50, 3, Duration.ofHours(1));
        ServerOptions options = new ServerOptions("127.0.0.1", 0,
                "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1",
                null, null, settings, 6, null, TOKEN, null, null, READONLY_METRICS_TOKEN);

        try (WindJobServerApplication server = WindJobServerApplication.start(options);
             HttpClient client = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.getPort();

            HttpResponse<String> unauthorized = client.send(
                    HttpRequest.newBuilder(URI.create(base + "/metrics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(401, unauthorized.statusCode());
            assertEquals("UNAUTHORIZED", JSON.readTree(unauthorized.body()).path("errorCode").asString());

            // 只读指标令牌仅允许抓取 /metrics，调用管理接口或 Worker 接口必须返回 401。
            HttpResponse<String> readonlyOnAdmin = client.send(
                    HttpRequest.newBuilder(URI.create(base + "/wind-job/api/v1/apps"))
                            .header("Authorization", "Bearer " + READONLY_METRICS_TOKEN)
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(401, readonlyOnAdmin.statusCode());

            HttpResponse<String> readonlyOnWorker = client.send(
                    HttpRequest.newBuilder(URI.create(base + "/wind-job/worker/v1/poll"))
                            .header("Authorization", "Bearer " + READONLY_METRICS_TOKEN)
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString("{}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(401, readonlyOnWorker.statusCode());

            HttpResponse<String> wrongMethod = client.send(
                    HttpRequest.newBuilder(URI.create(base + "/metrics"))
                            .header("Authorization", "Bearer " + READONLY_METRICS_TOKEN)
                            .POST(HttpRequest.BodyPublishers.noBody())
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(405, wrongMethod.statusCode());
            assertEquals("METHOD_NOT_ALLOWED", JSON.readTree(wrongMethod.body()).path("errorCode").asString());

            postJson(client, base + "/wind-job/worker/v1/register",
                    new WorkerRegisterRequest(APP, "node-1", Set.of("settle"), 2, List.of(
                            new JobRegistration(WindJobDefinition.builder("settle").manual().build(), true))), 200);
            JsonNode triggered = postJson(client, base + "/wind-job/api/v1/apps/" + APP + "/jobs/settle/trigger",
                    Map.of(), 200);
            assertFalse(triggered.path("data").asString().isBlank());

            HttpResponse<String> pendingMetrics = client.send(
                    HttpRequest.newBuilder(URI.create(base + "/metrics"))
                            .header("Authorization", "Bearer " + READONLY_METRICS_TOKEN)
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, pendingMetrics.statusCode());
            assertTrue(pendingMetrics.body().contains("wind_job_pending_due_shards 1\n"), pendingMetrics.body());

            JsonNode claimed = postJson(client, base + "/wind-job/worker/v1/poll",
                    new WorkerPollRequest(APP, "node-1", 1, 0), 200);
            ShardExecutionTask task = JSON.treeToValue(claimed.path("tasks").get(0), ShardExecutionTask.class);
            postJson(client, base + "/wind-job/worker/v1/complete",
                    new WorkerCompleteRequest(APP, "node-1", task.attemptId(), AttemptStatus.SUCCEEDED,
                            false, null, List.of("done")), 204);

            HttpResponse<String> metricsResponse = client.send(
                    HttpRequest.newBuilder(URI.create(base + "/metrics"))
                            .header("Authorization", "Bearer " + TOKEN)
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, metricsResponse.statusCode());
            assertEquals("text/plain; version=0.0.4; charset=utf-8",
                    metricsResponse.headers().firstValue("Content-Type").orElseThrow());

            String body = metricsResponse.body();
            assertTrue(body.contains("# TYPE wind_job_runs_started_total counter"), body);
            assertTrue(body.contains("wind_job_runs_started_total{trigger_type=\"MANUAL\"} 1\n"), body);
            assertTrue(body.contains("wind_job_runs_completed_total{status=\"SUCCEEDED\"} 1\n"), body);
            assertTrue(body.contains("wind_job_attempts_completed_total{status=\"SUCCEEDED\"} 1\n"), body);
            assertTrue(body.contains("wind_job_http_rejected_requests_total{reason=\"UNAUTHORIZED\"} 3\n"), body);
            assertTrue(body.contains("wind_job_pending_due_shards 0\n"), body);
            assertTrue(body.contains("wind_job_oldest_pending_lag_millis 0\n"), body);
            assertTrue(body.contains("wind_job_db_connections{state=\"max\"} 6\n"), body);
            assertTrue(body.contains("# TYPE wind_job_clock_calibration_rtt_millis gauge\n"), body);
            assertTrue(body.contains("# TYPE wind_job_http_inflight_requests gauge\n"), body);
            assertTrue(body.contains("# TYPE wind_job_long_poll_parked gauge\n"), body);
            assertFalse(body.contains(APP), "运行指标不得包含动态 appCode 标签");
            assertFalse(body.contains("settle"), "运行指标不得包含动态 jobCode 标签");
            assertFalse(body.contains("node-1"), "运行指标不得包含动态 workerId 标签");
        }
    }

    @Test
    void testSignedWebhookAlertsFireOnlyOnTerminalRunFailureAndLostAttempts() throws Exception {
        BlockingQueue<CapturedWebhook> received = new LinkedBlockingQueue<>();
        AtomicInteger responseStatus = new AtomicInteger(202);
        HttpServer webhookServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        webhookServer.createContext("/alerts", exchange -> handleWebhook(exchange, received, responseStatus.get()));
        webhookServer.start();

        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-24T08:00:00Z"));
        SchedulerSettings settings = new SchedulerSettings(Duration.ofSeconds(30), Duration.ofSeconds(10),
                Duration.ofSeconds(30), Duration.ofSeconds(5), Duration.ofSeconds(5), Duration.ofMinutes(5),
                50, 3, Duration.ofHours(1));
        URI webhookUrl = URI.create("http://127.0.0.1:" + webhookServer.getAddress().getPort()
                + "/alerts?access_token=inline-token");
        ServerOptions options = new ServerOptions("127.0.0.1", 0,
                "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1",
                null, null, settings, 4, null, null, webhookUrl, HMAC_SECRET);

        try (WindJobServerApplication server = WindJobServerApplication.start(options, now::get);
             HttpClient client = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.getPort();

            WindJobDefinition retryableJob = WindJobDefinition.builder("retrySuccess")
                    .manual()
                    .retryPolicy(new WindJobRetryPolicy(1, Duration.ZERO, true))
                    .build();
            WindJobDefinition criticalJob = WindJobDefinition.builder("reconcileLedger")
                    .manual()
                    .retryPolicy(new WindJobRetryPolicy(0, Duration.ZERO, true))
                    .build();
            postJson(client, base + "/wind-job/worker/v1/register",
                    new WorkerRegisterRequest(APP, "worker-a", Set.of("retrySuccess", "reconcileLedger"), 4,
                            List.of(new JobRegistration(retryableJob, true),
                                    new JobRegistration(criticalJob, true))), 200);

            // 1. 中间可重试失败最终成功时，不得误报 RUN_FAILED。
            postJson(client, base + "/wind-job/api/v1/apps/" + APP + "/jobs/retrySuccess/trigger", Map.of(), 200);
            ShardExecutionTask firstTry = claimSingle(client, base, "worker-a");
            postJson(client, base + "/wind-job/worker/v1/complete",
                    new WorkerCompleteRequest(APP, "worker-a", firstTry.attemptId(), AttemptStatus.FAILED,
                            true, "瞬时抖动", List.of()), 204);
            ShardExecutionTask secondTry = claimSingle(client, base, "worker-a");
            postJson(client, base + "/wind-job/worker/v1/complete",
                    new WorkerCompleteRequest(APP, "worker-a", secondTry.attemptId(), AttemptStatus.SUCCEEDED,
                            false, null, List.of()), 204);
            assertTrue(received.isEmpty(), "中间重试恢复成功的运行不应触发告警");

            // 2. 未确认孤儿租约在两个心跳周期后由心跳收回，触发 ATTEMPT_LOST。
            String runId = postJson(client, base + "/wind-job/api/v1/apps/" + APP + "/jobs/reconcileLedger/trigger",
                    Map.of(), 200).path("data").asString();
            ShardExecutionTask orphanClaim = claimSingle(client, base, "worker-a");
            now.updateAndGet(t -> t.plusSeconds(21));
            postJson(client, base + "/wind-job/worker/v1/heartbeat",
                    new WorkerHeartbeatRequest(APP, "worker-a", 1, List.of(), List.of()), 200);

            CapturedWebhook orphanAlert = received.poll(5, TimeUnit.SECONDS);
            assertNotNull(orphanAlert, "孤儿租约回收应收到 ATTEMPT_LOST Webhook");
            orphanAlert.assertValidSignature(HMAC_SECRET);
            assertEquals("ATTEMPT_LOST", orphanAlert.eventHeader);
            assertEquals(JobAlertEvent.AlertType.ATTEMPT_LOST, orphanAlert.payload.type());
            assertEquals(APP, orphanAlert.payload.appCode());
            assertEquals("reconcileLedger", orphanAlert.payload.jobCode());
            assertEquals(runId, orphanAlert.payload.runId());
            assertEquals(orphanClaim.attemptId().shardIndex(), orphanAlert.payload.shardIndex());
            assertEquals(orphanClaim.attemptId().attemptEpoch(), orphanAlert.payload.attemptEpoch());
            assertEquals("worker-a", orphanAlert.payload.workerId());
            assertEquals(orphanClaim.traceId(), orphanAlert.payload.traceId());
            assertEquals("领取响应未确认", orphanAlert.payload.reason());

            // 3. 重新领取后终态不可重试失败，聚合为 RUN_FAILED 并携带失败原因。
            ShardExecutionTask fatalAttempt = claimSingle(client, base, "worker-a");
            postJson(client, base + "/wind-job/worker/v1/complete",
                    new WorkerCompleteRequest(APP, "worker-a", fatalAttempt.attemptId(), AttemptStatus.FAILED,
                            false, "渠道账单金额不平", List.of()), 204);

            CapturedWebhook failedAlert = received.poll(5, TimeUnit.SECONDS);
            assertNotNull(failedAlert, "运行终态失败应收到 RUN_FAILED Webhook");
            failedAlert.assertValidSignature(HMAC_SECRET);
            assertEquals("RUN_FAILED", failedAlert.eventHeader);
            assertEquals(JobAlertEvent.AlertType.RUN_FAILED, failedAlert.payload.type());
            assertEquals(runId, failedAlert.payload.runId());
            assertEquals(TriggerType.MANUAL, failedAlert.payload.triggerType());
            assertEquals("渠道账单金额不平", failedAlert.payload.reason());

            // 4. Webhook 下游返回 502 故障时，调度主事务不受影响，且指标记录 outcome="failed"。
            responseStatus.set(502);
            String secondRun = postJson(client, base + "/wind-job/api/v1/apps/" + APP + "/jobs/reconcileLedger/trigger",
                    Map.of(), 200).path("data").asString();
            ShardExecutionTask secondFatal = claimSingle(client, base, "worker-a");
            postJson(client, base + "/wind-job/worker/v1/complete",
                    new WorkerCompleteRequest(APP, "worker-a", secondFatal.attemptId(), AttemptStatus.FAILED,
                            false, "下游网关 502", List.of()), 204);
            assertNotNull(received.poll(5, TimeUnit.SECONDS));

            awaitMetric(client, base, "wind_job_alerts_total{outcome=\"sent\"} 2\n");
            awaitMetric(client, base, "wind_job_alerts_total{outcome=\"failed\"} 1\n");
            JsonNode runView = getJson(client, base + "/wind-job/api/v1/apps/" + APP + "/runs/" + secondRun);
            assertEquals("FAILED", runView.path("data").path("status").asString());
        } finally {
            webhookServer.stop(0);
        }
    }

    @Test
    void testRolledBackTransactionsNeverPolluteMetricsAndFullAlertQueueDropsNonBlockingly() throws Exception {
        JdbcDataSource dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        StoreSchema.initialize(dataSource);
        Store store = Store.create(dataSource, JSON);
        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-24T09:00:00Z"));
        SchedulerSettings settings = new SchedulerSettings(Duration.ofSeconds(30), Duration.ofSeconds(10),
                Duration.ofSeconds(30), Duration.ofSeconds(5), Duration.ofSeconds(1), Duration.ofMinutes(5),
                50, 3, Duration.ofHours(1));

        CountDownLatch enteredFirst = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        BlockingQueue<JobAlertEvent> delivered = new LinkedBlockingQueue<>();
        WindJobAlertNotifier blockingNotifier = event -> {
            if (enteredFirst.getCount() > 0) {
                enteredFirst.countDown();
                releaseFirst.await(5, TimeUnit.SECONDS);
            }
            delivered.add(event);
        };

        ServerMetrics metrics = new ServerMetrics();
        try (AsyncAlertDispatcher alerts = new AsyncAlertDispatcher(blockingNotifier, metrics, 1)) {
            Scheduler scheduler = Scheduler.create(store, now::get, settings,
                    WindJobTriggerStrategy.withDefaults(), WindShardAllocationStrategy.fairLoad(), metrics, alerts);

            // 广播作业在无在线节点时触发抛 409，以及真实已登记 afterCommit 回调的外层事务回滚，均不得污染指标或投递告警。
            scheduler.governance().saveJob(APP, WindJobDefinition.builder("broadcastNotify").manual().broadcast().build(),
                    true, null, "ops");
            assertThrows(WindProtocolException.class, () ->
                    scheduler.governance().triggerJob(APP, "broadcastNotify", Map.of(), null, null, "ops"));

            WindJobDefinition job = WindJobDefinition.builder("sync").manual()
                    .retryPolicy(new WindJobRetryPolicy(0, Duration.ZERO, false))
                    .build();
            scheduler.leases().register(new WorkerRegisterRequest(APP, "node-a", Set.of("sync"), 4,
                    List.of(new JobRegistration(job, true))));

            store.tx().executeWithoutResult(outerTx -> {
                scheduler.governance().triggerJob(APP, "sync", Map.of(), null, "rolled-back-req", "ops");
                ShardExecutionTask claimedInTx = scheduler.leases()
                        .tryClaim(new WorkerPollRequest(APP, "node-a", 1, 0)).tasks().getFirst();
                assertTrue(scheduler.leases().complete(new WorkerCompleteRequest(APP, "node-a",
                        claimedInTx.attemptId(), AttemptStatus.FAILED, false, "回滚前失败", List.of())));
                outerTx.setRollbackOnly();
            });
            assertEquals(0, store.runs().list(APP, null, null, 1, 10).total());
            assertEquals(0L, metrics.runsStarted(TriggerType.MANUAL));
            assertEquals(0L, metrics.runsCompleted(JobRunStatus.FAILED));
            assertEquals(0L, metrics.attemptsCompleted(AttemptStatus.FAILED));
            assertTrue(delivered.isEmpty());

            // 正常提交并构造租约过期回收（LOST）及历史清理指标。
            String run1 = scheduler.governance().triggerJob(APP, "sync", Map.of(), null, null, "ops");
            String run2 = scheduler.governance().triggerJob(APP, "sync", Map.of(), null, null, "ops");
            List<ShardExecutionTask> tasks = scheduler.leases()
                    .tryClaim(new WorkerPollRequest(APP, "node-a", 2, 0)).tasks();
            assertEquals(2, tasks.size());

            // 推进时钟使两条在途租约均到期：reap() 将产生 2 条 ATTEMPT_LOST 与 2 条 RUN_FAILED（共 4 条事件）。
            // 第 1 条阻塞在消费线程，第 2 条占满容量为 1 的队列，其余事件非阻塞丢弃并记入 dropped。
            now.updateAndGet(t -> t.plusSeconds(35));
            assertEquals(2, scheduler.reaper().reap());
            assertTrue(enteredFirst.await(3, TimeUnit.SECONDS));
            releaseFirst.countDown();

            alerts.close();
            assertEquals(2L, metrics.runsStarted(TriggerType.MANUAL));
            assertEquals(2L, metrics.runsCompleted(JobRunStatus.FAILED));
            assertEquals(2L, metrics.attemptsCompleted(AttemptStatus.LOST));
            assertEquals(4L, metrics.alerts(ServerMetrics.AlertOutcome.SENT)
                    + metrics.alerts(ServerMetrics.AlertOutcome.DROPPED));
            assertTrue(metrics.alerts(ServerMetrics.AlertOutcome.DROPPED) >= 1L);
            assertTrue(delivered.stream().anyMatch(e -> e.runId().equals(run1) || e.runId().equals(run2)));

            now.updateAndGet(t -> t.plus(Duration.ofHours(2)));
            assertEquals(2, scheduler.reaper().purgeHistory());
            assertEquals(2L, metrics.historyPurgedRuns());
            assertEquals(3L, metrics.historyPurgedAudits());
        }
    }

    @Test
    void testWebhookBodyStallTimeoutHostileNotifierSurvivalAndReasonLengthBound() throws Exception {
        JobAlertEvent oversized = JobAlertEvent.runFailed(APP, "job", "run-1", TriggerType.MANUAL,
                "x".repeat(JobAlertEvent.MAX_REASON_LENGTH + 500), Instant.EPOCH);
        assertEquals(JobAlertEvent.MAX_REASON_LENGTH, oversized.reason().length());

        // 1. 下游立即返回 200 响应头但挂起分块响应体时，Webhook 通知器必须在总截止时间内超时取消并快速关闭。
        CountDownLatch releaseStalledBody = new CountDownLatch(1);
        AtomicInteger requests = new AtomicInteger();
        ExecutorService httpThreads = Executors.newVirtualThreadPerTaskExecutor();
        HttpServer slowBodyServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        slowBodyServer.setExecutor(httpThreads);
        slowBodyServer.createContext("/stall", exchange -> {
            if (requests.incrementAndGet() == 1) {
                exchange.sendResponseHeaders(200, 0);
                exchange.getResponseBody().flush();
                try {
                    releaseStalledBody.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                exchange.close();
            } else {
                exchange.sendResponseHeaders(204, -1);
                exchange.close();
            }
        });
        slowBodyServer.start();
        try {
            URI stallUri = URI.create("http://127.0.0.1:" + slowBodyServer.getAddress().getPort()
                    + "/stall?token=secret-url-token");
            try (HttpWebhookAlertNotifier webhook = new HttpWebhookAlertNotifier(stallUri, HMAC_SECRET, JSON,
                    Duration.ofMillis(200), Duration.ofMillis(180))) {
                AlertDeliveryException timedOut = assertThrows(AlertDeliveryException.class,
                        () -> webhook.notify(oversized));
                assertTrue(timedOut.safeDiagnostic().contains("TIMEOUT"));
                assertFalse(timedOut.safeDiagnostic().contains("secret-url-token"));

                // 超时取消后，后续正常响应仍可投递成功。
                webhook.notify(oversized);
            }
        } finally {
            releaseStalledBody.countDown();
            slowBodyServer.stop(0);
            httpThreads.close();
        }

        // 2. 自定义通知器在抛错前设置线程中断位，且异常 getMessage() 自身抛错时，唯一消费线程仍继续存活消费后续事件。
        ServerMetrics metrics = new ServerMetrics();
        BlockingQueue<JobAlertEvent> recovered = new LinkedBlockingQueue<>();
        AtomicInteger attempts = new AtomicInteger();
        WindJobAlertNotifier hostileNotifier = event -> {
            if (attempts.incrementAndGet() == 1) {
                Thread.currentThread().interrupt();
                throw new RuntimeException() {
                    @Override
                    public String getMessage() {
                        throw new IllegalStateException("诊断消息损坏且包含敏感令牌");
                    }
                };
            }
            recovered.add(event);
        };
        try (AsyncAlertDispatcher dispatcher = new AsyncAlertDispatcher(hostileNotifier, metrics)) {
            JobAlertEvent first = JobAlertEvent.runFailed(APP, "job", "run-first", TriggerType.MANUAL, "fail-1", Instant.EPOCH);
            JobAlertEvent second = JobAlertEvent.runFailed(APP, "job", "run-second", TriggerType.MANUAL, "fail-2", Instant.EPOCH);
            dispatcher.publish(first);
            dispatcher.publish(second);
            JobAlertEvent receivedSecond = recovered.poll(3, TimeUnit.SECONDS);
            assertNotNull(receivedSecond);
            assertEquals("run-second", receivedSecond.runId());
        }
        assertEquals(1L, metrics.alerts(ServerMetrics.AlertOutcome.FAILED));
        assertEquals(1L, metrics.alerts(ServerMetrics.AlertOutcome.SENT));

        for (String blockedUrl : List.of(
                "http://169.254.169.254/latest/meta-data/",
                "http://100.100.100.200/latest/meta-data/",
                "http://[fe80::1]:8080/hook",
                "http://[fd00:ec2::254]/latest/meta-data/",
                "http://0.0.0.0:8080/hook",
                "http://metadata.google.internal/computeMetadata/v1/")) {
            assertThrows(IllegalArgumentException.class,
                    () -> HttpWebhookAlertNotifier.validateWebhookUrl(URI.create(blockedUrl)), blockedUrl);
        }
    }

    private static ShardExecutionTask claimSingle(HttpClient client, String base, String workerId) throws Exception {
        JsonNode poll = postJson(client, base + "/wind-job/worker/v1/poll",
                new WorkerPollRequest(APP, workerId, 1, 0), 200);
        assertEquals(1, poll.path("tasks").size());
        return JSON.treeToValue(poll.path("tasks").get(0), ShardExecutionTask.class);
    }

    private static void awaitMetric(HttpClient client, String base, String expectedLine) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        String latest = "";
        while (System.nanoTime() < deadline) {
            HttpResponse<String> response = client.send(
                    HttpRequest.newBuilder(URI.create(base + "/metrics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            latest = response.body();
            if (latest.contains(expectedLine)) {
                return;
            }
            Thread.sleep(25);
        }
        assertTrue(latest.contains(expectedLine), "未在超时时间内观察到预期指标: " + expectedLine + "\n实际:\n" + latest);
    }

    private static JsonNode getJson(HttpClient client, String url) throws IOException, InterruptedException {
        HttpResponse<String> response = client.send(
                HttpRequest.newBuilder(URI.create(url))
                        .header("Authorization", "Bearer " + TOKEN)
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode(), response::body);
        return JSON.readTree(response.body());
    }

    private static JsonNode postJson(HttpClient client, String url, Object payload, int expectedStatus)
            throws IOException, InterruptedException {
        HttpResponse<String> response = client.send(
                HttpRequest.newBuilder(URI.create(url))
                        .timeout(Duration.ofSeconds(5))
                        .header("Content-Type", "application/json")
                        .header("Authorization", "Bearer " + TOKEN)
                        .header("X-Operator", "tester")
                        .POST(HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(payload)))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(expectedStatus, response.statusCode(), response::body);
        if (expectedStatus == 204 || response.body().isBlank()) {
            return JSON.createObjectNode();
        }
        return JSON.readTree(response.body());
    }

    private static void handleWebhook(HttpExchange exchange, BlockingQueue<CapturedWebhook> sink, int status)
            throws IOException {
        try (exchange) {
            byte[] rawBody = exchange.getRequestBody().readAllBytes();
            JobAlertEvent event = JSON.readValue(rawBody, JobAlertEvent.class);
            sink.add(new CapturedWebhook(
                    exchange.getRequestHeaders().getFirst("X-Wind-Job-Event"),
                    exchange.getRequestHeaders().getFirst("X-Wind-Job-Event-Id"),
                    exchange.getRequestHeaders().getFirst("X-Wind-Job-Signature"),
                    rawBody,
                    event));
            exchange.sendResponseHeaders(status, -1);
        }
    }

    private record CapturedWebhook(@Nullable String eventHeader, @Nullable String eventIdHeader,
                                   @Nullable String signatureHeader, byte[] rawBody, JobAlertEvent payload) {

        void assertValidSignature(String secret) throws Exception {
            assertNotNull(eventIdHeader);
            assertEquals(payload.eventId(), eventIdHeader);
            assertNotNull(signatureHeader);
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            String expected = "sha256=" + HexFormat.of().formatHex(mac.doFinal(rawBody));
            assertEquals(expected, signatureHeader);
        }
    }
}
