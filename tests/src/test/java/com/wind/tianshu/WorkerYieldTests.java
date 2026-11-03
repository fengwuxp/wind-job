package com.wind.tianshu;

import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkerPhase;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.http.WindJobHttpHandler;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import com.wind.tianshu.spring.boot.WindTianshuWorkerLifecycle;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.Banner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * tests 模拟发布退出：真实 Spring Boot Starter、Worker HTTP、正式文件 Store 与业务 H2 表。
 * 协议兼容用例仅替换远端报文，不替换本地 Client 校验；不代表容器或真实业务迁移验收。
 *
 * @author wuxp
 * @since 2026-11-03
 */
class WorkerYieldTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final JobKey KEY = new JobKey("billing", "dated-batch");
    private static final String HANDLER = "batch";
    private static final HandlerCapability SAFE = new HandlerCapability("dated-batch-v2", RecoveryMode.NONE, true);

    @TempDir
    Path directory;

    /**
     * 首批已提交但业务尚未退出时，关闭不能释放分片；退出后第二实例在原 Run/分片续做剩余记录。
     * 失败恢复关闭且预算为一，证明正常让出并非失败重试；最终数据库每条业务记录仅处理一次。
     */
    @Test
    void testStarterYieldResumesRemainingBusinessInSameRun() throws Exception {
        String businessUrl = businessDatabase();
        JdbcTemplate business = business(businessUrl);
        Gate firstGate = new Gate(true);
        Gate secondGate = new Gate(false);
        try (Server server = new Server(directory.resolve("scheduler")); var pool = Executors.newSingleThreadExecutor()) {
            ConfigurableApplicationContext first = application(server, businessUrl, firstGate, true, true);
            WindTianshuWorkerLifecycle firstLifecycle = first.getBean(WindTianshuWorkerLifecycle.class);
            try {
                JobRun run = server.trigger();
                assertTrue(firstGate.committed.await(5, TimeUnit.SECONDS));
                var work = server.store.queryWorkItems(run.runId(), null, 10).getFirst();
                String firstOwner = server.store.queryAttempts(work.workItemId(), 0, 10).getFirst().workerId();
                try (ConfigurableApplicationContext second = application(server, businessUrl, secondGate, true, true)) {
                    var closing = pool.submit(first::close);
                    await(() -> server.draining(firstOwner));
                    assertFalse(secondGate.committed.await(200, TimeUnit.MILLISECONDS), "旧业务未退出，第二实例不能处理该片");
                    assertFalse(closing.isDone());
                    assertEquals(1, server.store.queryAttempts(work.workItemId(), 0, 10).size());
                    assertEquals(JobWorkItemState.CLAIMED, server.store.findWorkItem(work.workItemId()).state());
                    assertEquals(1, processed(business));
                    firstGate.release.countDown();
                    closing.get(8, TimeUnit.SECONDS);
                    await(() -> server.store.findRun(run.runId()).state() == JobRunState.SUCCEEDED);
                    assertEquals(3, processed(business));
                    assertEquals(3, business.queryForObject("SELECT SUM(processed_count) FROM pending_record", Integer.class));
                    var attempts = server.store.queryAttempts(work.workItemId(), 0, 10);
                    assertEquals(2, attempts.size());
                    assertEquals(ExecutionAttemptState.YIELDED, attempts.getFirst().state());
                    assertEquals(ExecutionAttemptState.SUCCEEDED, attempts.getLast().state());
                    assertNotEquals(firstOwner, attempts.getLast().workerId());
                    assertEquals(2, attempts.getLast().attemptNumber());
                    assertEquals(run.runId(), server.store.findWorkItem(work.workItemId()).runId());
                    assertEquals("2026-11-03", server.store.findRun(run.runId()).parameters());
                    assertFalse(firstLifecycle.isRunning());
                    assertTrue(second.getBean(WindTianshuWorkerLifecycle.class).isRunning());
                }
            } finally {
                firstGate.release.countDown();
                first.close();
            }
        }
    }

    /** 缺省声明的普通任务在关闭期间继续完成有效授权内的业务，不被隐式取消或让出。 */
    @Test
    void testOrdinaryHandlerDrainsWithoutYieldCapability() throws Exception {
        String businessUrl = businessDatabase();
        Gate gate = new Gate(true);
        try (Server server = new Server(directory.resolve("scheduler")); var pool = Executors.newSingleThreadExecutor()) {
            ConfigurableApplicationContext context = application(server, businessUrl, gate, false, true);
            try {
                JobRun run = server.trigger();
                assertTrue(gate.committed.await(5, TimeUnit.SECONDS));
                var work = server.store.queryWorkItems(run.runId(), null, 10).getFirst();
                String owner = server.store.queryAttempts(work.workItemId(), 0, 10).getFirst().workerId();
                var closing = pool.submit(context::close);
                await(() -> server.draining(owner));
                assertFalse(closing.isDone());
                gate.release.countDown();
                closing.get(8, TimeUnit.SECONDS);
                assertEquals(3, processed(business(businessUrl)));
                assertEquals(JobRunState.SUCCEEDED, server.store.findRun(run.runId()).state());
                var attempts = server.store.queryAttempts(work.workItemId(), 0, 10);
                assertEquals(1, attempts.size());
                assertEquals(ExecutionAttemptState.SUCCEEDED, attempts.getFirst().state());
            } finally {
                gate.release.countDown();
                context.close();
            }
        }
    }

    /** 已声明可让出的单批任务实际正常返回时仍表示成功，关闭意图不能反向改写业务完成事实。 */
    @Test
    void testNormalReturnRemainsSuccessDuringShutdown() throws Exception {
        String businessUrl = businessDatabase();
        Gate gate = new Gate(true);
        try (Server server = new Server(directory.resolve("scheduler")); var pool = Executors.newSingleThreadExecutor()) {
            ConfigurableApplicationContext context = application(server, businessUrl, gate, true, false);
            try {
                JobRun run = server.trigger();
                assertTrue(gate.committed.await(5, TimeUnit.SECONDS));
                var work = server.store.queryWorkItems(run.runId(), null, 10).getFirst();
                String owner = server.store.queryAttempts(work.workItemId(), 0, 10).getFirst().workerId();
                var closing = pool.submit(context::close);
                await(() -> server.draining(owner));
                gate.release.countDown();
                closing.get(8, TimeUnit.SECONDS);
                assertEquals(1, processed(business(businessUrl)));
                assertEquals(JobRunState.SUCCEEDED, server.store.findRun(run.runId()).state());
                assertEquals(ExecutionAttemptState.SUCCEEDED, server.store.queryAttempts(work.workItemId(), 0, 10).getFirst().state());
            } finally {
                gate.release.countDown();
                context.close();
            }
        }
    }

    /** 旧领取响应缺新能力字段时按 false 读取；其它必需字段缺失及将旧响应用作新能力授权仍拒绝。 */
    @Test
    void testOldClaimResponseDefaultsOnlyYieldCapability() throws Exception {
        HandlerCapability old = new HandlerCapability("old-v1", RecoveryMode.NONE);
        Instant now = Instant.now();
        var assignment = new ShardExecutionAssignment(new JobContext(KEY, "run", "work", 0, 1, null, "attempt", 1, now),
                HANDLER, "2026-11-03", now.plusSeconds(30), now.plusSeconds(60), now, old);
        ObjectNode payload = MAPPER.valueToTree(assignment);
        ((ObjectNode) payload.required("handlerCapability")).remove("safeYield");
        AtomicReference<ObjectNode> response = new AtomicReference<>(payload);
        AtomicReference<JsonNode> received = new AtomicReference<>();
        HttpServer listener = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        listener.setExecutor(executor);
        listener.createContext("/worker/v2/claims", exchange -> {
            try (exchange) {
                received.set(MAPPER.readTree(exchange.getRequestBody().readAllBytes()));
                ObjectNode envelope = MAPPER.createObjectNode().put("version", 2);
                envelope.putArray("result").add(response.get());
                byte[] bytes = MAPPER.writeValueAsBytes(envelope);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        listener.start();
        try (HttpSchedulerClient client = new HttpSchedulerClient(URI.create("http://127.0.0.1:" + listener.getAddress().getPort() + "/worker/v2/"),
                KEY.application(), Duration.ofSeconds(2))) {
            var claims = client.claimShards(claim(client, old, "old"));
            assertEquals(1, claims.size());
            assertFalse(claims.getFirst().handlerCapability().safeYield());
            assertFalse(received.get().required("handlerCapabilities").required(HANDLER).has("safeYield"));
            HandlerCapability stronger = new HandlerCapability(old.contractId(), RecoveryMode.NONE, true);
            assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class,
                    () -> client.claimShards(claim(client, stronger, "stronger"))).getError());
            ObjectNode incomplete = payload.deepCopy();
            ((ObjectNode) incomplete.required("context")).remove("attemptNumber");
            response.set(incomplete);
            assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class,
                    () -> client.claimShards(claim(client, old, "missing"))).getError());
        } finally {
            listener.stop(0);
            executor.shutdown();
            assertTrue(executor.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    /** 正式 HTTP 仍接受旧成功回报；新让出字段的字符串/null不能被强制转换而改变执行事实。 */
    @Test
    void testHttpReportDefaultsMissingYieldAndRejectsInvalidTypes() throws Exception {
        HandlerCapability old = new HandlerCapability("old-v1", RecoveryMode.NONE);
        try (Server server = new Server(directory.resolve("scheduler"));
             HttpSchedulerClient client = new HttpSchedulerClient(server.workerUri(), KEY.application(), Duration.ofSeconds(2));
             HttpClient http = HttpClient.newHttpClient()) {
            client.declareHandler(KEY.application(), HANDLER, old);
            server.trigger();
            var assignment = client.claimShards(claim(client, old, "claim")).getFirst();
            client.startAttempt(assignment.context().attemptId(), client.workerId(), "start");
            ObjectNode report = MAPPER.createObjectNode().put("version", 2).put("attemptId", assignment.context().attemptId())
                    .put("outcome", "SUCCEEDED").put("detail", "完成").put("retryable", false);
            assertEquals(400, rawReport(http, server, client, report.deepCopy().put("yieldRequested", "true")));
            assertEquals(400, rawReport(http, server, client, report.deepCopy().putNull("yieldRequested")));
            assertEquals(ExecutionAttemptState.ACTIVE, server.store.findAttempt(assignment.context().attemptId()).state());
            assertEquals(200, rawReport(http, server, client, report));
            assertEquals(ExecutionAttemptState.SUCCEEDED, server.store.findAttempt(assignment.context().attemptId()).state());
            assertEquals(JobWorkItemState.SUCCEEDED, server.store.findWorkItem(assignment.context().shardRunId()).state());
        }
    }

    private static int rawReport(HttpClient http, Server server, HttpSchedulerClient client, ObjectNode body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(server.workerUri().resolve("reports")).header("Content-Type", "application/json")
                .header("X-Wind-Application", KEY.application()).header("X-Wind-Worker", client.workerId())
                .timeout(Duration.ofSeconds(3)).POST(HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(body))).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)).statusCode();
    }

    private static ClaimWorkRequest claim(HttpSchedulerClient client, HandlerCapability capability, String request) {
        return new ClaimWorkRequest(KEY.application(), client.workerId(), request, Map.of(HANDLER, capability), 1, true);
    }

    private String businessDatabase() {
        String url = "jdbc:h2:file:" + directory.resolve("business");
        JdbcTemplate jdbc = business(url);
        jdbc.execute("CREATE TABLE pending_record(id INT PRIMARY KEY, business_date VARCHAR(10) NOT NULL, processed_count INT NOT NULL)");
        jdbc.update("INSERT INTO pending_record VALUES(1,'2026-11-03',0),(2,'2026-11-03',0),(3,'2026-11-03',0)");
        return url;
    }

    private static JdbcTemplate business(String url) {
        return new JdbcTemplate(new DriverManagerDataSource(url, "sa", ""));
    }

    private static int processed(JdbcTemplate jdbc) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM pending_record WHERE processed_count=1", Integer.class);
    }

    private static ConfigurableApplicationContext application(Server server, String businessUrl, Gate gate, boolean safe, boolean streaming) {
        Map<String, Object> settings = new HashMap<>();
        settings.put("spring.application.name", KEY.application());
        settings.put("wind.tianshu.server-uri", server.rootUri());
        settings.put("wind.tianshu.capacity", 1);
        settings.put("wind.tianshu.poll-interval", "25ms");
        settings.put("wind.tianshu.renew-interval", "250ms");
        settings.put("wind.tianshu.safety-margin", "50ms");
        settings.put("wind.tianshu.status-interval", "50ms");
        settings.put("wind.tianshu.request-timeout", "2s");
        settings.put("wind.tianshu.shutdown-grace", "5s");
        settings.put("spring.lifecycle.timeout-per-shutdown-phase", "7s");
        settings.put("sample.business-url", businessUrl);
        settings.put("sample.safe-yield", safe);
        settings.put("sample.streaming", streaming);
        SpringApplication app = new SpringApplication(BusinessApplication.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        app.setRegisterShutdownHook(false);
        app.setBannerMode(Banner.Mode.OFF);
        app.setLogStartupInfo(false);
        app.setDefaultProperties(settings);
        app.addInitializers(context -> context.getBeanFactory().registerSingleton("businessGate", gate));
        return app.run("--spring.config.name=tianshu-yield-test");
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "等待业务或生命周期状态超时");
            TimeUnit.MILLISECONDS.sleep(10);
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class BusinessApplication {

        @Bean
        JdbcTemplate businessJdbc(Environment environment) {
            return business(environment.getRequiredProperty("sample.business-url"));
        }

        @Bean
        HandlerBinding<LocalDate> datedBatch(JdbcTemplate businessJdbc, Gate businessGate, Environment environment) {
            boolean safe = environment.getRequiredProperty("sample.safe-yield", Boolean.class);
            HandlerCapability capability = new HandlerCapability(SAFE.contractId(), RecoveryMode.NONE, safe);
            WindDataflowJobHandler<LocalDate, Integer> dataflow = new WindDataflowJobHandler<>() {
                @Override
                public List<Integer> fetch(LocalDate date, WindJobExecution execution) {
                    var context = execution.context();
                    return businessJdbc.queryForList("SELECT id FROM pending_record WHERE business_date=? AND processed_count=0 "
                                    + "AND MOD(id,?)=? ORDER BY id LIMIT 1", Integer.class, date.toString(), context.shardCount(), context.shardIndex());
                }

                @Override
                public void process(LocalDate date, List<Integer> batch, WindJobExecution execution) throws InterruptedException {
                    for (Integer id : batch) {
                        businessJdbc.update("UPDATE pending_record SET processed_count=processed_count+1 WHERE id=? AND processed_count=0", id);
                    }
                    businessGate.committed.countDown();
                    if (!businessGate.release.await(8, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("测试业务未获得退出边界放行");
                    }
                }
            };
            WindJobHandler<LocalDate> handler = WindDataflowJobHandlers.singleBatch(dataflow);
            if (environment.getRequiredProperty("sample.streaming", Boolean.class)) {
                handler = WindDataflowJobHandlers.streaming(dataflow);
            }
            return new HandlerBinding<>(HANDLER, capability, LocalDate::parse, handler);
        }
    }

    static final class Gate {
        final CountDownLatch committed = new CountDownLatch(1);
        final CountDownLatch release;

        Gate(boolean blocked) {
            release = new CountDownLatch(blocked ? 1 : 0);
        }
    }

    private static final class Server implements AutoCloseable {
        private final EmbeddedSchedulerStore store;
        private final WindJobServer scheduler;
        private final HttpServer listener;
        private final ExecutorService executor = Executors.newFixedThreadPool(8);

        private Server(Path path) throws IOException {
            store = EmbeddedSchedulerStore.create(path, MAPPER, new SpringCronScheduleCalculator());
            scheduler = new WindJobServer(store, Clock.systemDefaultZone(), Duration.ofSeconds(5));
            listener = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
            listener.setExecutor(executor);
            listener.createContext("/worker/v2/", new WindJobHttpHandler(scheduler));
            listener.start();
        }

        private String rootUri() {
            return "http://127.0.0.1:" + listener.getAddress().getPort() + "/";
        }

        private URI workerUri() {
            return URI.create(rootUri() + "worker/v2/");
        }

        private JobRun trigger() {
            ExecutionPolicy policy = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ofHours(1), Duration.ofMinutes(1), null);
            scheduler.createJob(KEY, HANDLER, "2026-11-03", policy, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
            return scheduler.triggerJob(KEY, "trigger", null);
        }

        private boolean draining(String owner) {
            return store.queryWorkers(KEY.application(), null, 10).stream()
                    .anyMatch(observation -> observation.status().workerId().equals(owner) && observation.status().phase() == WorkerPhase.DRAINING);
        }

        @Override
        public void close() throws InterruptedException {
            listener.stop(0);
            executor.shutdown();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            store.close();
        }
    }
}
