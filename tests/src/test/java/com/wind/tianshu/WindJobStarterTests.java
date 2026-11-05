package com.wind.tianshu;

import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.server.bootstrap.WindJobServerHost;
import com.wind.tianshu.server.bootstrap.WindJobServerOptions;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spring.boot.WindTianshuWorkerLifecycle;
import com.wind.tianshu.support.WindJobStarterApplication;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.Banner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.beans.factory.NoUniqueBeanDefinitionException;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import javax.sql.DataSource;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 通过真实 SpringApplication 自动发现 Starter，使用正式 HTTP/文件 Store 和业务 H2 表。
 * 样本只在 tests 中模拟按日期分片处理待办记录，不声称已经迁移现行业务应用。
 *
 * @author wuxp
 * @since 2026-11-02
 */
class WindJobStarterTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private static final HandlerCapability CAPABILITY = new HandlerCapability("starter-v1", RecoveryMode.NONE);

    private static final String APPLICATION = "billing";

    private static final String JOBS = "/management/v1/applications/" + APPLICATION + "/jobs";

    @TempDir
    Path directory;

    /** 自动配置发现后，分片处理指定日期；应用重启使用新身份且不能覆盖管理方更新的任务配置。 */
    @Test
    void testAutoConfigurationProcessesBusinessAndPreservesConfigurationAcrossRestart() throws Exception {
        try (Server server = new Server(directory.resolve("scheduler"))) {
            String businessUrl = "jdbc:h2:file:" + directory.resolve("business");
            JdbcTemplate business = new JdbcTemplate(new DriverManagerDataSource(businessUrl, "sa", ""));
            business.execute("CREATE TABLE pending_record(id INT PRIMARY KEY, business_date VARCHAR(10) NOT NULL, processed_count INT NOT NULL)");
            for (int id = 1; id <= 8; id++) {
                String date = id <= 4 ? "2026-11-02" : "2026-11-03";
                business.update("INSERT INTO pending_record(id,business_date,processed_count) VALUES(?,?,0)", id, date);
            }
            Map<String, Object> settings = properties(server);
            settings.put("sample.business-url", businessUrl);
            String firstOwner;
            JsonNode firstRun;
            try (ConfigurableApplicationContext context = application(BusinessApplication.class, settings)) {
                assertTrue(server.get(JOBS).isEmpty(), "Starter 只声明处理器，不自动创建任务");
                server.post(JOBS, definition("daily", "2026-11-02", 4), 200);
                firstRun = server.post(JOBS + "/daily/runs", trigger("first"), 202);
                String run = firstRun.required("runId").asString();
                await(() -> server.get(JOBS + "/daily/runs/" + run).required("state").asString().equals("SUCCEEDED"));
                firstOwner = owner(server, run);
                assertEquals(4, business.queryForObject("SELECT COUNT(*) FROM pending_record WHERE business_date='2026-11-02' AND processed_count=1", Integer.class));
                assertEquals(0, business.queryForObject("SELECT SUM(processed_count) FROM pending_record WHERE business_date='2026-11-03'", Integer.class));
                assertTrue(context.getBean(WindTianshuWorkerLifecycle.class).isRunning());
            }
            ObjectNode update = MAPPER.createObjectNode().put("expectedVersion", 1).put("requestId", "managed-update")
                    .put("operatorId", "operator").put("reason", "处理下一业务日期");
            update.set("spec", spec("2026-11-03", 1));
            JsonNode managed = server.put(JOBS + "/daily/configuration", update);
            try (ConfigurableApplicationContext ignored = application(BusinessApplication.class, settings)) {
                assertEquals(managed, server.get(JOBS + "/daily"));
                JsonNode second = server.post(JOBS + "/daily/runs", trigger("second"), 202);
                String run = second.required("runId").asString();
                await(() -> server.get(JOBS + "/daily/runs/" + run).required("state").asString().equals("SUCCEEDED"));
                assertNotEquals(firstOwner, owner(server, run));
                assertEquals(8, business.queryForObject("SELECT COUNT(*) FROM pending_record WHERE processed_count=1", Integer.class));
                assertEquals(1, second.required("sharding").required("count").asInt());
                assertEquals("2026-11-02", firstRun.required("parameters").asString());
                assertEquals(4, firstRun.required("sharding").required("count").asInt());
                assertEquals(1, server.get(JOBS + "/daily/configuration-changes").size());
            }
        }
    }

    /** 没有本地处理器时，依赖存在本身不能创建网络客户端或开始请求。 */
    @Test
    void testNoBindingsRemainOffline() throws Exception {
        try (CountingServer server = new CountingServer()) {
            try (ConfigurableApplicationContext context = application(EmptyApplication.class, Map.of("wind.tianshu.server-uri", server.uri()))) {
                assertFalse(server.requested.await(250, TimeUnit.MILLISECONDS));
                assertTrue(context.getBeansOfType(WindTianshuWorkerLifecycle.class).isEmpty());
            }
        }
    }

    /** 明确禁用后，即使存在绑定也不要求有效连接配置，不声明或领取。 */
    @Test
    void testDisabledBindingsDoNotValidateConnectionOrContactServer() throws Exception {
        try (CountingServer server = new CountingServer()) {
            Map<String, Object> settings = new HashMap<>();
            settings.put("wind.tianshu.enabled", "false");
            settings.put("wind.tianshu.server-uri", server.uri());
            settings.put("wind.tianshu.application", "");
            try (ConfigurableApplicationContext context = application(SimpleApplication.class, settings)) {
                assertFalse(server.requested.await(250, TimeUnit.MILLISECONDS));
                assertTrue(context.getBeansOfType(WindTianshuWorkerLifecycle.class).isEmpty());
            }
        }
    }

    /** 显式应用范围优先于 spring.application.name，接入后只能领取该声明范围内的任务。 */
    @Test
    void testExplicitApplicationOverridesSpringApplicationName() throws Exception {
        try (Server server = new Server(directory.resolve("scheduler"))) {
            Map<String, Object> settings = properties(server);
            settings.put("spring.application.name", "not-billing");
            settings.put("wind.tianshu.application", APPLICATION);
            try (ConfigurableApplicationContext ignored = application(SimpleApplication.class, settings)) {
                server.post(JOBS, definition("ordinary", "input", 1), 200);
                String run = server.post(JOBS + "/ordinary/runs", trigger("trigger"), 202).required("runId").asString();
                await(() -> server.get(JOBS + "/ordinary/runs/" + run).required("state").asString().equals("SUCCEEDED"));
                assertEquals(1, server.get(JOBS).size());
            }
        }
    }

    /** 自动装配回调接收 Handler 与 decoder 的原始原因和执行身份，远端仍只保存受控摘要。 */
    @Test
    void testDiagnosticBeanReceivesOriginalFailuresWithoutExposingRemoteDetails() throws Exception {
        try (Server server = new Server(directory.resolve("scheduler"));
             ConfigurableApplicationContext context = application(DiagnosticApplication.class, properties(server))) {
            DiagnosticProbe probe = context.getBean(DiagnosticProbe.class);
            JsonNode handlerAttempt = diagnosticJob(server, "handler-failure", "handler", "FAILED");
            DiagnosticEvent handlerEvent = probe.events.poll(1, TimeUnit.SECONDS);
            assertNotNull(handlerEvent, "Starter 应将执行失败交给应用诊断出口");
            assertSame(probe.handlerFailure, handlerEvent.failure());
            assertEquals("handler-failure", handlerEvent.context().jobKey().name());
            assertEquals(APPLICATION, handlerEvent.context().jobKey().application());
            assertEquals(handlerAttempt.required("attemptId").asString(), handlerEvent.context().attemptId());
            assertEquals(handlerAttempt.required("workItemId").asString(), handlerEvent.context().shardRunId());
            assertFalse(handlerAttempt.toString().contains("sensitive-handler"));
            assertEquals(1, probe.handlerCalls.get());

            JsonNode decoderAttempt = diagnosticJob(server, "decoder-failure", "decode", "FAILED");
            DiagnosticEvent decoderEvent = probe.events.poll(1, TimeUnit.SECONDS);
            assertNotNull(decoderEvent, "解码失败也应进入应用诊断出口");
            assertSame(probe.decoderFailure, decoderEvent.failure());
            assertEquals("decoder-failure", decoderEvent.context().jobKey().name());
            assertEquals(decoderAttempt.required("attemptId").asString(), decoderEvent.context().attemptId());
            assertFalse(decoderAttempt.toString().contains("sensitive-decoder"));
            assertEquals(1, probe.handlerCalls.get(), "解码失败不得进入业务 Handler");
        }
    }

    /** 诊断出口抛异常不能覆盖业务失败、泄漏原文或阻止同一实例处理后续任务。 */
    @Test
    void testDiagnosticFailureDoesNotChangeBusinessResultOrBlockLaterWork() throws Exception {
        try (Server server = new Server(directory.resolve("scheduler"))) {
            Map<String, Object> settings = properties(server);
            settings.put("sample.observer-fails", "true");
            try (ConfigurableApplicationContext context = application(DiagnosticApplication.class, settings)) {
                DiagnosticProbe probe = context.getBean(DiagnosticProbe.class);
                JsonNode failed = diagnosticJob(server, "failed", "handler", "FAILED");
                DiagnosticEvent event = probe.events.poll(1, TimeUnit.SECONDS);
                assertNotNull(event, "必须实际调用失败的诊断出口，不能以未调用制造通过");
                assertSame(probe.handlerFailure, event.failure());
                assertEquals("FAILED", failed.required("state").asString());
                assertFalse(failed.toString().contains("sensitive-"));
                assertEquals("SUCCEEDED", diagnosticJob(server, "later", "success", "SUCCEEDED").required("state").asString());
                assertEquals(1, probe.successes.get());
                assertEquals(2, probe.handlerCalls.get());
                assertTrue(probe.events.isEmpty(), "成功任务不产生失败诊断");
            }
        }
    }

    /** 多个未指定优先级的诊断 Bean 明确拒绝启动，不静默丢弃或随机选择。 */
    @Test
    void testAmbiguousDiagnosticBeansFailBeforeNetworkDeclaration() throws Exception {
        try (CountingServer server = new CountingServer()) {
            RuntimeException failure = assertThrows(RuntimeException.class, () -> application(AmbiguousDiagnosticApplication.class,
                    Map.of("wind.tianshu.server-uri", server.uri(), "spring.application.name", APPLICATION)));
            Throwable cause = failure;
            while (cause.getCause() != null) {
                cause = cause.getCause();
            }
            assertInstanceOf(NoUniqueBeanDefinitionException.class, cause);
            assertFalse(server.requested.await(250, TimeUnit.MILLISECONDS));
        }
    }

    /** 多候选遵从 Spring 的显式 Primary 选择，只有被选中的诊断出口消费真实异常。 */
    @Test
    void testPrimaryDiagnosticBeanReceivesFailure() throws Exception {
        try (Server server = new Server(directory.resolve("scheduler"));
             ConfigurableApplicationContext context = application(PrimaryDiagnosticApplication.class, properties(server))) {
            DiagnosticProbe probe = context.getBean(DiagnosticProbe.class);
            diagnosticJob(server, "primary", "handler", "FAILED");
            DiagnosticEvent event = probe.events.poll(1, TimeUnit.SECONDS);
            assertNotNull(event);
            assertEquals("primary", event.observer());
            assertSame(probe.handlerFailure, event.failure());
            assertTrue(probe.events.isEmpty(), "其它候选不应收到广播");
        }
    }

    /** 启用且存在绑定时，缺少地址、非法地址/身份/容量和非正时长应在网络声明前失败。 */
    @Test
    void testInvalidConfigurationFailsBeforeNetworkDeclaration() throws Exception {
        try (CountingServer server = new CountingServer()) {
            Map<String, Object> valid = new HashMap<>(Map.of("wind.tianshu.server-uri", server.uri(), "spring.application.name", APPLICATION));
            Map<String, Object> missing = new HashMap<>(valid);
            missing.remove("wind.tianshu.server-uri");
            assertThrows(RuntimeException.class, () -> application(SimpleApplication.class, missing));
            for (Map<String, Object> invalid : List.of(
                    Map.<String, Object>of("wind.tianshu.server-uri", server.uri() + "worker/v2/"),
                    Map.<String, Object>of("wind.tianshu.application", "中文应用"),
                    Map.<String, Object>of("wind.tianshu.capacity", "129"),
                    Map.<String, Object>of("wind.tianshu.request-timeout", "0s"))) {
                Map<String, Object> settings = new HashMap<>(valid);
                settings.putAll(invalid);
                assertThrows(RuntimeException.class, () -> application(SimpleApplication.class, settings));
            }
            assertFalse(server.requested.await(250, TimeUnit.MILLISECONDS));
        }
    }

    /** 重复 handlerKey 不能只绑定一个或先声明一部分，应用启动必须明确失败。 */
    @Test
    void testDuplicateHandlerKeysFailBeforeNetworkDeclaration() throws Exception {
        try (CountingServer server = new CountingServer()) {
            assertThrows(RuntimeException.class, () -> application(DuplicateApplication.class,
                    Map.of("wind.tianshu.server-uri", server.uri(), "spring.application.name", APPLICATION)));
            assertFalse(server.requested.await(250, TimeUnit.MILLISECONDS));
        }
    }

    /** 自定义 Worker 的生命周期属于宿主，Starter 应退让而不是再启动第二个执行实例。 */
    @Test
    void testExistingWorkerBacksOffWithoutStartingAnotherRuntime() throws Exception {
        try (CountingServer server = new CountingServer()) {
            WindJobWorker custom;
            try (ConfigurableApplicationContext context = application(CustomWorkerApplication.class,
                    Map.of("wind.tianshu.server-uri", server.uri(), "spring.application.name", APPLICATION))) {
                custom = context.getBean(WindJobWorker.class);
                assertTrue(context.getBeansOfType(WindTianshuWorkerLifecycle.class).isEmpty());
                assertFalse(server.requested.await(250, TimeUnit.MILLISECONDS));
            }
            assertTrue(custom.awaitTermination(Duration.ofSeconds(2)));
        }
    }

    /** 正常关闭等待已开始的短任务完成并回报，再结束通讯；成功事实和业务输出都必须保留。 */
    @Test
    void testContextCloseWaitsForShortBusinessAndSuccessfulReport() throws Exception {
        try (Server server = new Server(directory.resolve("scheduler")); var pool = Executors.newSingleThreadExecutor()) {
            ConfigurableApplicationContext context = application(BlockingApplication.class, properties(server));
            Gate gate = context.getBean(Gate.class);
            WindTianshuWorkerLifecycle lifecycle = context.getBean(WindTianshuWorkerLifecycle.class);
            try {
                server.post(JOBS, definition("ordinary", "input", 1), 200);
                String run = server.post(JOBS + "/ordinary/runs", trigger("trigger"), 202).required("runId").asString();
                assertTrue(gate.entered.await(5, TimeUnit.SECONDS));
                var closing = pool.submit(context::close);
                assertThrows(TimeoutException.class, () -> closing.get(150, TimeUnit.MILLISECONDS));
                assertTrue(lifecycle.isRunning(), "在途业务未结束时不能假称生命周期已停止");
                gate.release.countDown();
                closing.get(8, TimeUnit.SECONDS);
                assertTrue(gate.finished.await(1, TimeUnit.SECONDS));
                assertFalse(lifecycle.isRunning());
                assertEquals("SUCCEEDED", server.get(JOBS + "/ordinary/runs/" + run).required("state").asString());
                lifecycle.stop();
                assertFalse(lifecycle.isRunning());
                assertThrows(IllegalStateException.class, lifecycle::start);
            } finally {
                gate.release.countDown();
                context.close();
            }
        }
    }

    /** 声明与服务端不兼容时启动失败；独立 JVM 应退出而非残留拥有者线程。 */
    @Test
    void testDeclarationFailureCleansUpAndDoesNotOverwriteCapability() throws Exception {
        try (Server server = new Server(directory.resolve("scheduler"));
             HttpSchedulerClient client = new HttpSchedulerClient(server.workerUri(), APPLICATION, Duration.ofSeconds(2))) {
            HandlerCapability original = new HandlerCapability("other-contract", RecoveryMode.NONE);
            client.declareHandler(APPLICATION, "scan", original);
            try (Child child = Child.start("fail-start", server.rootUri())) {
                assertEquals("START_FAILED", child.event());
                assertEquals(0, child.awaitExit());
            }
            client.declareHandler(APPLICATION, "scan", original);
            assertTrue(server.get(JOBS).isEmpty());
        }
    }

    /** Spring 超时继续销毁 Bean 不等于业务已退出；独立 JVM 仅验证自有运行资源最终收尾。 */
    @Test
    void testShutdownTimeoutDoesNotPretendBusinessExited() throws Exception {
        try (Server server = new Server(directory.resolve("scheduler")); Child child = Child.start("timeout", server.rootUri())) {
            assertEquals("STARTED", child.event());
            server.post(JOBS, definition("ordinary", "input", 1), 200);
            String run = server.post(JOBS + "/ordinary/runs", trigger("trigger"), 202).required("runId").asString();
            assertEquals("ENTERED", child.event());
            child.command("CLOSE");
            assertEquals("STILL_RUNNING", child.event());
            assertEquals("OPEN", server.get(JOBS + "/ordinary/runs/" + run).required("state").asString());
            child.command("RELEASE");
            assertEquals("FINISHED", child.event());
            assertEquals("STOPPED", child.event());
            assertEquals(0, child.awaitExit());
        }
    }

    private Map<String, Object> properties(Server server) {
        Map<String, Object> result = new HashMap<>();
        result.put("spring.application.name", APPLICATION);
        result.put("wind.tianshu.server-uri", server.rootUri());
        result.put("wind.tianshu.capacity", "2");
        result.put("wind.tianshu.poll-interval", "25ms");
        result.put("wind.tianshu.request-timeout", "2s");
        result.put("wind.tianshu.renew-interval", "1s");
        result.put("wind.tianshu.safety-margin", "100ms");
        result.put("wind.tianshu.status-interval", "100ms");
        result.put("wind.tianshu.shutdown-grace", "3s");
        result.put("spring.lifecycle.timeout-per-shutdown-phase", "5s");
        return result;
    }

    private static ConfigurableApplicationContext application(Class<?> source, Map<String, Object> settings) {
        SpringApplication application = new SpringApplication(source);
        application.setWebApplicationType(WebApplicationType.NONE);
        application.setRegisterShutdownHook(false);
        application.setBannerMode(Banner.Mode.OFF);
        application.setLogStartupInfo(false);
        application.setDefaultProperties(settings);
        return application.run("--spring.config.name=tianshu-starter-test");
    }

    private static String owner(Server server, String runId) throws Exception {
        JsonNode shard = server.get(JOBS + "/daily/runs/" + runId + "/shards").get(0);
        String work = shard.required("workItemId").asString();
        return server.get(JOBS + "/daily/runs/" + runId + "/shards/" + work + "/attempts")
                .get(0).required("workerId").asString();
    }

    private static ObjectNode spec(String input, int shards) {
        ObjectNode result = MAPPER.createObjectNode().put("handlerKey", "scan").put("parameters", input).putNull("schedule");
        result.putObject("executionPolicy").put("maxAttempts", 1).put("recoveryMode", "NONE")
                .put("retryDelay", "PT0S").put("attemptTimeout", "PT1M").putNull("runTimeout");
        result.putObject("sharding").put("count", shards).putObject("parameters");
        return result;
    }

    private static ObjectNode definition(String name, String input, int shards) {
        ObjectNode result = MAPPER.createObjectNode().put("name", name).put("initialState", "ENABLED");
        result.set("spec", spec(input, shards));
        return result;
    }

    private static ObjectNode trigger(String id) {
        return MAPPER.createObjectNode().put("requestId", id).putNull("parameters");
    }

    private static JsonNode diagnosticJob(Server server, String name, String input, String expectedState) throws Exception {
        server.post(JOBS, definition(name, input, 1), 200);
        String runId = server.post(JOBS + "/" + name + "/runs", trigger(name), 202).required("runId").asString();
        String path = JOBS + "/" + name + "/runs/" + runId;
        await(() -> expectedState.equals(server.get(path).required("state").asString()));
        JsonNode shards = server.get(path + "/shards");
        assertEquals(1, shards.size());
        JsonNode attempts = server.get(path + "/shards/" + shards.get(0).required("workItemId").asString() + "/attempts");
        assertEquals(1, attempts.size());
        return attempts.get(0);
    }

    private static void await(Condition condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!condition.test()) {
            assertTrue(System.nanoTime() < deadline, "等待 Starter 业务结果超时");
            TimeUnit.MILLISECONDS.sleep(25);
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class EmptyApplication {
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class SimpleApplication {
        @Bean
        HandlerBinding<String> simpleHandler() {
            return new HandlerBinding<>("scan", CAPABILITY, value -> value, (value, execution) -> execution.checkActive());
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DiagnosticBindings {
        @Bean
        DiagnosticProbe diagnosticProbe() {
            return new DiagnosticProbe();
        }

        @Bean
        HandlerBinding<String> diagnosticHandler(DiagnosticProbe probe) {
            return new HandlerBinding<>("scan", CAPABILITY, value -> {
                if (value.equals("decode")) {
                    throw probe.decoderFailure;
                }
                return value;
            }, (value, execution) -> {
                probe.handlerCalls.incrementAndGet();
                if (!value.equals("success")) {
                    throw probe.handlerFailure;
                }
                probe.successes.incrementAndGet();
            });
        }

        @Bean
        BiConsumer<String, String> unrelatedConsumer() {
            return (left, right) -> { throw new IllegalStateException("不相关的泛型 Bean 不应被选中"); };
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @Import(DiagnosticBindings.class)
    static class DiagnosticApplication {
        @Bean
        BiConsumer<JobContext, Throwable> diagnosticObserver(DiagnosticProbe probe, Environment environment) {
            boolean fails = environment.getProperty("sample.observer-fails", Boolean.class, false);
            return (context, failure) -> {
                probe.events.add(new DiagnosticEvent(context, failure, "default"));
                if (fails) {
                    throw new IllegalStateException("sensitive-observer");
                }
            };
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @Import(DiagnosticBindings.class)
    static class AmbiguousDiagnosticApplication {
        @Bean
        BiConsumer<JobContext, Throwable> firstDiagnosticObserver(DiagnosticProbe probe) {
            return (context, failure) -> probe.events.add(new DiagnosticEvent(context, failure, "first"));
        }

        @Bean
        BiConsumer<JobContext, Throwable> secondDiagnosticObserver(DiagnosticProbe probe) {
            return (context, failure) -> probe.events.add(new DiagnosticEvent(context, failure, "second"));
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class PrimaryDiagnosticApplication extends AmbiguousDiagnosticApplication {
        @Bean
        @Primary
        BiConsumer<JobContext, Throwable> primaryDiagnosticObserver(DiagnosticProbe probe) {
            return (context, failure) -> probe.events.add(new DiagnosticEvent(context, failure, "primary"));
        }
    }

    private record DiagnosticEvent(JobContext context, Throwable failure, String observer) {
    }

    static final class DiagnosticProbe {
        final IllegalStateException handlerFailure = new IllegalStateException("sensitive-handler");
        final IllegalArgumentException decoderFailure = new IllegalArgumentException("sensitive-decoder");
        final BlockingQueue<DiagnosticEvent> events = new LinkedBlockingQueue<>();
        final AtomicInteger handlerCalls = new AtomicInteger();
        final AtomicInteger successes = new AtomicInteger();
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class BusinessApplication {
        @Bean
        DataSource businessDataSource(Environment environment) {
            return new DriverManagerDataSource(environment.getRequiredProperty("sample.business-url"), "sa", "");
        }

        @Bean
        JdbcTemplate businessJdbc(DataSource businessDataSource) {
            return new JdbcTemplate(businessDataSource);
        }

        @Bean
        HandlerBinding<LocalDate> datedBatch(JdbcTemplate businessJdbc) {
            return new HandlerBinding<>("scan", CAPABILITY, LocalDate::parse, (date, execution) -> {
                var shard = execution.context();
                List<Integer> ids = businessJdbc.queryForList("SELECT id FROM pending_record WHERE business_date=? AND processed_count=0 AND MOD(id,?)=? ORDER BY id",
                        Integer.class, date.toString(), shard.shardCount(), shard.shardIndex());
                for (Integer id : ids) {
                    execution.checkActive();
                    businessJdbc.update("UPDATE pending_record SET processed_count=processed_count+1 WHERE id=? AND business_date=? AND processed_count=0", id, date.toString());
                }
            });
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class DuplicateApplication {
        @Bean
        HandlerBinding<String> firstBinding() {
            return new HandlerBinding<>("scan", CAPABILITY, value -> value, (value, execution) -> execution.checkActive());
        }

        @Bean
        HandlerBinding<String> secondBinding() {
            return new HandlerBinding<>("scan", CAPABILITY, value -> value, (value, execution) -> execution.checkActive());
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class CustomWorkerApplication {
        @Bean
        HandlerBinding<String> customBinding() {
            return new HandlerBinding<>("scan", CAPABILITY, value -> value, (value, execution) -> execution.checkActive());
        }

        @Bean
        HttpSchedulerClient customClient(Environment environment) {
            return new HttpSchedulerClient(URI.create(environment.getRequiredProperty("wind.tianshu.server-uri") + "worker/v2/"), APPLICATION, Duration.ofSeconds(2));
        }

        @Bean(destroyMethod = "shutdown")
        WindJobWorker customWorker(HttpSchedulerClient customClient, HandlerBinding<String> customBinding) {
            return new WindJobWorker(customClient, APPLICATION, customClient.workerId(), List.of(customBinding), 1,
                    Duration.ofSeconds(1), Duration.ofSeconds(5), Duration.ofMillis(100));
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class BlockingApplication {
        @Bean
        Gate gate() {
            return new Gate();
        }

        @Bean
        HandlerBinding<String> blockingHandler(Gate gate) {
            return new HandlerBinding<>("scan", CAPABILITY, value -> value, (value, execution) -> {
                gate.entered.countDown();
                if (!gate.release.await(8, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("业务放行超时");
                }
                execution.checkActive();
                gate.finished.countDown();
            });
        }
    }

    static final class Gate {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch finished = new CountDownLatch(1);
    }

    private static final class Server implements AutoCloseable {
        private final WindJobServerHost host;
        private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

        private Server(Path data) {
            try (var ignored = EmbeddedSchedulerStore.create(data, MAPPER, new SpringCronScheduleCalculator())) {
                // 宿主负责恢复已初始化数据；业务 Spring 上下文不持有调度数据库。
            }
            host = WindJobServerHost.start(new WindJobServerOptions(data, "127.0.0.1", 0, 8, Duration.ofSeconds(3)));
        }

        private String rootUri() {
            return "http://127.0.0.1:" + host.address().getPort() + "/";
        }

        private URI workerUri() {
            return URI.create(rootUri() + "worker/v2/");
        }

        private JsonNode get(String path) throws Exception {
            return call(path, "GET", null, 200);
        }

        private JsonNode post(String path, ObjectNode body, int expected) throws Exception {
            return call(path, "POST", body, expected);
        }

        private JsonNode put(String path, ObjectNode body) throws Exception {
            return call(path, "PUT", body, 200);
        }

        private JsonNode call(String path, String method, ObjectNode body, int expected) throws Exception {
            HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(rootUri().substring(0, rootUri().length() - 1) + path)).timeout(Duration.ofSeconds(5));
            if (body == null) {
                request.method(method, HttpRequest.BodyPublishers.noBody());
            } else {
                request.header("Content-Type", "application/json").method(method, HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(body)));
            }
            HttpResponse<String> response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(expected, response.statusCode(), response.body());
            return MAPPER.readTree(response.body()).required("result");
        }

        @Override
        public void close() {
            host.close();
            http.shutdownNow();
        }
    }

    private static final class CountingServer implements AutoCloseable {
        private final CountDownLatch requested = new CountDownLatch(1);
        private final HttpServer listener;
        private final ExecutorService executor = Executors.newFixedThreadPool(2);

        private CountingServer() throws IOException {
            listener = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
            listener.setExecutor(executor);
            listener.createContext("/", exchange -> {
                requested.countDown();
                try (exchange) {
                    exchange.sendResponseHeaders(503, -1);
                }
            });
            listener.start();
        }

        private String uri() {
            return "http://127.0.0.1:" + listener.getAddress().getPort() + "/";
        }

        @Override
        public void close() throws InterruptedException {
            listener.stop(0);
            executor.shutdown();
            assertTrue(executor.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private static final class Child implements AutoCloseable {
        private final Process process;
        private final BlockingQueue<String> events = new LinkedBlockingQueue<>();
        private final StringBuffer output = new StringBuffer();
        private final ExecutorService reader = Executors.newSingleThreadExecutor();

        private Child(Process process) {
            this.process = process;
            reader.submit(() -> {
                try (var lines = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = lines.readLine()) != null) {
                        output.append(line).append('\n');
                        if (line.startsWith("PROBE ")) {
                            events.add(line.substring(6));
                        }
                    }
                } catch (IOException failure) {
                    output.append(failure).append('\n');
                } finally {
                    events.add("OUTPUT_CLOSED");
                }
            });
        }

        private static Child start(String mode, String endpoint) throws IOException {
            String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            ProcessBuilder builder = new ProcessBuilder(java, "-cp", classpath, WindJobStarterApplication.class.getName(), mode, endpoint)
                    .redirectErrorStream(true);
            // Boot 的 JUL 格式会读取 LOG_FORMAT；测试协议不能继承无换行的外部日志格式。
            builder.environment().put("LOG_FORMAT", "[%4$s] %5$s%6$s%n");
            return new Child(builder.start());
        }

        private String event() throws InterruptedException {
            String event = events.poll(20, TimeUnit.SECONDS);
            assertNotNull(event, () -> "子进程握手超时:\n" + output);
            assertFalse(event.equals("OUTPUT_CLOSED"), () -> "子进程提前结束:\n" + output);
            return event;
        }

        private void command(String command) throws IOException {
            process.getOutputStream().write((command + "\n").getBytes(StandardCharsets.UTF_8));
            process.getOutputStream().flush();
        }

        private int awaitExit() throws InterruptedException {
            assertTrue(process.waitFor(10, TimeUnit.SECONDS), () -> "子进程未退出:\n" + output);
            return process.exitValue();
        }

        @Override
        public void close() throws InterruptedException {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertTrue(process.waitFor(10, TimeUnit.SECONDS));
            }
            reader.shutdown();
            assertTrue(reader.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
