package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.bootstrap.WindJobServerHost;
import com.wind.tianshu.server.bootstrap.WindJobServerOptions;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spring.boot.WindTianshuProperties;
import com.wind.tianshu.spring.boot.WindTianshuWorkerLifecycle;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import org.springframework.boot.Banner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 可选日志装配通过真实 Spring 上下文和 HTTP 宿主验证，不以类存在替代业务日志结果。
 *
 * @author wuxp
 * @since 2026-11-07
 */
class LogStarterTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final HandlerCapability CAPABILITY = new HandlerCapability("log-v1", RecoveryMode.NONE);
    private static final String JOB_PATH = "/management/v1/applications/log-starter/jobs/logs";

    @TempDir
    Path directory;

    /** 显式开启而缺少具名脱敏器时必须失败，不能静默退回未采集或原文上传。 */
    @Test
    void testEnabledLogsRequireNamedSanitizer() {
        Path data = directory.resolve("scheduler");
        try (var ignored = EmbeddedSchedulerStore.create(data, JsonMapper.builder().build(), new SpringCronScheduleCalculator())) {
            // 只由 Server 创建调度存储。
        }
        try (WindJobServerHost host = WindJobServerHost.start(new WindJobServerOptions(data, "127.0.0.1", 0, 4, Duration.ofSeconds(5)))) {
            Map<String, Object> settings = settings(host);
            settings.put("wind.tianshu.logs.enabled", "true");
            RuntimeException failure = assertThrows(RuntimeException.class, () -> {
                try (var ignored = application(BusinessApplication.class, settings)) {
                    // 未校验脱敏器的旧实现会成功启动，必须被本断言拒绝。
                }
            });
            assertTrue(causes(failure).contains("windTianshuLogSanitizer"));
        }
    }

    /** 具名脱敏器与普通 logger 配合，执行完成和上下文退出后日志可读，Server 重开仍保留正文。 */
    @Test
    void testOrdinaryLogsAreSanitizedAndRemainAfterRestart() throws Exception {
        WindJobServerOptions options = options();
        String runId = prepare(options, "secret");
        String attemptId;
        try (WindJobServerHost host = WindJobServerHost.start(options); HttpClient http = HttpClient.newHttpClient()) {
            Map<String, Object> settings = settings(host);
            settings.put("wind.tianshu.logs.enabled", "true");
            try (var context = application(SanitizedApplication.class, settings)) {
                await(() -> "SUCCEEDED".equals(get(http, host, JOB_PATH + "/runs/" + runId).required("state").asString()));
                attemptId = attempt(http, host, runId);
                assertTrue(context.getBean(WindTianshuWorkerLifecycle.class).isRunning());
            }
            JsonNode logs = logs(http, host, attemptId);
            assertEquals("ENDED", logs.required("state").asString());
            assertEquals(2, logs.required("events").size());
            assertEquals("processed [masked]", logs.required("events").get(0).required("message").asString());
            assertEquals(0, logs.required("droppedCount").asLong());
            assertFalse(logs.toString().contains("secret"));
        }
        try (WindJobServerHost host = WindJobServerHost.start(options); HttpClient http = HttpClient.newHttpClient()) {
            JsonNode logs = logs(http, host, attemptId);
            assertEquals("ENDED", logs.required("state").asString());
            assertEquals(2, logs.required("events").size());
            assertEquals("SUCCEEDED", get(http, host, JOB_PATH + "/runs/" + runId).required("state").asString());
        }
    }

    /** 原 Properties 和 Lifecycle 构造器仍可执行业务，默认不采集；未采集不能伪报日志已结束。 */
    @Test
    void testLegacyConstructorsKeepLogsDisabled() throws Exception {
        WindJobServerOptions options = options();
        String runId = prepare(options, "legacy");
        try (WindJobServerHost host = WindJobServerHost.start(options); HttpClient http = HttpClient.newHttpClient()) {
            WindTianshuProperties properties = new WindTianshuProperties(true, root(host), "log-starter", 1,
                    Duration.ofSeconds(2), Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(100),
                    Duration.ofMillis(100), Duration.ofSeconds(3));
            WindTianshuWorkerLifecycle lifecycle = new WindTianshuWorkerLifecycle(properties, "log-starter",
                    List.of(new BusinessApplication().logHandler()));
            try {
                lifecycle.start();
                await(() -> "SUCCEEDED".equals(get(http, host, JOB_PATH + "/runs/" + runId).required("state").asString()));
                assertEquals("UNKNOWN", logs(http, host, attempt(http, host, runId)).required("state").asString());
            } finally {
                lifecycle.stop();
            }
            assertFalse(lifecycle.isRunning());
        }
    }

    /** 显式 logger 范围和最低级别由属性绑定传到真实采集器，不提高宿主已关闭的级别。 */
    @Test
    void testConfiguredLoggerAndMinimumLevelControlCapturedEvents() throws Exception {
        WindJobServerOptions options = options();
        String runId = prepare(options, "secret");
        try (WindJobServerHost host = WindJobServerHost.start(options); HttpClient http = HttpClient.newHttpClient()) {
            Map<String, Object> settings = settings(host);
            settings.put("wind.tianshu.logs.enabled", "true");
            settings.put("wind.tianshu.logs.minimum-level", "WARN");
            settings.put("wind.tianshu.logs.logger-names[0]", "business.starter");
            String attemptId;
            try (var ignored = application(SanitizedApplication.class, settings)) {
                await(() -> "SUCCEEDED".equals(get(http, host, JOB_PATH + "/runs/" + runId).required("state").asString()));
                attemptId = attempt(http, host, runId);
            }
            JsonNode logs = logs(http, host, attemptId);
            assertEquals("ENDED", logs.required("state").asString());
            assertEquals(1, logs.required("events").size());
            assertEquals("finished [masked]", logs.required("events").get(0).required("message").asString());
        }
    }

    /** 采集器已安装但声明被 Server 拒绝时，启动失败仍完成自有资源收尾。 */
    @Test
    void testDeclarationFailureClosesOwnedLogResources() throws Exception {
        WindJobServerOptions options = options();
        prepare(options, "secret");
        try (WindJobServerHost host = WindJobServerHost.start(options)) {
            WindTianshuProperties properties = new WindTianshuProperties(true, root(host), "log-starter", 1,
                    Duration.ofSeconds(2), Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(100),
                    Duration.ofMillis(100), Duration.ofSeconds(3), new WindTianshuProperties.Logs(true, "INFO", List.of("ROOT")));
            HandlerBinding<String> incompatible = new HandlerBinding<>("log-task", new HandlerCapability("other-v1", RecoveryMode.NONE),
                    value -> value, (value, execution) -> execution.checkActive());
            WindTianshuWorkerLifecycle lifecycle = new WindTianshuWorkerLifecycle(properties, "log-starter", List.of(incompatible),
                    null, value -> value.replace("secret", "[masked]"));
            try {
                assertThrows(RuntimeException.class, lifecycle::start);
                CountDownLatch stopped = new CountDownLatch(1);
                lifecycle.stop(stopped::countDown);
                assertTrue(stopped.await(5, TimeUnit.SECONDS));
                assertFalse(lifecycle.isRunning());
            } finally {
                lifecycle.stop();
            }
        }
    }

    /** 同类型但不同名称的 Bean 不能意外被选成脱敏器。 */
    @Test
    void testUnrelatedSanitizerDoesNotEnableCapture() {
        WindJobServerOptions options = options();
        prepare(options, "secret");
        try (WindJobServerHost host = WindJobServerHost.start(options)) {
            Map<String, Object> settings = settings(host);
            settings.put("wind.tianshu.logs.enabled", "true");
            RuntimeException failure = assertThrows(RuntimeException.class, () -> {
                try (var ignored = application(UnrelatedSanitizerApplication.class, settings)) {
                    // 仅指定名称的 Bean 才能承担采集脱敏责任。
                }
            });
            assertTrue(causes(failure).contains("windTianshuLogSanitizer"));
        }
    }

    /** 不合作的脱敏器超过关闭宽限后仍保持真实运行，停止回调须等它实际退出。 */
    @Test
    void testStopCallbackWaitsForLogSenderExit() throws Exception {
        WindJobServerOptions options = options();
        String runId = prepare(options, "secret");
        try (WindJobServerHost host = WindJobServerHost.start(options); HttpClient http = HttpClient.newHttpClient()) {
            Map<String, Object> settings = settings(host);
            settings.put("wind.tianshu.logs.enabled", "true");
            settings.put("wind.tianshu.shutdown-grace", "100ms");
            ConfigurableApplicationContext context = application(BlockingSanitizerApplication.class, settings);
            SanitizerGate gate = context.getBean(SanitizerGate.class);
            CountDownLatch stopped = new CountDownLatch(1);
            try {
                assertTrue(gate.entered.await(5, TimeUnit.SECONDS));
                await(() -> "SUCCEEDED".equals(get(http, host, JOB_PATH + "/runs/" + runId).required("state").asString()));
                WindTianshuWorkerLifecycle lifecycle = context.getBean(WindTianshuWorkerLifecycle.class);
                lifecycle.stop(stopped::countDown);
                assertFalse(stopped.await(400, TimeUnit.MILLISECONDS), "关闭截止不能冒充脱敏线程已经退出");
                assertTrue(lifecycle.isRunning());
                gate.release.countDown();
                assertTrue(stopped.await(5, TimeUnit.SECONDS));
                assertFalse(lifecycle.isRunning());
            } finally {
                gate.release.countDown();
                context.close();
            }
        }
    }

    /** 日志采集和原有失败诊断同时存在，脱敏正文与本地原始诊断分别兑现。 */
    @Test
    void testFailureObserverRemainsAvailableWithLogs() throws Exception {
        WindJobServerOptions options = options();
        String runId = prepare(options, "fail");
        try (WindJobServerHost host = WindJobServerHost.start(options); HttpClient http = HttpClient.newHttpClient()) {
            Map<String, Object> settings = settings(host);
            settings.put("wind.tianshu.logs.enabled", "true");
            String attemptId;
            try (var context = application(DiagnosticApplication.class, settings)) {
                await(() -> "FAILED".equals(get(http, host, JOB_PATH + "/runs/" + runId).required("state").asString()));
                assertEquals(1, context.getBean(AtomicInteger.class).get());
                attemptId = attempt(http, host, runId);
            }
            JsonNode logs = logs(http, host, attemptId);
            assertEquals("ENDED", logs.required("state").asString());
            assertTrue(logs.required("events").valueStream()
                    .anyMatch(event -> event.required("message").asString().contains("[masked]")));
            assertFalse(logs.toString().contains("secret"));
        }
    }

    /** 子 JVM 类路径真实移除 Logback；默认接入仍运行，显式开启则报清楚的 provider 配置错误。 */
    @Test
    void testNoLogbackRuntimeKeepsDefaultWorkerAndRejectsEnabledLogs() throws Exception {
        WindJobServerOptions options = options();
        prepare(options, "child");
        try (WindJobServerHost host = WindJobServerHost.start(options)) {
            String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            String withoutLogback = Arrays.stream(classpath.split(File.pathSeparator))
                    .filter(entry -> !entry.contains("logback-classic") && !entry.contains("logback-core"))
                    .collect(Collectors.joining(File.pathSeparator));
            Path output = directory.resolve("without-logback.log");
            ProcessBuilder builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", withoutLogback, NoLogbackRuntime.class.getName(), root(host).toString());
            builder.environment().put("LOG_FORMAT", "[%4$s] %5$s%6$s%n");
            Process process = builder.redirectErrorStream(true).redirectOutput(output.toFile()).start();
            try {
                assertTrue(process.waitFor(25, TimeUnit.SECONDS), "无 Logback 子进程未按时退出");
                String result = Files.readString(output);
                assertEquals(0, process.exitValue(), result);
                assertTrue(result.contains("NO_LOGBACK_DISABLED_OK"), result);
                assertTrue(result.contains("NO_LOGBACK_ENABLED_REJECTED"), result);
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly();
                    assertTrue(process.waitFor(5, TimeUnit.SECONDS));
                }
            }
        }
    }

    private WindJobServerOptions options() {
        return new WindJobServerOptions(directory.resolve("scheduler"), "127.0.0.1", 0, 4, Duration.ofSeconds(5),
                new WindJobServerOptions.LogOptions(directory.resolve("logs"), Duration.ofDays(1), 65536, 1048576));
    }

    private static String prepare(WindJobServerOptions options, String parameters) {
        try (var store = EmbeddedSchedulerStore.create(options.dataDirectory(), MAPPER, new SpringCronScheduleCalculator())) {
            JobKey key = new JobKey("log-starter", "logs");
            store.declareHandler(key.application(), "log-task", CAPABILITY);
            store.createJob(key, "log-task", parameters,
                    new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null),
                    JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
            return store.acceptShardRun(key, 1, "test-run", Instant.now(), null).runId();
        }
    }

    private static URI root(WindJobServerHost host) {
        return URI.create("http://127.0.0.1:" + host.address().getPort() + "/");
    }

    private static JsonNode get(HttpClient http, WindJobServerHost host, String path) throws Exception {
        HttpResponse<String> response = http.send(HttpRequest.newBuilder(root(host).resolve(path)).timeout(Duration.ofSeconds(5))
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode(), response.body());
        return MAPPER.readTree(response.body()).required("result");
    }

    private static JsonNode logs(HttpClient http, WindJobServerHost host, String attemptId) throws Exception {
        return get(http, host, "/management/v1/applications/log-starter/attempt-logs/" + attemptId);
    }

    private static String attempt(HttpClient http, WindJobServerHost host, String runId) throws Exception {
        String run = JOB_PATH + "/runs/" + runId;
        String shard = get(http, host, run + "/shards").get(0).required("workItemId").asString();
        return get(http, host, run + "/shards/" + shard + "/attempts").get(0).required("attemptId").asString();
    }

    private static void await(Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.call()) {
            assertTrue(System.nanoTime() < deadline, "等待 Starter 日志业务结果超时");
            TimeUnit.MILLISECONDS.sleep(25);
        }
    }

    private static Map<String, Object> settings(WindJobServerHost host) {
        Map<String, Object> result = new HashMap<>();
        result.put("spring.application.name", "log-starter");
        result.put("wind.tianshu.server-uri", "http://127.0.0.1:" + host.address().getPort());
        result.put("wind.tianshu.poll-interval", "25ms");
        result.put("wind.tianshu.status-interval", "100ms");
        result.put("wind.tianshu.shutdown-grace", "3s");
        result.put("spring.lifecycle.timeout-per-shutdown-phase", "5s");
        result.put("logging.level.business.starter", "INFO");
        return result;
    }

    private static ConfigurableApplicationContext application(Class<?> source, Map<String, Object> settings) {
        SpringApplication application = new SpringApplication(source);
        application.setWebApplicationType(WebApplicationType.NONE);
        application.setRegisterShutdownHook(false);
        application.setBannerMode(Banner.Mode.OFF);
        application.setLogStartupInfo(false);
        application.setDefaultProperties(settings);
        return application.run("--spring.config.name=tianshu-log-starter-test");
    }

    private static String causes(Throwable failure) {
        StringBuilder result = new StringBuilder();
        for (Throwable current = failure; current != null; current = current.getCause()) {
            result.append(current.getMessage()).append('\n');
        }
        return result.toString();
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class BusinessApplication {
        @Bean
        HandlerBinding<String> logHandler() {
            return new HandlerBinding<>("log-task", CAPABILITY, value -> value, (value, execution) -> {
                execution.checkActive();
                var logger = LoggerFactory.getLogger("business.starter");
                logger.info("processed {}", value);
                logger.warn("finished {}", value);
                logger.debug("excluded {}", value);
                if (value.equals("fail")) {
                    throw new IllegalStateException("secret failure");
                }
            });
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class SanitizedApplication extends BusinessApplication {
        @Bean
        UnaryOperator<String> windTianshuLogSanitizer() {
            return value -> value.replace("secret", "[masked]");
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class UnrelatedSanitizerApplication extends BusinessApplication {
        @Bean
        UnaryOperator<String> unrelatedSanitizer() {
            return value -> value.replace("secret", "[masked]");
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class DiagnosticApplication extends SanitizedApplication {
        @Bean
        AtomicInteger diagnosticCount() {
            return new AtomicInteger();
        }

        @Bean
        BiConsumer<JobContext, Throwable> diagnosticObserver(AtomicInteger diagnosticCount) {
            return (context, failure) -> {
                if (failure.getMessage().equals("secret failure")) {
                    diagnosticCount.incrementAndGet();
                }
            };
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class BlockingSanitizerApplication extends BusinessApplication {
        @Bean
        SanitizerGate sanitizerGate() {
            return new SanitizerGate();
        }

        @Bean
        UnaryOperator<String> windTianshuLogSanitizer(SanitizerGate gate) {
            return value -> {
                gate.entered.countDown();
                boolean interrupted = false;
                while (true) {
                    try {
                        gate.release.await();
                        break;
                    } catch (InterruptedException ignored) {
                        interrupted = true;
                    }
                }
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
                return value.replace("secret", "[masked]");
            };
        }
    }

    static final class SanitizerGate {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
    }

    /** 专用子进程入口，类路径中不含任何 Logback backend JAR。 */
    public static final class NoLogbackRuntime {
        public static void main(String[] args) {
            Map<String, Object> settings = new HashMap<>();
            settings.put("spring.application.name", "log-starter");
            settings.put("wind.tianshu.server-uri", args[0]);
            settings.put("wind.tianshu.shutdown-grace", "3s");
            try (var context = application(BusinessApplication.class, settings)) {
                if (!context.getBean(WindTianshuWorkerLifecycle.class).isRunning()) {
                    throw new IllegalStateException("默认 Worker 未启动");
                }
                System.out.println("NO_LOGBACK_DISABLED_OK");
            }
            settings.put("wind.tianshu.logs.enabled", "true");
            try (var ignored = application(SanitizedApplication.class, settings)) {
                throw new IllegalStateException("缺少 Logback 却允许采集");
            } catch (RuntimeException failure) {
                if (!causes(failure).contains("需要应用使用 Logback")) {
                    throw failure;
                }
                System.out.println("NO_LOGBACK_ENABLED_REJECTED");
            }
        }
    }
}
