package com.wind.tianshu;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobLogs;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.http.HttpJobLogUploader;
import com.wind.tianshu.client.logback.WindJobLogbackAppender;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.server.WindJobServer;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import tools.jackson.databind.JsonNode;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.ToIntFunction;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * 真实 Worker 和 Logback 的日志采集行为；HTTP 替身只记录上传边界，不替代调度规则。
 *
 * @author wuxp
 * @since 2026-11-07
 */
class WorkerLogCaptureTests extends AbstractJdbcTests {

    /** 普通业务日志须上传脱敏正文并保留原 Attempt；日志上传与业务成功分别断言。 */
    @Test
    void testWorkerUploadsOrdinarySanitizedLogAndKeepsBusinessSuccess() throws Exception {
        List<JsonNode> batches = new CopyOnWriteArrayList<>();
        List<String> paths = new CopyOnWriteArrayList<>();
        List<String> owners = new CopyOnWriteArrayList<>();
        HttpServer receiver = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        receiver.createContext("/logs/v1/attempts/", exchange -> {
            JsonNode batch = mapper.readTree(exchange.getRequestBody().readAllBytes());
            batches.add(batch);
            paths.add(exchange.getRequestURI().getPath());
            owners.add(exchange.getRequestHeaders().getFirst("X-Wind-Worker"));
            String[] parts = exchange.getRequestURI().getPath().split("/");
            byte[] response = mapper.writeValueAsBytes(mapper.createObjectNode().put("version", 1)
                    .set("result", mapper.createObjectNode().put("attemptId", parts[4])
                            .put("batchSequence", Long.parseLong(parts[6]))));
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        receiver.start();
        LoggerContext loggerContext = new LoggerContext();
        Logger logger = loggerContext.getLogger("business.capture");
        logger.setLevel(Level.INFO);
        String workerId = UUID.randomUUID().toString();
        URI endpoint = URI.create("http://127.0.0.1:" + receiver.getAddress().getPort() + "/");
        try (WindJobLogs logs = new WindJobLogs(endpoint, "billing", workerId,
                text -> text.replace("secret", "[masked]"));
             WindJobLogbackAppender appender = WindJobLogbackAppender.install(loggerContext, logs, "INFO", List.of("ROOT"))) {
            WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(30));
            HandlerBinding<String> binding = new HandlerBinding<>("log-business", TEST_CAPABILITY,
                    value -> value, (value, execution) -> logger.info("processed {}", value));
            WindJobWorker worker = new WindJobWorker(server, "billing", workerId, List.of(binding), 1,
                    Duration.ofMillis(10), Duration.ofSeconds(1), Duration.ofMillis(10), Duration.ofSeconds(10),
                    (context, failure) -> { }, logs);
            try {
                worker.start();
                JobKey key = new JobKey("billing", "logs");
                server.createJob(key, binding.handlerKey(), "secret", new ExecutionPolicy(1, RecoveryMode.NONE,
                        Duration.ZERO, Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
                var run = server.triggerJob(key, "capture", null);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (server.findRun(run.runId()).state() != JobRunState.SUCCEEDED && System.nanoTime() < deadline) {
                    TimeUnit.MILLISECONDS.sleep(10);
                }
                assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
                worker.shutdown(Duration.ofSeconds(1));
                assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
                logs.shutdown(Duration.ofSeconds(3));
                assertTrue(logs.awaitTermination(Duration.ofSeconds(5)));
                String attemptId = server.queryAttempts(server.queryWorkItems(run.runId(), null, 10).getFirst().workItemId(), 0, 10)
                        .getFirst().attemptId();
                assertFalse(batches.isEmpty(), "普通业务日志必须真实上传，不能只暴露上下文");
                assertTrue(paths.stream().allMatch(path -> path.contains("/" + attemptId + "/batches/")));
                assertTrue(owners.stream().allMatch(workerId::equals));
                assertTrue(batches.stream().flatMap(batch -> batch.path("events").valueStream())
                        .anyMatch(event -> event.path("message").asString().equals("processed [masked]")));
                assertFalse(batches.toString().contains("secret"));
                assertTrue(batches.getLast().path("finished").asBoolean());
            } finally {
                worker.shutdown(Duration.ZERO);
                assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
            }
        } finally {
            loggerContext.stop();
            receiver.stop(0);
        }
    }

    /** decoder 与失败诊断处于同一真实 Worker 范围，未主动打印的异常也保留脱敏堆栈。 */
    @Test
    void testDecoderFailureAndDiagnosticKeepAttemptAndBusinessFailure() throws Exception {
        try (Capture capture = new Capture(text -> text.replace("secret", "[masked]"))) {
            WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(30));
            AtomicInteger handlerCalls = new AtomicInteger();
            HandlerBinding<String> binding = new HandlerBinding<>("log-decoder", TEST_CAPABILITY, value -> {
                capture.logger.info("decoder secret");
                throw new IllegalArgumentException("secret invalid input");
            }, (value, execution) -> handlerCalls.incrementAndGet());
            WindJobWorker worker = new WindJobWorker(server, "billing", capture.workerId, List.of(binding), 1,
                    Duration.ofMillis(10), Duration.ofSeconds(1), Duration.ofMillis(10), Duration.ofSeconds(10),
                    (context, failure) -> capture.logger.warn("diagnostic secret"), capture.logs);
            try {
                worker.start();
                JobKey key = new JobKey("billing", "decoder-logs");
                server.createJob(key, binding.handlerKey(), "input", new ExecutionPolicy(1, RecoveryMode.NONE,
                        Duration.ZERO, Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
                var run = server.triggerJob(key, "capture", null);
                awaitRun(server, run.runId(), JobRunState.FAILED);
                worker.shutdown(Duration.ofSeconds(1));
                assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
                capture.finish();
                assertEquals(0, handlerCalls.get());
                List<JsonNode> events = capture.events();
                assertEquals(3, events.size());
                assertTrue(events.stream().anyMatch(event -> event.path("message").asString().equals("decoder [masked]")));
                assertTrue(events.stream().anyMatch(event -> event.path("message").asString().equals("diagnostic [masked]")));
                assertTrue(events.stream().anyMatch(event -> event.path("message").asString().contains("IllegalArgumentException: [masked] invalid input\n at ")));
                assertFalse(capture.received.toString().contains("secret"));
            } finally {
                worker.shutdown(Duration.ZERO);
                assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
            }
        }
    }

    /** 并发范围、受控异步与 MDC 清空不串号；未包装线程和退出后的包装任务均不补造关联。 */
    @Test
    void testConcurrentScopesAndControlledAsyncIgnoreMdcAndDetachedWork() throws Exception {
        try (Capture capture = new Capture(UnaryOperator.identity());
             var pool = Executors.newFixedThreadPool(4)) {
            CountDownLatch entered = new CountDownLatch(2);
            AtomicReference<Runnable> detached = new AtomicReference<>();
            Future<?> first = pool.submit(() -> capture.logs.capture(context("attempt-a"), () -> {
                entered.countDown();
                await(entered);
                MDC.put("attemptId", "forged");
                capture.logger.info("a-sync");
                join(pool.submit(WindJobLogs.wrap(() -> {
                    MDC.clear();
                    capture.logger.info("a-child");
                })));
                detached.set(WindJobLogs.wrap(() -> capture.logger.info("detached")));
                return null;
            }));
            Future<?> second = pool.submit(() -> capture.logs.capture(context("attempt-b"), () -> {
                entered.countDown();
                await(entered);
                capture.logger.info("b-sync");
                join(pool.submit(WindJobLogs.wrap(() -> capture.logger.info("b-child"))));
                join(pool.submit(() -> capture.logger.info("unwrapped")));
                return null;
            }));
            join(first);
            join(second);
            join(pool.submit(detached.get()));
            capture.logger.info("outside");
            capture.finish();
            assertEquals(List.of("a-sync", "a-child"), capture.messages("attempt-a"));
            assertEquals(List.of("b-sync", "b-child"), capture.messages("attempt-b"));
            assertEquals(4, capture.events().size(), "root 和业务 logger 双挂接不能重复采集");
            assertTrue(capture.received.stream().allMatch(value -> value.worker.equals(capture.workerId)));
        } finally {
            MDC.clear();
        }
    }

    /** 显式非 additive 挂接保持原 logger 设置；日志级别筛选不启用原本禁用的事件。 */
    @Test
    void testNonAdditiveLoggerAndLevelFilterKeepExistingConfiguration() throws Exception {
        try (Capture capture = new Capture(UnaryOperator.identity())) {
            capture.logger.setAdditive(false);
            capture.logs.capture(context("non-additive"), () -> {
                capture.logger.debug("disabled");
                capture.logger.info("included");
                return null;
            });
            capture.finish();
            assertFalse(capture.logger.isAdditive());
            assertEquals(Level.INFO, capture.logger.getLevel());
            assertEquals(List.of("included"), capture.messages("non-additive"));
        }
    }

    /** 父 logger 的宿主 appender 嵌套记录 inner 后，outer 到达 ROOT 不能被再次采集。 */
    @Test
    void testNestedHostAppenderDoesNotDuplicateOuterEventAcrossAttachments() throws Exception {
        try (Capture capture = new Capture(UnaryOperator.identity())) {
            Logger parent = capture.loggerContext.getLogger("business");
            AppenderBase<ILoggingEvent> hostAppender = new AppenderBase<>() {
                @Override
                protected void append(ILoggingEvent event) {
                    if (event.getFormattedMessage().equals("outer")) {
                        capture.logger.info("inner");
                    }
                }
            };
            hostAppender.setContext(capture.loggerContext);
            hostAppender.setName("nested-host");
            hostAppender.start();
            parent.addAppender(hostAppender);
            capture.logs.capture(context("nested-host"), () -> {
                capture.logger.info("outer");
                return null;
            });
            capture.finish();
            assertEquals(List.of("outer", "inner"), capture.messages("nested-host"));
            assertSame(hostAppender, parent.getAppender("nested-host"));
            assertTrue(parent.isAdditive());
            assertTrue(capture.logger.isAdditive());
        }
    }

    /** 发送线程脱敏阻塞及满队列不能拖住业务；拒绝正文只留下已知序号缺口。 */
    @Test
    void testSlowSanitizerAndFullQueueKeepBusinessIndependentAndExposeGaps() throws Exception {
        CountDownLatch sanitizing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean first = new AtomicBoolean(true);
        UnaryOperator<String> sanitizer = text -> {
            if (first.compareAndSet(true, false)) {
                sanitizing.countDown();
                await(release);
            }
            return text;
        };
        try (Capture capture = new Capture(sanitizer, 1024, 4, value -> 200);
             var business = Executors.newSingleThreadExecutor()) {
            Future<Integer> completed = business.submit(() -> capture.logs.capture(context("overflow"), () -> {
                capture.logger.info("first");
                await(sanitizing);
                for (int index = 0; index < 100; index++) {
                    capture.logger.info("entry {}", index);
                }
                return 7;
            }));
            try {
                assertEquals(7, completed.get(2, TimeUnit.SECONDS));
            } finally {
                release.countDown();
            }
            capture.finish();
            JsonNode end = capture.received.getLast().body;
            assertTrue(end.path("finished").asBoolean());
            assertEquals(101, end.path("lastSequence").asLong());
            assertTrue(capture.events().size() < 101);
        } finally {
            release.countDown();
        }
    }

    /** 脱敏异常不回退原文；脱敏器内部日志无执行范围，不能递归回采。 */
    @Test
    void testSanitizerFailureDropsSensitiveTextWithoutRecursiveCapture() throws Exception {
        AtomicReference<Logger> logger = new AtomicReference<>();
        try (Capture capture = new Capture(text -> {
            logger.get().warn("sanitizer-internal");
            if (text.contains("secret")) {
                throw new IllegalArgumentException("sensitive sanitizer failure");
            }
            return text;
        })) {
            logger.set(capture.logger);
            capture.logs.capture(context("mask-failure"), () -> {
                capture.logger.info("secret");
                capture.logger.info("safe");
                return null;
            });
            capture.finish();
            assertEquals(List.of("safe"), capture.messages("mask-failure"));
            assertEquals(2, capture.received.getLast().body.path("lastSequence").asLong());
            assertFalse(capture.received.toString().contains("secret"));
        }
    }

    /** 已接受正文的响应丢失后保留原批号和全部字节，脱敏不得重复生成不同内容。 */
    @Test
    void testLostResponseReplaysFrozenBatchBytesAndIdentity() throws Exception {
        AtomicBoolean lose = new AtomicBoolean(true);
        AtomicInteger sanitized = new AtomicInteger();
        try (Capture capture = new Capture(text -> text + "-" + sanitized.incrementAndGet(), 65536, 4,
                value -> !value.body.path("events").isEmpty() && lose.compareAndSet(true, false) ? 0 : 200)) {
            capture.logs.capture(context("replay"), () -> {
                capture.logger.info("payload");
                return null;
            });
            capture.finish();
            List<Received> containing = capture.received.stream().filter(value -> !value.body.path("events").isEmpty()).toList();
            assertTrue(containing.size() >= 2);
            Received original = containing.getFirst();
            assertTrue(containing.stream().allMatch(value -> value.path.equals(original.path) && Arrays.equals(value.bytes, original.bytes)));
            assertEquals(1, sanitized.get());
        }
    }

    /** 配额拒绝不等于业务范围结束，须等业务退出后用同一被拒批号发空 END。 */
    @Test
    void testQuotaDropsBodyButWaitsForActualScopeExitBeforeEnd() throws Exception {
        CountDownLatch rejected = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        try (Capture capture = new Capture(UnaryOperator.identity(), 65536, 4, value -> {
            if (!value.body.path("events").isEmpty()) {
                rejected.countDown();
                return 429;
            }
            return 200;
        }); var business = Executors.newSingleThreadExecutor()) {
            Future<?> execution = business.submit(() -> capture.logs.capture(context("quota"), () -> {
                capture.logger.info("first");
                await(finish);
                capture.logger.info("after-limit");
                return null;
            }));
            try {
                await(rejected);
                assertFalse(capture.received.stream().anyMatch(value -> value.body.path("finished").asBoolean()));
            } finally {
                finish.countDown();
            }
            join(execution);
            capture.finish();
            Received end = capture.received.getLast();
            assertTrue(end.body.path("finished").asBoolean());
            assertTrue(end.body.path("events").isEmpty());
            assertEquals(2, end.body.path("lastSequence").asLong());
            Received refused = capture.received.stream().filter(value -> !value.body.path("events").isEmpty()).findFirst().orElseThrow();
            assertEquals(refused.path, end.path);
        } finally {
            finish.countDown();
        }
    }

    /** 大正文与异常按 UTF-8 字节截断，异常链和堆栈限制必须在正文标记中可见。 */
    @Test
    void testOversizedUnicodeAndThrowableKeepBoundedTruncatedEvents() throws Exception {
        try (Capture capture = new Capture(text -> text.replace("secret", "[masked]"))) {
            capture.logs.capture(context("oversized"), () -> {
                capture.logger.info("中".repeat(20000));
                IllegalStateException failure = new IllegalStateException("secret");
                StackTraceElement[] frames = new StackTraceElement[100];
                Arrays.fill(frames, new StackTraceElement("Business", "process", "Business.java", 42));
                failure.setStackTrace(frames);
                capture.logger.error("failure secret", failure);
                return null;
            });
            capture.finish();
            assertEquals(2, capture.events().size());
            assertTrue(capture.events().stream().allMatch(event -> event.path("truncated").asBoolean()));
            assertTrue(capture.events().stream().allMatch(event -> event.path("message").asString().getBytes(StandardCharsets.UTF_8).length <= 8192));
            assertTrue(capture.received.stream().allMatch(value -> value.bytes.length <= 65536));
            assertFalse(capture.received.toString().contains("secret"));
        }
    }

    /** 首次关闭截止固定；重复调用不能把未确认上传延长到新的宽限。 */
    @Test
    void testRepeatedShutdownDoesNotExtendFirstDeadline() throws Exception {
        CountDownLatch receiving = new CountDownLatch(1);
        try (Capture capture = new Capture(UnaryOperator.identity(), 65536, 4, value -> {
            receiving.countDown();
            return 503;
        })) {
            capture.logs.capture(context("shutdown"), () -> {
                capture.logger.info("pending");
                return null;
            });
            await(receiving);
            capture.logs.shutdown(Duration.ofMillis(100));
            capture.logs.shutdown(Duration.ofSeconds(20));
            assertTrue(capture.logs.awaitTermination(Duration.ofSeconds(2)));
            assertFalse(capture.received.isEmpty());
        }
    }

    /** 已收到响应头但正文悬停仍须受总超时约束；关闭后确认客户端真实退出，不等远端自行结束。 */
    @Test
    void testIncompleteHttpResponseTimesOutAndUploaderActuallyTerminates() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        HttpServer receiver = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        receiver.createContext("/logs/v1/attempts/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, 1024);
            exchange.getResponseBody().write('{');
            exchange.getResponseBody().flush();
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        receiver.start();
        URI root = URI.create("http://127.0.0.1:" + receiver.getAddress().getPort() + "/");
        try (HttpJobLogUploader uploader = new HttpJobLogUploader(root, "billing", UUID.randomUUID().toString(), Duration.ofMillis(250))) {
            byte[] body = "{\"events\":[],\"lastSequence\":0,\"finished\":false}".getBytes(StandardCharsets.UTF_8);
            SchedulerException failure = assertThrows(SchedulerException.class, () -> uploader.upload("stalled-response", 1, body));
            assertEquals(SchedulerError.UNAVAILABLE, failure.getError());
            assertFalse(uploader.awaitTermination(Duration.ZERO));
            uploader.close();
            assertTrue(uploader.awaitTermination(Duration.ofSeconds(2)), "关闭确认必须包含 HTTP 客户端退出");
        } finally {
            release.countDown();
            receiver.stop(0);
        }
    }

    /** 流数上限只影响采集；业务异常保持同一对象，日志作用域退出后不得残留。 */
    @Test
    void testStreamLimitAndBusinessExceptionDoNotChangeExecution() throws Exception {
        CountDownLatch occupied = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (Capture capture = new Capture(UnaryOperator.identity(), 65536, 1, value -> 200);
             var business = Executors.newSingleThreadExecutor()) {
            Future<?> running = business.submit(() -> capture.logs.capture(context("occupied"), () -> {
                occupied.countDown();
                await(release);
                capture.logger.info("retained");
                return null;
            }));
            await(occupied);
            IllegalStateException expected = new IllegalStateException("business failure");
            try {
                assertSame(expected, assertThrows(IllegalStateException.class, () -> capture.logs.capture(context("excluded"), () -> {
                    capture.logger.info("not-collected");
                    throw expected;
                })));
                assertFalse(capture.logs.isCapturing());
            } finally {
                release.countDown();
            }
            join(running);
            capture.finish();
            assertEquals(List.of("retained"), capture.messages("occupied"));
            assertEquals(List.of(), capture.messages("excluded"));
        } finally {
            release.countDown();
        }
    }

    private JobContext context(String attempt) {
        return new JobContext(new JobKey("billing", "logs"), "run-" + attempt, "work-" + attempt, 0, 1,
                null, attempt, 1, NOW);
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS), "行为同步未在期限内出现");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
    }

    private static void join(Future<?> pending) {
        try {
            pending.get(5, TimeUnit.SECONDS);
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    private static void awaitRun(WindJobServer server, String runId, JobRunState expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (server.findRun(runId).state() != expected && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertEquals(expected, server.findRun(runId).state());
    }

    /**
     * 真实日志后端与外部 HTTP 边界；不在替身里决定任何调度状态。
     *
     * @author wuxp
     * @since 2026-11-07
     */
    private final class Capture implements AutoCloseable {
        private final List<Received> received = new CopyOnWriteArrayList<>();
        private final String workerId = UUID.randomUUID().toString();
        private final HttpServer receiver;
        private final LoggerContext loggerContext = new LoggerContext();
        private final Logger logger = loggerContext.getLogger("business.capture");
        private final WindJobLogs logs;
        private final WindJobLogbackAppender appender;

        private Capture(UnaryOperator<String> sanitizer) throws Exception {
            this(sanitizer, 1024 * 1024, 16, value -> 200);
        }

        private Capture(UnaryOperator<String> sanitizer, int queueBytes, int maxStreams, ToIntFunction<Received> response) throws Exception {
            receiver = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            receiver.createContext("/logs/v1/attempts/", exchange -> {
                byte[] bytes = exchange.getRequestBody().readAllBytes();
                Received request = new Received(exchange.getRequestURI().getPath(),
                        exchange.getRequestHeaders().getFirst("X-Wind-Worker"), bytes, mapper.readTree(bytes));
                received.add(request);
                int status = response.applyAsInt(request);
                if (status == 0) {
                    exchange.close();
                    return;
                }
                String[] parts = request.path.split("/");
                byte[] body = mapper.writeValueAsBytes(mapper.createObjectNode().put("version", 1).set("result",
                        mapper.createObjectNode().put("attemptId", parts[4]).put("batchSequence", Long.parseLong(parts[6]))));
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(status, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
            });
            receiver.start();
            logger.setLevel(Level.INFO);
            logs = new WindJobLogs(URI.create("http://127.0.0.1:" + receiver.getAddress().getPort() + "/"), "billing", workerId,
                    sanitizer, queueBytes, maxStreams, Duration.ofMillis(500), Duration.ofSeconds(2));
            appender = WindJobLogbackAppender.install(loggerContext, logs, "INFO", List.of("ROOT", logger.getName()));
        }

        private List<JsonNode> events() {
            return received.stream().flatMap(value -> value.body.path("events").valueStream()).toList();
        }

        private List<String> messages(String attempt) {
            return received.stream().filter(value -> value.path.contains("/" + attempt + "/batches/"))
                    .flatMap(value -> value.body.path("events").valueStream()).map(event -> event.path("message").asString()).toList();
        }

        private void finish() throws InterruptedException {
            logs.shutdown(Duration.ofSeconds(3));
            assertTrue(logs.awaitTermination(Duration.ofSeconds(5)));
        }

        @Override
        public void close() throws InterruptedException {
            appender.close();
            logs.close();
            assertTrue(logs.awaitTermination(Duration.ofSeconds(5)));
            loggerContext.stop();
            receiver.stop(0);
        }
    }

    /**
     * 外部边界收到的原始请求，用来比较重放字节和原 Worker 身份。
     *
     * @author wuxp
     * @since 2026-11-07
     */
    private record Received(String path, String worker, byte[] bytes, JsonNode body) {
    }
}
