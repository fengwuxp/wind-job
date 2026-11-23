package com.wind.tianshu;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.MisfirePolicy;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.jdbc.JdbcSchedulerStore;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.support.SharedH2DataSourceProvider;
import org.h2.tools.Server;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 独立 Server 经常用 JDBC 配置或自定义 provider 使用共享存储，验证初始化、配置拒绝及节点退出后的调度。
 * H2 TCP 的 MySQL 模式只模拟跨进程连接，不证明真实 MySQL 锁、连接池、数据库高可用或容器部署。
 *
 * @author wuxp
 * @since 2026-11-11
 */
@Timeout(60)
class SharedServerApplicationTests {

    private static final JobKey KEY = new JobKey("billing", "shared-process");
    private static final HandlerCapability CAPABILITY = new HandlerCapability("shared-v1", RecoveryMode.NONE);
    private static final ExecutionPolicy POLICY = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
            Duration.ofSeconds(30), null);
    private static final Duration WAIT = Duration.ofSeconds(15);
    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    @TempDir
    Path directory;

    /** 两个独立 Server 使用同一事实；A 真正退出后新受理的周期由 B 驱动，业务及成功尝试可共同核对。 */
    @Test
    void testSharedApplicationInitializesAndContinuesAfterPeerExit() throws Exception {
        verifySharedContinuation(false);
    }

    /** 只配置 JDBC 地址、账号和显式空密码，两个独立进程可以初始化、运行并在节点退出后接续。 */
    @Test
    void testJdbcConfigurationContinuesSchedulingAfterPeerExit() throws Exception {
        verifySharedContinuation(true);
    }

    /** A提交非空领取后丢失响应并异常退出，真实Worker经同一入口在B取得原授权，不新增尝试或重复业务。 */
    @Test
    void testClaimResponseLossAndAbruptServerExitReplayOriginalAuthorization() throws Exception {
        verifyAbruptServerExit("claims");
    }

    /** A确认成功回报后丢失响应并异常退出，真实Worker在B重放原回报，已完成业务不能再调用。 */
    @Test
    void testReportResponseLossAndAbruptServerExitDoNotRepeatBusiness() throws Exception {
        verifyAbruptServerExit("reports");
    }

    private void verifyAbruptServerExit(String operation) throws Exception {
        try (SharedDatabase database = new SharedDatabase(true); HttpClient http = HttpClient.newHttpClient()) {
            initialize(database, true);
            database.business.execute("CREATE TABLE business_invocation(attempt_id VARCHAR(256), run_id VARCHAR(256))");
            try (JdbcSchedulerStore store = database.openStore();
                 Child first = child(database, "serve", Map.of(), true);
                 Child second = child(database, "serve", Map.of(), true)) {
                int firstPort = first.startedPort();
                int secondPort = second.startedPort();
                await(() -> get(http, firstPort, "/health/ready").statusCode() == 200);
                await(() -> get(http, secondPort, "/health/ready").statusCode() == 200);
                try (CrashSwitchProxy proxy = new CrashSwitchProxy(first, firstPort, secondPort, operation, store);
                     HttpSchedulerClient client = new HttpSchedulerClient(proxy.root.resolve("worker/v2/"),
                             KEY.application(), Duration.ofSeconds(3))) {
                    HandlerBinding<String> binding = new HandlerBinding<>("scan", CAPABILITY, value -> value,
                            (value, execution) -> {
                                String attemptId = execution.context().attemptId();
                                String runId = execution.context().runId();
                                assertEquals("original-input", value);
                                assertEquals(KEY, execution.context().jobKey());
                                assertEquals(0, execution.context().shardIndex());
                                assertEquals(1, execution.context().shardCount());
                                database.business.update("INSERT INTO business_invocation(attempt_id,run_id) VALUES(?,?)", attemptId, runId);
                                database.business.update("INSERT INTO business_result(attempt_id,run_id) VALUES(?,?)", attemptId, runId);
                            });
                    WindJobWorker worker = new WindJobWorker(client, KEY.application(), client.workerId(), List.of(binding),
                            1, Duration.ofMillis(25), Duration.ofSeconds(2), Duration.ofMillis(50));
                    try {
                        worker.start();
                        store.createJob(KEY, new JobSpec("scan", "original-input", POLICY, new Sharding(1, Map.of()), null),
                                JobDefinitionState.ENABLED);
                        String originalRunId = trigger(http, proxy.root, "before-crash");
                        assertTrue(proxy.crashed.await(WAIT.toSeconds(), TimeUnit.SECONDS), () -> "未命中提交后进程故障: " + proxy.failures);
                        assertFalse(first.process.isAlive(), "不能只切路由而保留A运行");
                        assertNotEquals(0, first.process.exitValue(), "A须经过强制终止而非正常关闭");
                        assertTrue(second.process.isAlive());
                        assertTrue(proxy.replayed.await(WAIT.toSeconds(), TimeUnit.SECONDS), () -> "B未重放原请求: " + proxy.failures);
                        proxy.assertOriginalReplay(client.workerId());
                        await(() -> store.findRun(originalRunId).state() == JobRunState.SUCCEEDED);
                        assertSingleBusinessCompletion(database, store, originalRunId);
                        var originalWork = store.queryWorkItems(originalRunId, null, 10).getFirst();
                        var originalAttempt = store.queryAttempts(originalWork.workItemId(), 0, 10).getFirst();
                        assertEquals(proxy.committedAttempt.attemptId(), originalAttempt.attemptId());
                        assertEquals(proxy.committedAttempt.workItemId(), originalWork.workItemId());
                        assertEquals(proxy.committedAttempt.workerId(), originalAttempt.workerId());
                        assertEquals(proxy.committedAttempt.deadlineAt(), originalAttempt.deadlineAt());

                        String nextRunId = trigger(http, proxy.root, "after-crash");
                        assertNotEquals(originalRunId, nextRunId);
                        await(() -> store.findRun(nextRunId).state() == JobRunState.SUCCEEDED);
                        assertSingleBusinessCompletion(database, store, originalRunId);
                        assertSingleBusinessCompletion(database, store, nextRunId);
                        assertEquals(2, store.queryRuns(KEY, null, 10).size());
                        assertEquals(2, database.business.queryForObject("SELECT COUNT(*) FROM business_invocation", Integer.class));
                        assertEquals(200, get(http, secondPort, "/health/ready").statusCode());
                    } finally {
                        worker.shutdown(Duration.ofSeconds(2));
                        assertTrue(worker.awaitTermination(WAIT), "故障用例结束后Worker资源须真实退出");
                    }
                    for (JobRun run : store.queryRuns(KEY, null, 10)) {
                        assertSingleBusinessCompletion(database, store, run.runId());
                    }
                    assertEquals(2, database.business.queryForObject("SELECT COUNT(*) FROM business_invocation", Integer.class));
                    assertTrue(proxy.failures.isEmpty(), () -> "测试代理存在未处理异常: " + proxy.failures);
                }
                second.stop();
                assertFalse(second.process.isAlive());
                assertEquals(2, store.queryRuns(KEY, null, 10).size(), "Server进程结束不能丢失共享事实");
            }
        }
    }

    private static String trigger(HttpClient http, URI root, String requestId) throws Exception {
        byte[] body = MAPPER.writeValueAsBytes(MAPPER.createObjectNode().put("requestId", requestId).putNull("parameters"));
        URI endpoint = root.resolve("management/v1/applications/" + KEY.application() + "/jobs/" + KEY.name() + "/runs");
        var response = http.send(HttpRequest.newBuilder(endpoint).timeout(WAIT).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body)).build(), HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(202, response.statusCode(), new String(response.body(), StandardCharsets.UTF_8));
        return MAPPER.readTree(response.body()).required("result").required("runId").asString();
    }

    private static void assertSingleBusinessCompletion(SharedDatabase database, JdbcSchedulerStore store, String runId) {
        assertEquals(1, database.business.queryForObject("SELECT COUNT(*) FROM business_invocation WHERE run_id=?", Integer.class, runId),
                "无唯一约束的调用记录必须只有一次，不能靠业务结果主键掩盖重复调用");
        assertEquals(1, database.business.queryForObject("SELECT COUNT(*) FROM business_result WHERE run_id=?", Integer.class, runId));
        var works = store.queryWorkItems(runId, null, 10);
        assertEquals(1, works.size());
        var attempts = store.queryAttempts(works.getFirst().workItemId(), 0, 10);
        assertEquals(1, attempts.size());
        assertEquals(ExecutionAttemptState.SUCCEEDED, attempts.getFirst().state());
        assertEquals(attempts.getFirst().attemptId(),
                database.business.queryForObject("SELECT attempt_id FROM business_result WHERE run_id=?", String.class, runId));
    }

    private void verifySharedContinuation(boolean builtinJdbc) throws Exception {
        List<String> openedEvents = builtinJdbc ? List.of() : List.of("OPEN");
        List<String> closedEvents = builtinJdbc ? List.of() : List.of("OPEN", "CLOSED");
        try (SharedDatabase database = new SharedDatabase(true); HttpClient http = HttpClient.newHttpClient()) {
            initialize(database, builtinJdbc);
            try (JdbcSchedulerStore store = database.openStore();
                 Child first = child(database, "serve", Map.of(), builtinJdbc);
                 Child second = child(database, "serve", Map.of(), builtinJdbc)) {
                int firstPort = first.startedPort();
                int secondPort = second.startedPort();
                await(() -> get(http, firstPort, "/health/ready").statusCode() == 200);
                await(() -> get(http, secondPort, "/health/ready").statusCode() == 200);
                assertEquals(openedEvents, first.providerEvents());
                assertEquals(openedEvents, second.providerEvents());
                try (HttpSchedulerClient client = new HttpSchedulerClient(URI.create("http://127.0.0.1:" + secondPort + "/worker/v2/"),
                        KEY.application(), Duration.ofSeconds(3))) {
                    HandlerBinding<String> binding = new HandlerBinding<>("scan", CAPABILITY, value -> value,
                            (value, execution) -> database.business.update("INSERT INTO business_result(attempt_id,run_id) VALUES(?,?)",
                                    execution.context().attemptId(), execution.context().runId()));
                    WindJobWorker worker = new WindJobWorker(client, KEY.application(), client.workerId(), List.of(binding),
                            1, Duration.ofMillis(25), Duration.ofSeconds(2), Duration.ofMillis(50));
                    try {
                        worker.start();
                        store.createJob(KEY, new JobSpec("scan", "input", POLICY, new Sharding(1, Map.of()),
                                new JobSchedule("* * * * * *", "UTC", MisfirePolicy.FIRE_ONCE)), JobDefinitionState.ENABLED);
                        await(() -> store.queryRuns(KEY, null, 100).stream().anyMatch(run -> run.state() == JobRunState.SUCCEEDED));
                        JobRun original = store.queryRuns(KEY, null, 100).stream()
                                .filter(run -> run.state() == JobRunState.SUCCEEDED).findFirst().orElseThrow();
                        first.stop();
                        assertFalse(first.process.isAlive());
                        assertEquals(closedEvents, first.providerEvents());
                        Set<String> acceptedAtExit = store.queryRuns(KEY, null, 100).stream()
                                .map(JobRun::runId).collect(Collectors.toSet());
                        await(() -> store.queryRuns(KEY, null, 100).stream()
                                .anyMatch(run -> !acceptedAtExit.contains(run.runId()) && run.state() == JobRunState.SUCCEEDED));
                        JobRun later = store.queryRuns(KEY, null, 100).stream()
                                .filter(run -> !acceptedAtExit.contains(run.runId()) && run.state() == JobRunState.SUCCEEDED)
                                .findFirst().orElseThrow();
                        for (JobRun run : List.of(original, later)) {
                            assertEquals(1, database.business.queryForObject("SELECT COUNT(*) FROM business_result WHERE run_id=?",
                                    Integer.class, run.runId()));
                            var works = store.queryWorkItems(run.runId(), null, 10);
                            assertEquals(1, works.size());
                            var attempts = store.queryAttempts(works.getFirst().workItemId(), 0, 10);
                            assertEquals(1, attempts.size());
                            assertEquals(ExecutionAttemptState.SUCCEEDED, attempts.getFirst().state());
                        }
                        assertEquals(200, get(http, secondPort, "/health/ready").statusCode());
                        assertTrue(second.process.isAlive());
                    } finally {
                        worker.shutdown(Duration.ofSeconds(2));
                        assertTrue(worker.awaitTermination(Duration.ofSeconds(5)), "Worker 未完成关闭");
                    }
                }
                second.stop();
                assertEquals(closedEvents, second.providerEvents());
                assertTrue(store.queryRuns(KEY, null, 100).size() >= 2, "两个进程退出后共享事实仍可读取");
            }
        }
    }

    /** serve 缺少共享格式时必须失败并释放提供者连接，不能创建调度表或回落到文件模式。 */
    @Test
    void testSharedServeWithMissingSchemaDoesNotInitialize() throws Exception {
        try (SharedDatabase database = new SharedDatabase(true); Child child = child(database, "serve", Map.of())) {
            assertNotEquals(0, child.awaitExit(), child.output());
            assertEquals(0, database.schedulerTables());
            assertFalse(child.output().contains("TIANSHU_SERVER_STARTED"));
            assertFalse(Files.exists(child.dataDirectory));
            assertEquals(List.of("OPEN", "CLOSED"), child.providerEvents());
        }
    }

    /** 重复 init 明确拒绝，原定义、运行、分片和触发回执完整保持。 */
    @Test
    void testRepeatedSharedInitPreservesOriginalFacts() throws Exception {
        try (SharedDatabase database = new SharedDatabase(true)) {
            initialize(database, false);
            try (JdbcSchedulerStore store = database.openStore()) {
                store.declareHandler(KEY.application(), "scan", CAPABILITY);
                var definition = store.createJob(KEY, new JobSpec("scan", "original", POLICY, new Sharding(2, Map.of()), null),
                        JobDefinitionState.ENABLED);
                var run = store.acceptShardRun(KEY, definition.version(), "original-request", Instant.EPOCH, null);
                var works = store.queryWorkItems(run.runId(), null, 10);
                int tableCount = database.schedulerTables();
                try (Child again = child(database, "init", Map.of())) {
                    assertNotEquals(0, again.awaitExit(), again.output());
                    assertFalse(again.output().contains("TIANSHU_SHARED_DATABASE_INITIALIZED"));
                    assertEquals(List.of("OPEN", "CLOSED"), again.providerEvents());
                }
                assertEquals(tableCount, database.schedulerTables());
                assertEquals(definition, store.findJob(KEY));
                assertEquals(run, store.findRun(run.runId()));
                assertEquals(works, store.queryWorkItems(run.runId(), null, 10));
                assertEquals(run, store.acceptShardRun(KEY, definition.version(), "original-request", Instant.EPOCH, null));
            }
        }
    }

    /** shared 未提供数据源时 init/serve 都必须明确拒绝，不创建任何本地调度目录。 */
    @Test
    void testSharedModeWithMissingProviderDoesNotFallBackToEmbedded() throws Exception {
        try (SharedDatabase database = new SharedDatabase(true)) {
            for (String command : List.of("init", "serve")) {
                try (Child child = child(database, command, Map.of("TIANSHU_DATASOURCE_PROVIDER", ""))) {
                    assertNotEquals(0, child.awaitExit(), child.output());
                    assertTrue(child.output().contains("TIANSHU_SERVER_START_FAILED"), child.output());
                    assertFalse(Files.exists(child.dataDirectory));
                    assertEquals(List.of(), child.providerEvents());
                    assertEquals(0, database.schedulerTables());
                }
            }
        }
    }

    /** 本地日志目录没有跨节点归属保证，shared serve 必须拒绝该配置，而非悄悄忽略。 */
    @Test
    void testSharedServeRejectsLocalLogArchive() throws Exception {
        try (SharedDatabase database = new SharedDatabase(true)) {
            initialize(database, false);
            Path logs = directory.resolve("rejected-logs");
            Map<String, String> options = Map.of("TIANSHU_LOG_ENABLED", "true", "TIANSHU_LOG_DIR", logs.toString(),
                    "TIANSHU_LOG_RETENTION_DAYS", "1", "TIANSHU_LOG_MAX_ATTEMPT_BYTES", "4096",
                    "TIANSHU_LOG_MAX_TOTAL_BYTES", "8192");
            try (Child child = child(database, "serve", options)) {
                assertNotEquals(0, child.awaitExit(), child.output());
                assertFalse(child.output().contains("TIANSHU_SERVER_STARTED"));
                assertFalse(Files.exists(logs));
                assertEquals(List.of(), child.providerEvents());
            }
        }
    }

    /** 非自动提交连接不适合执行显式初始化 DDL，失败时不得留下任何天枢表。 */
    @Test
    void testSharedInitRejectsTransactionalConnectionBeforeDdl() throws Exception {
        try (SharedDatabase database = new SharedDatabase(true);
             Child child = child(database, "init", Map.of("TIANSHU_TEST_AUTO_COMMIT", "false"))) {
            assertNotEquals(0, child.awaitExit(), child.output());
            assertEquals(0, database.schedulerTables());
            assertEquals(List.of("OPEN", "CLOSED"), child.providerEvents());
        }
    }

    /** H2 只有 MySQL 模式用于本适配验证；普通模式必须在 DDL 之前拒绝。 */
    @Test
    void testSharedInitRejectsUnsupportedDatabaseModeBeforeDdl() throws Exception {
        try (SharedDatabase database = new SharedDatabase(false); Child child = child(database, "init", Map.of())) {
            assertNotEquals(0, child.awaitExit(), child.output());
            assertEquals(0, database.schedulerTables());
            assertEquals(List.of("OPEN", "CLOSED"), child.providerEvents());
        }
    }

    /** 已打开的共享数据源遇到端口占用时应释放，原库仍然可以由其他进程使用。 */
    @Test
    void testSharedServeReleasesProviderAfterBindFailure() throws Exception {
        try (SharedDatabase database = new SharedDatabase(true);
             ServerSocket occupied = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            initialize(database, false);
            try (Child child = child(database, "serve", Map.of("TIANSHU_PORT", Integer.toString(occupied.getLocalPort())))) {
                assertNotEquals(0, child.awaitExit(), child.output());
                assertFalse(child.output().contains("TIANSHU_SERVER_STARTED"));
                assertEquals(List.of("OPEN", "CLOSED"), child.providerEvents());
            }
            try (JdbcSchedulerStore store = database.openStore()) {
                assertEquals(List.of(), store.queryJobs(KEY.application(), null, 10));
            }
        }
    }

    /** 非默认账号及带两端空格的密码原样传给驱动；错误密码拒绝启动，正常凭据仍能继续使用原库。 */
    @Test
    void testJdbcConfigurationUsesDeclaredCredentialsAndRejectsWrongPassword() throws Exception {
        String password = " " + UUID.randomUUID() + " ";
        String wrongPassword = UUID.randomUUID().toString();
        try (SharedDatabase database = new SharedDatabase(true, "job_" + UUID.randomUUID().toString().replace("-", ""), password);
             HttpClient http = HttpClient.newHttpClient()) {
            try (Child initializer = child(database, "init", Map.of("TIANSHU_JDBC_DRIVER_CLASS", "org.h2.Driver"), true)) {
                assertEquals(0, initializer.awaitExit(), initializer.output());
                assertTrue(initializer.output().contains("TIANSHU_SHARED_DATABASE_INITIALIZED"), initializer.output());
                assertFalse(initializer.output().contains(password), "启动输出不能包含密码");
                assertFalse(Files.exists(initializer.dataDirectory));
            }
            int tableCount = database.schedulerTables();
            try (Child rejected = child(database, "serve", Map.of("TIANSHU_JDBC_PASSWORD", wrongPassword,
                    "TIANSHU_JDBC_CONNECTION_TIMEOUT_MS", "250"), true)) {
                assertNotEquals(0, rejected.awaitExit(), rejected.output());
                assertTrue(rejected.output().contains("TIANSHU_SERVER_START_FAILED"), rejected.output());
                assertFalse(rejected.output().contains(wrongPassword), "启动错误不能输出错误密码");
                assertFalse(rejected.output().contains(password), "启动错误不能输出原密码");
                assertFalse(rejected.output().contains("TIANSHU_SERVER_STARTED"));
                assertFalse(Files.exists(rejected.dataDirectory));
                assertEquals(tableCount, database.schedulerTables());
            }
            try (Child accepted = child(database, "serve", Map.of(), true)) {
                int port = accepted.startedPort();
                await(() -> get(http, port, "/health/ready").statusCode() == 200);
                assertTrue(accepted.process.isAlive());
                accepted.stop();
                assertFalse(accepted.output().contains(password), "正常退出不能输出密码");
            }
        }
    }

    /** 自定义 provider 与内置 JDBC 的任意配置不可混用；冲突必须在打开数据源、建表之前拒绝。 */
    @Test
    void testProviderRejectsSimultaneousJdbcConfiguration() throws Exception {
        try (SharedDatabase database = new SharedDatabase(true)) {
            for (Map<String, String> conflict : List.of(Map.of("TIANSHU_JDBC_URL", database.url()),
                    Map.of("TIANSHU_JDBC_MAX_POOL_SIZE", "8"))) {
                try (Child rejected = child(database, "init", conflict)) {
                    assertNotEquals(0, rejected.awaitExit(), rejected.output());
                    assertTrue(rejected.output().contains("TIANSHU_SERVER_START_FAILED"), rejected.output());
                    assertEquals(List.of(), rejected.providerEvents());
                    assertEquals(0, database.schedulerTables());
                    assertFalse(Files.exists(rejected.dataDirectory));
                }
            }
        }
    }

    /** 文件模式误带 provider 或 JDBC 配置必须拒绝；不能悄悄忽略外部配置并创建本地库。 */
    @Test
    void testEmbeddedModeRejectsSharedDatasourceConfiguration() throws Exception {
        try (SharedDatabase database = new SharedDatabase(true)) {
            for (boolean builtinJdbc : List.of(false, true)) {
                try (Child rejected = child(database, "init", Map.of("TIANSHU_STORAGE_MODE", "embedded"), builtinJdbc)) {
                    assertNotEquals(0, rejected.awaitExit(), rejected.output());
                    assertTrue(rejected.output().contains("TIANSHU_SERVER_START_FAILED"), rejected.output());
                    assertEquals(List.of(), rejected.providerEvents());
                    assertFalse(Files.exists(rejected.dataDirectory));
                    assertEquals(0, database.schedulerTables());
                }
            }
        }
    }

    /** 内置配置缺失、显式空值或越界时启动失败，不创建调度表、本地库或泄露密码。 */
    @ParameterizedTest(name = "[{index}] {0}, missing={2}")
    @MethodSource("invalidJdbcConfiguration")
    void testBuiltinJdbcRejectsInvalidConfiguration(String field, String value, boolean missing) throws Exception {
        String password = UUID.randomUUID().toString();
        Set<String> omitted = missing ? Set.of(field) : Set.of();
        try (SharedDatabase database = new SharedDatabase(true, "configured_user", password);
             Child rejected = new Child(database, "init", Files.createDirectory(directory.resolve("invalid-configuration")),
                     Map.of(field, value), true, omitted)) {
            assertNotEquals(0, rejected.awaitExit(), rejected.output());
            assertTrue(rejected.output().contains("TIANSHU_SERVER_START_FAILED"), rejected.output());
            assertFalse(rejected.output().contains("TIANSHU_SHARED_DATABASE_INITIALIZED"));
            assertFalse(rejected.output().contains(password), "拒绝配置时不能输出密码");
            assertFalse(Files.exists(rejected.dataDirectory));
            assertEquals(0, database.schedulerTables());
            assertEquals(List.of(), rejected.providerEvents());
        }
    }

    private static Stream<Arguments> invalidJdbcConfiguration() {
        return Stream.of(
                Arguments.of("TIANSHU_JDBC_URL", "", true),
                Arguments.of("TIANSHU_JDBC_URL", "  ", false),
                Arguments.of("TIANSHU_JDBC_USERNAME", "", true),
                Arguments.of("TIANSHU_JDBC_USERNAME", "  ", false),
                Arguments.of("TIANSHU_JDBC_PASSWORD", "", true),
                Arguments.of("TIANSHU_JDBC_DRIVER_CLASS", "  ", false),
                Arguments.of("TIANSHU_JDBC_DRIVER_CLASS", "missing.jdbc.Driver", false),
                Arguments.of("TIANSHU_JDBC_MAX_POOL_SIZE", "0", false),
                Arguments.of("TIANSHU_JDBC_CONNECTION_TIMEOUT_MS", "249", false));
    }

    /** 内置 JDBC 的 serve 只恢复已初始化格式，缺 schema 不能隐式建库。 */
    @Test
    void testBuiltinJdbcServeWithMissingSchemaDoesNotInitialize() throws Exception {
        try (SharedDatabase database = new SharedDatabase(true); Child rejected = child(database, "serve", Map.of(), true)) {
            assertNotEquals(0, rejected.awaitExit(), rejected.output());
            assertTrue(rejected.output().contains("TIANSHU_SERVER_START_FAILED"), rejected.output());
            assertFalse(rejected.output().contains("TIANSHU_SERVER_STARTED"));
            assertFalse(Files.exists(rejected.dataDirectory));
            assertEquals(0, database.schedulerTables());
        }
    }

    /** 内置 JDBC 重复 init 不重建定义、运行、分片和请求回执；拒绝后原请求仍能查回。 */
    @Test
    void testBuiltinJdbcRepeatedInitPreservesOriginalFacts() throws Exception {
        try (SharedDatabase database = new SharedDatabase(true)) {
            initialize(database, true);
            try (JdbcSchedulerStore store = database.openStore()) {
                store.declareHandler(KEY.application(), "scan", CAPABILITY);
                var definition = store.createJob(KEY, new JobSpec("scan", "persisted-input", POLICY,
                        new Sharding(2, Map.of()), null), JobDefinitionState.ENABLED);
                var run = store.acceptShardRun(KEY, definition.version(), "persisted-request", Instant.EPOCH, null);
                var works = store.queryWorkItems(run.runId(), null, 10);
                int tables = database.schedulerTables();
                try (Child rejected = child(database, "init", Map.of(), true)) {
                    assertNotEquals(0, rejected.awaitExit(), rejected.output());
                    assertTrue(rejected.output().contains("TIANSHU_SERVER_START_FAILED"), rejected.output());
                    assertFalse(rejected.output().contains("TIANSHU_SHARED_DATABASE_INITIALIZED"));
                    assertFalse(Files.exists(rejected.dataDirectory));
                }
                assertEquals(tables, database.schedulerTables());
                assertEquals(definition, store.findJob(KEY));
                assertEquals(run, store.findRun(run.runId()));
                assertEquals(works, store.queryWorkItems(run.runId(), null, 10));
                assertEquals(run, store.acceptShardRun(KEY, definition.version(), "persisted-request", Instant.EPOCH, null));
            }
        }
    }

    /** 端口占用使内置 JDBC 进程退出后不残留数据库会话，下一实例仍可正常就绪。 */
    @Test
    void testBuiltinJdbcBindFailureLeavesDatabaseUsable() throws Exception {
        try (SharedDatabase database = new SharedDatabase(true); HttpClient http = HttpClient.newHttpClient();
             ServerSocket occupied = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            initialize(database, true);
            int sessionsBefore = database.business.queryForObject("SELECT COUNT(*) FROM INFORMATION_SCHEMA.SESSIONS", Integer.class);
            try (Child rejected = child(database, "serve", Map.of("TIANSHU_PORT", Integer.toString(occupied.getLocalPort())), true)) {
                assertNotEquals(0, rejected.awaitExit(), rejected.output());
                assertTrue(rejected.output().contains("TIANSHU_SERVER_START_FAILED"), rejected.output());
                assertFalse(rejected.output().contains("TIANSHU_SERVER_STARTED"));
                assertFalse(Files.exists(rejected.dataDirectory));
            }
            await(() -> database.business.queryForObject("SELECT COUNT(*) FROM INFORMATION_SCHEMA.SESSIONS", Integer.class)
                    == sessionsBefore);
            try (Child accepted = child(database, "serve", Map.of(), true)) {
                int port = accepted.startedPort();
                await(() -> get(http, port, "/health/ready").statusCode() == 200);
                accepted.stop();
            }
            await(() -> database.business.queryForObject("SELECT COUNT(*) FROM INFORMATION_SCHEMA.SESSIONS", Integer.class)
                    == sessionsBefore);
        }
    }

    private Child child(SharedDatabase database, String command, Map<String, String> overrides) throws IOException {
        return child(database, command, overrides, false);
    }

    private Child child(SharedDatabase database, String command, Map<String, String> overrides, boolean builtinJdbc) throws IOException {
        return new Child(database, command, Files.createDirectory(directory.resolve(UUID.randomUUID().toString())), overrides, builtinJdbc);
    }

    private void initialize(SharedDatabase database, boolean builtinJdbc) throws Exception {
        try (Child initializer = child(database, "init", Map.of(), builtinJdbc)) {
            assertEquals(0, initializer.awaitExit(), initializer.output());
            assertTrue(initializer.output().contains("TIANSHU_SHARED_DATABASE_INITIALIZED"), initializer.output());
            assertEquals(builtinJdbc ? List.of() : List.of("OPEN", "CLOSED"), initializer.providerEvents());
            assertFalse(Files.exists(initializer.dataDirectory), "共享初始化不能创建本地文件库");
        }
    }

    private static HttpResponse<String> get(HttpClient http, int port, String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(3)).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void await(CheckedCondition condition) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!condition.test()) {
            assertTrue(System.nanoTime() < deadline, "共享 Server 行为未在时限内收敛");
            TimeUnit.MILLISECONDS.sleep(50);
        }
    }

    @FunctionalInterface
    private interface CheckedCondition {
        boolean test() throws Exception;
    }

    private static final class SharedDatabase implements AutoCloseable {
        private final String name = "shared_process_" + UUID.randomUUID().toString().replace("-", "");
        private final String options;
        private final String username;
        private final String password;
        private final Connection keeper;
        private final Server tcp;
        private final JdbcTemplate business;

        private SharedDatabase(boolean mysqlMode) throws Exception {
            this(mysqlMode, "sa", "");
        }

        private SharedDatabase(boolean mysqlMode, String username, String password) throws Exception {
            this.username = username;
            this.password = password;
            options = mysqlMode ? ";MODE=MySQL;LOCK_TIMEOUT=5000" : ";LOCK_TIMEOUT=5000";
            String localUrl = "jdbc:h2:mem:" + name + options;
            keeper = DriverManager.getConnection(localUrl, username, password);
            try {
                business = new JdbcTemplate(new DriverManagerDataSource(localUrl, username, password));
                business.execute("CREATE TABLE business_result(attempt_id VARCHAR(256) PRIMARY KEY,run_id VARCHAR(256) NOT NULL)");
                tcp = Server.createTcpServer("-tcpPort", "0", "-tcpDaemon", "-ifExists").start();
            } catch (Exception | Error failure) {
                keeper.close();
                throw failure;
            }
        }

        private String url() {
            return "jdbc:h2:tcp://127.0.0.1:" + tcp.getPort() + "/mem:" + name + options;
        }

        private JdbcSchedulerStore openStore() {
            return JdbcSchedulerStore.open(new DriverManagerDataSource(url(), username, password), MAPPER,
                    new SpringCronScheduleCalculator());
        }

        private int schedulerTables() {
            return business.queryForObject("SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES "
                    + "WHERE TABLE_SCHEMA='PUBLIC' AND LEFT(LOWER(TABLE_NAME),10)='t_tianshu_'", Integer.class);
        }

        @Override
        public void close() throws Exception {
            tcp.stop();
            keeper.close();
        }
    }

    /**
     * 有界的测试入口：串行原文转发，目标响应已提交后终止A，再把原入口路由到B。
     * 只控制网络与进程故障，不生成成功响应、不替代Store规则，不证明生产负载均衡摘流。
     */
    private static final class CrashSwitchProxy implements AutoCloseable {
        private final Child first;
        private final URI firstRoot;
        private final URI secondRoot;
        private final String operation;
        private final JdbcSchedulerStore store;
        private final HttpServer listener;
        private final ExecutorService executor;
        private final HttpClient forwarding;
        private final URI root;
        private final CountDownLatch crashed = new CountDownLatch(1);
        private final CountDownLatch replayed = new CountDownLatch(1);
        private final List<Throwable> failures = new CopyOnWriteArrayList<>();
        private URI target;
        private byte[] originalBody;
        private String originalApplication;
        private String originalWorker;
        private JsonNode originalResponse;
        private JsonNode replayResponse;
        private ExecutionAttempt committedAttempt;
        private byte[] replayBody;
        private String replayApplication;
        private String replayWorker;

        private CrashSwitchProxy(Child first, int firstPort, int secondPort, String operation, JdbcSchedulerStore store) throws IOException {
            this.first = first;
            this.firstRoot = URI.create("http://127.0.0.1:" + firstPort + "/");
            this.secondRoot = URI.create("http://127.0.0.1:" + secondPort + "/");
            this.operation = "/worker/v2/" + operation;
            this.store = store;
            target = firstRoot;
            listener = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 16);
            executor = Executors.newFixedThreadPool(4);
            forwarding = HttpClient.newHttpClient();
            root = URI.create("http://127.0.0.1:" + listener.getAddress().getPort() + "/");
            try {
                listener.setExecutor(executor);
                listener.createContext("/", this::forward);
                listener.start();
            } catch (RuntimeException | Error failure) {
                listener.stop(0);
                executor.shutdownNow();
                forwarding.shutdownNow();
                throw failure;
            }
        }

        private synchronized void forward(HttpExchange exchange) {
            boolean deliberatelyTruncated = false;
            try (exchange) {
                byte[] body = exchange.getRequestBody().readNBytes(1024 * 1024 + 1);
                assertTrue(body.length <= 1024 * 1024, "测试请求须受协议体积预算约束");
                boolean observed = operation.equals(exchange.getRequestURI().getRawPath());
                String application = exchange.getRequestHeaders().getFirst("X-Wind-Application");
                String worker = exchange.getRequestHeaders().getFirst("X-Wind-Worker");
                URI destination = target;
                var request = HttpRequest.newBuilder(destination.resolve(exchange.getRequestURI())).timeout(WAIT)
                        .method(exchange.getRequestMethod(), HttpRequest.BodyPublishers.ofByteArray(body));
                for (String header : List.of("Content-Type", "X-Wind-Application", "X-Wind-Worker")) {
                    String value = exchange.getRequestHeaders().getFirst(header);
                    if (value != null) {
                        request.header(header, value);
                    }
                }
                var response = forwarding.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
                JsonNode responseJson = MAPPER.readTree(response.body());
                if (observed && response.statusCode() == 200 && originalBody == null && eligible(body, responseJson)) {
                    assertEquals(firstRoot, destination);
                    captureCommitted(body, responseJson);
                    originalBody = body;
                    originalApplication = application;
                    originalWorker = worker;
                    originalResponse = responseJson;
                    first.crash();
                    target = secondRoot;
                    crashed.countDown();
                    deliberatelyTruncated = true;
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, response.body().length + 1L);
                    exchange.getResponseBody().write(response.body());
                    return;
                }
                boolean originalReplay = observed && originalBody != null && destination.equals(secondRoot)
                        && sameRequestIdentity(body, originalBody);
                if (originalReplay && response.statusCode() == 200 && replayBody == null) {
                    replayBody = body;
                    replayApplication = application;
                    replayWorker = worker;
                    replayResponse = responseJson;
                }
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(response.statusCode(), response.body().length);
                exchange.getResponseBody().write(response.body());
                if (originalReplay && response.statusCode() == 200) {
                    replayed.countDown();
                }
            } catch (IOException failure) {
                if (!deliberatelyTruncated) {
                    failures.add(failure);
                }
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                failures.add(failure);
            } catch (Exception | AssertionError failure) {
                failures.add(failure);
            }
        }

        private boolean eligible(byte[] body, JsonNode response) {
            if (operation.endsWith("/claims")) {
                JsonNode assignments = response.required("result");
                return assignments.isArray() && !assignments.isEmpty();
            }
            return MAPPER.readTree(body).required("outcome").asString().equals("SUCCEEDED");
        }

        private void captureCommitted(byte[] body, JsonNode response) {
            String attemptId;
            if (operation.endsWith("/claims")) {
                JsonNode assignments = response.required("result");
                assertEquals(1, assignments.size());
                JsonNode assignment = assignments.get(0);
                JsonNode context = assignment.required("context");
                attemptId = context.required("attemptId").asString();
                committedAttempt = store.findAttempt(attemptId);
                assertNotNull(committedAttempt, "上游成功响应须已经提交到独立可读的Store");
                assertEquals(ExecutionAttemptState.GRANTED, committedAttempt.state());
                assertEquals(context.required("shardRunId").asString(), committedAttempt.workItemId());
                assertEquals(context.required("runId").asString(), store.findWorkItem(committedAttempt.workItemId()).runId());
                assertEquals(committedAttempt.leaseExpiresAt(), Instant.parse(assignment.required("leaseExpiresAt").asString()));
                assertEquals(committedAttempt.deadlineAt(), Instant.parse(assignment.required("deadlineAt").asString()));
            } else {
                attemptId = MAPPER.readTree(body).required("attemptId").asString();
                committedAttempt = store.findAttempt(attemptId);
                assertNotNull(committedAttempt, "成功回报必须先提交再注入退出");
                assertEquals(ExecutionAttemptState.SUCCEEDED, committedAttempt.state());
            }
        }

        private boolean sameRequestIdentity(byte[] left, byte[] right) {
            String key = "attemptId";
            if (operation.endsWith("/claims")) {
                key = "requestId";
            }
            return MAPPER.readTree(left).required(key).equals(MAPPER.readTree(right).required(key));
        }

        private void assertOriginalReplay(String workerId) {
            assertTrue(failures.isEmpty(), () -> "测试代理异常: " + failures);
            assertNotNull(originalBody);
            assertNotNull(replayBody);
            assertTrue(Arrays.equals(originalBody, replayBody), "原请求正文必须保持，不得用新请求碰巧完成");
            assertEquals(KEY.application(), originalApplication);
            assertEquals(originalApplication, replayApplication);
            assertEquals(workerId, originalWorker);
            assertEquals(originalWorker, replayWorker);
            if (operation.endsWith("/claims")) {
                JsonNode original = originalResponse.required("result").get(0);
                JsonNode replay = replayResponse.required("result").get(0);
                assertEquals(original.required("context"), replay.required("context"));
                assertEquals(original.required("leaseExpiresAt"), replay.required("leaseExpiresAt"));
                assertEquals(original.required("deadlineAt"), replay.required("deadlineAt"));
                assertEquals(original.required("parameters"), replay.required("parameters"));
                assertEquals(original.required("handlerKey"), replay.required("handlerKey"));
                assertEquals(original.required("handlerCapability"), replay.required("handlerCapability"));
            } else {
                assertEquals(originalResponse, replayResponse);
            }
        }

        @Override
        public void close() throws InterruptedException {
            listener.stop(0);
            executor.shutdownNow();
            forwarding.shutdownNow();
            assertTrue(executor.awaitTermination(WAIT.toSeconds(), TimeUnit.SECONDS), "测试代理线程未退出");
            assertTrue(forwarding.awaitTermination(WAIT), "测试上游HTTP客户端未退出");
        }
    }

    private static final class Child implements AutoCloseable {
        private final Process process;
        private final ExecutorService reader = Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon(true).factory());
        private final List<String> lines = new ArrayList<>();
        private final Path events;
        private final Path dataDirectory;
        private volatile boolean outputEnded;

        private Child(SharedDatabase database, String command, Path directory, Map<String, String> overrides, boolean builtinJdbc) throws IOException {
            this(database, command, directory, overrides, builtinJdbc, Set.of());
        }

        private Child(SharedDatabase database, String command, Path directory, Map<String, String> overrides,
                      boolean builtinJdbc, Set<String> omitted) throws IOException {
            events = directory.resolve("provider-events.txt");
            dataDirectory = directory.resolve("embedded-data");
            ProcessBuilder builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                    "com.wind.tianshu.server.bootstrap.WindJobServerApplication", command).redirectErrorStream(true);
            Map<String, String> environment = builder.environment();
            environment.keySet().removeIf(key -> key.startsWith("TIANSHU_"));
            environment.putAll(Map.of("TIANSHU_STORAGE_MODE", "shared",
                    "TIANSHU_DATA_DIR", dataDirectory.toString(), "TIANSHU_BIND_ADDRESS", "127.0.0.1",
                    "TIANSHU_PORT", "0", "TIANSHU_HTTP_THREADS", "4", "TIANSHU_SHUTDOWN_SECONDS", "3"));
            if (builtinJdbc) {
                environment.putAll(Map.of("TIANSHU_JDBC_URL", database.url(), "TIANSHU_JDBC_USERNAME", database.username,
                        "TIANSHU_JDBC_PASSWORD", database.password));
            } else {
                environment.putAll(Map.of("TIANSHU_DATASOURCE_PROVIDER", SharedH2DataSourceProvider.class.getName(),
                        "TIANSHU_TEST_JDBC_URL", database.url(), "TIANSHU_TEST_PROVIDER_EVENTS", events.toString()));
            }
            environment.putAll(overrides);
            omitted.forEach(environment::remove);
            process = builder.start();
            reader.submit(() -> {
                try (BufferedReader input = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = input.readLine()) != null) {
                        synchronized (lines) {
                            lines.add(line);
                            lines.notifyAll();
                        }
                    }
                } catch (IOException failure) {
                    synchronized (lines) {
                        lines.add("读取子进程输出失败: " + failure);
                    }
                } finally {
                    synchronized (lines) {
                        outputEnded = true;
                        lines.notifyAll();
                    }
                }
            });
        }

        private int startedPort() throws Exception {
            long deadline = System.nanoTime() + WAIT.toNanos();
            synchronized (lines) {
                while (true) {
                    for (String line : lines) {
                        if (line.startsWith("TIANSHU_SERVER_STARTED ")) {
                            return Integer.parseInt(line.substring("TIANSHU_SERVER_STARTED ".length()));
                        }
                    }
                    assertFalse(outputEnded, () -> "Server 提前退出: " + output());
                    assertTrue(System.nanoTime() < deadline, () -> "Server 未启动: " + output());
                    lines.wait(100);
                }
            }
        }

        private List<String> providerEvents() throws IOException {
            if (!Files.exists(events)) {
                return List.of();
            }
            return Files.readAllLines(events);
        }

        private int awaitExit() throws Exception {
            assertTrue(process.waitFor(WAIT.toSeconds(), TimeUnit.SECONDS), () -> "子进程未退出: " + output());
            reader.shutdown();
            assertTrue(reader.awaitTermination(WAIT.toSeconds(), TimeUnit.SECONDS), "子进程输出读取未退出");
            return process.exitValue();
        }

        private String output() {
            synchronized (lines) {
                return String.join("\n", lines);
            }
        }

        private void stop() throws Exception {
            process.destroy();
            awaitExit();
        }

        private void crash() throws Exception {
            assertTrue(process.isAlive(), "故障注入前A必须仍在运行");
            process.destroyForcibly();
            assertNotEquals(0, awaitExit(), "故障注入必须造成异常进程退出");
        }

        @Override
        public void close() throws Exception {
            if (process.isAlive()) {
                process.destroyForcibly();
            }
            awaitExit();
        }
    }
}
