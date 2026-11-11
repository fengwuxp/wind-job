package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.MisfirePolicy;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.jdbc.JdbcSchedulerStore;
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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 独立 Server 经 DataSource provider 使用共享 JDBC；验证显式初始化、配置拒绝、资源归属和节点退出后的调度。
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
        try (SharedDatabase database = new SharedDatabase(true); HttpClient http = HttpClient.newHttpClient()) {
            initialize(database);
            try (JdbcSchedulerStore store = database.openStore();
                 Child first = child(database, "serve", Map.of());
                 Child second = child(database, "serve", Map.of())) {
                int firstPort = first.startedPort();
                int secondPort = second.startedPort();
                await(() -> get(http, firstPort, "/health/ready").statusCode() == 200);
                await(() -> get(http, secondPort, "/health/ready").statusCode() == 200);
                assertEquals(List.of("OPEN"), first.providerEvents());
                assertEquals(List.of("OPEN"), second.providerEvents());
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
                        assertEquals(List.of("OPEN", "CLOSED"), first.providerEvents());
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
                assertEquals(List.of("OPEN", "CLOSED"), second.providerEvents());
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
            initialize(database);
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
                    assertTrue(child.output().contains("TIANSHU_DATASOURCE_PROVIDER"), child.output());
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
            initialize(database);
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
            initialize(database);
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

    private Child child(SharedDatabase database, String command, Map<String, String> overrides) throws IOException {
        return new Child(database, command, Files.createDirectory(directory.resolve(UUID.randomUUID().toString())), overrides);
    }

    private void initialize(SharedDatabase database) throws Exception {
        try (Child initializer = child(database, "init", Map.of())) {
            assertEquals(0, initializer.awaitExit(), initializer.output());
            assertTrue(initializer.output().contains("TIANSHU_SHARED_DATABASE_INITIALIZED"), initializer.output());
            assertEquals(List.of("OPEN", "CLOSED"), initializer.providerEvents());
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
        private final Connection keeper;
        private final Server tcp;
        private final JdbcTemplate business;

        private SharedDatabase(boolean mysqlMode) throws Exception {
            options = mysqlMode ? ";MODE=MySQL;LOCK_TIMEOUT=5000" : ";LOCK_TIMEOUT=5000";
            String localUrl = "jdbc:h2:mem:" + name + options;
            keeper = DriverManager.getConnection(localUrl, "sa", "");
            try {
                business = new JdbcTemplate(new DriverManagerDataSource(localUrl, "sa", ""));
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
            return JdbcSchedulerStore.open(new DriverManagerDataSource(url(), "sa", ""), MAPPER,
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

    private static final class Child implements AutoCloseable {
        private final Process process;
        private final ExecutorService reader = Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon(true).factory());
        private final List<String> lines = new ArrayList<>();
        private final Path events;
        private final Path dataDirectory;
        private volatile boolean outputEnded;

        private Child(SharedDatabase database, String command, Path directory, Map<String, String> overrides) throws IOException {
            events = directory.resolve("provider-events.txt");
            dataDirectory = directory.resolve("embedded-data");
            ProcessBuilder builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                    "com.wind.tianshu.server.bootstrap.WindJobServerApplication", command).redirectErrorStream(true);
            Map<String, String> environment = builder.environment();
            environment.keySet().removeIf(key -> key.startsWith("TIANSHU_"));
            environment.putAll(Map.of("TIANSHU_STORAGE_MODE", "shared",
                    "TIANSHU_DATASOURCE_PROVIDER", SharedH2DataSourceProvider.class.getName(),
                    "TIANSHU_TEST_JDBC_URL", database.url(), "TIANSHU_TEST_PROVIDER_EVENTS", events.toString(),
                    "TIANSHU_DATA_DIR", dataDirectory.toString(), "TIANSHU_BIND_ADDRESS", "127.0.0.1",
                    "TIANSHU_PORT", "0", "TIANSHU_HTTP_THREADS", "4", "TIANSHU_SHUTDOWN_SECONDS", "3"));
            environment.putAll(overrides);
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

        @Override
        public void close() throws Exception {
            if (process.isAlive()) {
                process.destroyForcibly();
            }
            awaitExit();
        }
    }
}
