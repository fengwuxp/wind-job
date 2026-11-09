package com.wind.tianshu;

import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.http.WindJobHttpHandler;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.support.WorkerRecoveryProcess;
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
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 本机独立 JVM 的 Worker 提交后崩溃验证；调度状态使用正式文件 Store，业务库通过 H2 TCP 共享。
 * 不模拟租约过期或预填后继，观察真实恢复扫描及持久尝试；不声称跨主机或任意业务恰好一次。
 *
 * @author wuxp
 * @since 2026-11-09
 */
class WorkerProcessRecoveryTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final JobKey KEY = new JobKey("billing", "process-recovery");
    private static final String ORIGINAL_DATE = "2026-11-08";
    private static final String NEXT_DATE = "2026-11-09";
    private static final Duration WAIT = Duration.ofSeconds(15);

    @TempDir
    Path directory;

    /** NONE 保留提交后失联的 UNKNOWN；幸存进程不得补执行原轮，但仍能处理新的正常周期。 */
    @Test
    @Timeout(60)
    void testCrashWithoutRecoveryKeepsUnknownAndAllowsNextRun() throws Exception {
        try (Business business = new Business(); SchedulerHost server = new SchedulerHost(directory.resolve("scheduler"));
             Child lost = Child.start("hold", server.endpoint(), business.url())) {
            String oldWorker = lost.event("READY")[1];
            server.createJob(RecoveryMode.NONE);
            var original = server.scheduler.triggerJob(KEY, "first", null);
            String[] committed = lost.event("COMMITTED");
            String attemptId = committed[1];
            assertEquals(original.runId(), committed[2]);
            assertEquals(1, business.effects(ORIGINAL_DATE));
            assertEquals(ExecutionAttemptState.ACTIVE, server.store.findAttempt(attemptId).state());
            try (Child survivor = Child.start("complete", server.endpoint(), business.url())) {
                assertNotEquals(oldWorker, survivor.event("READY")[1]);
                lost.crash();
                await(() -> server.store.findRun(original.runId()).state() == JobRunState.UNKNOWN);
                var shard = server.store.queryWorkItems(original.runId(), null, 10).getFirst();
                assertEquals(JobWorkItemState.UNKNOWN, shard.state());
                assertTrue(shard.unresolvedExecution());
                assertEquals(ExecutionAttemptState.EXPIRED, server.store.findAttempt(attemptId).state());
                assertEquals(1, server.store.queryAttempts(shard.workItemId(), 0, 10).size());
                assertEquals(1, business.invocations(original.runId()));

                var next = server.scheduler.triggerJob(KEY, "next", NEXT_DATE);
                assertEquals(next.runId(), survivor.event("COMMITTED")[2]);
                await(() -> server.store.findRun(next.runId()).state() == JobRunState.SUCCEEDED);
                assertEquals(1, business.effects(NEXT_DATE));
                assertEquals(1, business.effects(ORIGINAL_DATE));
                assertEquals(1, business.invocations(original.runId()));
                assertEquals(JobRunState.UNKNOWN, server.store.findRun(original.runId()).state());
                assertEquals(1, server.store.queryAttempts(shard.workItemId(), 0, 10).size());
                survivor.stop();
            }
        }
    }

    /** 允许未知恢复时原轮重执；业务条件更新保证一次副作用，而两次 Handler 调用及旧尝试事实仍保留。 */
    @Test
    @Timeout(60)
    void testCrashRecoveryReusesBusinessScopeAndPreservesAttemptHistory() throws Exception {
        String runId;
        String workId;
        String originalAttempt;
        try (Business business = new Business(); SchedulerHost server = new SchedulerHost(directory.resolve("scheduler"));
             Child lost = Child.start("hold", server.endpoint(), business.url())) {
            String oldWorker = lost.event("READY")[1];
            server.createJob(RecoveryMode.INCLUDING_UNCONFIRMED);
            var original = server.scheduler.triggerJob(KEY, "first", null);
            runId = original.runId();
            String[] committed = lost.event("COMMITTED");
            originalAttempt = committed[1];
            workId = committed[3];
            assertEquals(runId, committed[2]);
            assertEquals(1, business.effects(ORIGINAL_DATE));
            assertEquals(ExecutionAttemptState.ACTIVE, server.store.findAttempt(originalAttempt).state());
            try (Child survivor = Child.start("complete", server.endpoint(), business.url())) {
                String newWorker = survivor.event("READY")[1];
                assertNotEquals(oldWorker, newWorker);
                lost.crash();
                String[] recovered = survivor.event("COMMITTED");
                assertEquals(runId, recovered[2]);
                assertEquals(workId, recovered[3]);
                assertNotEquals(originalAttempt, recovered[1]);
                await(() -> server.store.findRun(runId).state() == JobRunState.SUCCEEDED);
                var attempts = server.store.queryAttempts(workId, 0, 10);
                assertEquals(2, attempts.size());
                assertEquals(List.of(ExecutionAttemptState.EXPIRED, ExecutionAttemptState.SUCCEEDED),
                        attempts.stream().map(value -> value.state()).toList());
                assertNotEquals(attempts.getFirst().workerId(), attempts.getLast().workerId());
                assertEquals(original.parameters(), server.store.findRun(runId).parameters());
                assertEquals(original.sharding(), server.store.findRun(runId).sharding());
                assertEquals(1, business.effects(ORIGINAL_DATE));
                assertEquals(0, business.effects(NEXT_DATE));
                assertEquals(2, business.invocations(runId));
                assertEquals(2, business.jdbc.queryForObject("SELECT COUNT(*) FROM business_invocation WHERE run_id=? "
                        + "AND work_item_id=? AND business_date=? AND shard_index=0 AND shard_count=1", Integer.class,
                        runId, workId, ORIGINAL_DATE));
                assertEquals(2, business.jdbc.queryForObject("SELECT COUNT(DISTINCT worker_id) FROM business_invocation WHERE run_id=?",
                        Integer.class, runId));
                survivor.stop();
            }
        }
        try (var reopened = EmbeddedSchedulerStore.open(directory.resolve("scheduler"), MAPPER, new SpringCronScheduleCalculator())) {
            assertEquals(JobRunState.SUCCEEDED, reopened.findRun(runId).state());
            assertEquals(ExecutionAttemptState.EXPIRED, reopened.findAttempt(originalAttempt).state());
            assertEquals(2, reopened.queryAttempts(workId, 0, 10).size());
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "等待真实恢复及业务结果超时");
            TimeUnit.MILLISECONDS.sleep(25);
        }
    }

    private static final class Business implements AutoCloseable {
        private final String name = "process_" + UUID.randomUUID().toString().replace("-", "");
        private final Connection keeper;
        private final Server tcp;
        private final JdbcTemplate jdbc;

        private Business() throws Exception {
            String local = "jdbc:h2:mem:" + name;
            keeper = DriverManager.getConnection(local, "sa", "");
            try {
                jdbc = new JdbcTemplate(new DriverManagerDataSource(local, "sa", ""));
                jdbc.execute("CREATE TABLE pending_record(business_date VARCHAR(20),shard_index INT,effect_count INT NOT NULL, "
                        + "PRIMARY KEY(business_date,shard_index))");
                jdbc.update("INSERT INTO pending_record VALUES(?,0,0),(?,0,0)", ORIGINAL_DATE, NEXT_DATE);
                jdbc.execute("CREATE TABLE business_invocation(attempt_id VARCHAR(256) PRIMARY KEY,run_id VARCHAR(256),"
                        + "work_item_id VARCHAR(256),worker_id VARCHAR(256),business_date VARCHAR(20),shard_index INT,shard_count INT)");
                tcp = Server.createTcpServer("-tcpPort", "0", "-tcpDaemon", "-ifExists").start();
            } catch (Exception | Error failure) {
                keeper.close();
                throw failure;
            }
        }

        private String url() {
            return "jdbc:h2:tcp://127.0.0.1:" + tcp.getPort() + "/mem:" + name;
        }

        private int effects(String date) {
            return jdbc.queryForObject("SELECT effect_count FROM pending_record WHERE business_date=? AND shard_index=0", Integer.class, date);
        }

        private int invocations(String runId) {
            return jdbc.queryForObject("SELECT COUNT(*) FROM business_invocation WHERE run_id=?", Integer.class, runId);
        }

        @Override
        public void close() throws Exception {
            tcp.stop();
            keeper.close();
        }
    }

    private static final class SchedulerHost implements AutoCloseable {
        private final EmbeddedSchedulerStore store;
        private final WindJobServer scheduler;
        private final HttpServer listener;
        private final ExecutorService executor = Executors.newFixedThreadPool(4);

        private SchedulerHost(Path data) throws IOException {
            store = EmbeddedSchedulerStore.create(data, MAPPER, new SpringCronScheduleCalculator());
            scheduler = new WindJobServer(store, Clock.systemDefaultZone(), Duration.ofSeconds(2));
            try {
                listener = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 16);
            } catch (IOException | RuntimeException failure) {
                executor.shutdown();
                store.close();
                throw failure;
            }
            listener.setExecutor(executor);
            listener.createContext("/worker/v2/", new WindJobHttpHandler(scheduler));
            listener.start();
            scheduler.startReconciliation(Duration.ofMillis(100), 20);
        }

        private String endpoint() {
            return "http://127.0.0.1:" + listener.getAddress().getPort() + "/worker/v2/";
        }

        private void createJob(RecoveryMode recovery) {
            scheduler.createJob(KEY, "recover-process", ORIGINAL_DATE,
                    new ExecutionPolicy(3, recovery, Duration.ZERO, Duration.ofSeconds(45), null),
                    JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        }

        @Override
        public void close() throws InterruptedException {
            scheduler.shutdownReconciliation();
            listener.stop(0);
            executor.shutdown();
            assertTrue(scheduler.awaitReconciliationTermination(WAIT));
            assertTrue(executor.awaitTermination(WAIT.toSeconds(), TimeUnit.SECONDS));
            store.close();
        }
    }

    private static final class Child implements AutoCloseable {
        private final Process process;
        private final ExecutorService reader = Executors.newSingleThreadExecutor();
        private final BlockingQueue<String> events = new LinkedBlockingQueue<>();
        private final StringBuffer output = new StringBuffer();

        private Child(Process process) {
            this.process = process;
            reader.submit(() -> {
                try (var lines = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = lines.readLine()) != null) {
                        if (output.length() < 32768) {
                            output.append(line).append('\n');
                        }
                        if (line.startsWith("PROBE ")) {
                            events.add(line.substring(6));
                        }
                    }
                } catch (IOException failure) {
                    output.append(failure);
                } finally {
                    events.add("OUTPUT_CLOSED");
                }
            });
        }

        private static Child start(String mode, String endpoint, String businessUrl) throws IOException {
            String executable = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            return new Child(new ProcessBuilder(executable, "-cp", classpath, WorkerRecoveryProcess.class.getName(),
                    mode, endpoint, businessUrl).redirectErrorStream(true).start());
        }

        private String[] event(String expected) throws InterruptedException {
            String value = events.poll(WAIT.toSeconds(), TimeUnit.SECONDS);
            assertNotNull(value, () -> "子进程握手超时:\n" + output);
            String[] fields = value.split(" ");
            assertEquals(expected, fields[0], () -> "子进程事件不符合预期:\n" + output);
            return fields;
        }

        private void crash() throws InterruptedException {
            assertTrue(process.isAlive(), () -> "故障注入前子进程已退出:\n" + output);
            process.destroyForcibly();
            assertTrue(process.waitFor(5, TimeUnit.SECONDS), "必须确认旧进程已退出");
            assertFalse(process.isAlive());
            assertNotEquals(0, process.exitValue());
        }

        private void stop() throws Exception {
            process.getOutputStream().write("STOP\n".getBytes(StandardCharsets.UTF_8));
            process.getOutputStream().flush();
            assertTrue(process.waitFor(10, TimeUnit.SECONDS), () -> "幸存进程未正常退出:\n" + output);
            assertEquals(0, process.exitValue(), () -> "幸存进程退出失败:\n" + output);
        }

        @Override
        public void close() throws InterruptedException {
            try {
                if (process.isAlive()) {
                    process.destroyForcibly();
                    assertTrue(process.waitFor(5, TimeUnit.SECONDS), "测试子进程清理失败");
                }
            } finally {
                reader.shutdown();
                assertTrue(reader.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }
}
