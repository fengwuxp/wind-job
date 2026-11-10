package com.wind.tianshu;

import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.WorkerPhase;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobConfigurationChange;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.UpdateJobRequest;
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
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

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

    /** 两个进程持有的有效分片不因第三个进程加入而被窃取；排空完成后单进程仍覆盖下一轮六片。 */
    @Test
    @Timeout(80)
    void testScaleTwoToThreeThenOnePreservesActiveShardsAndBusinessScope() throws Exception {
        try (Business business = new Business(6); SchedulerHost server = new SchedulerHost(directory.resolve("scheduler"));
             Child first = Child.start("gated", server.endpoint(), business.url());
             Child second = Child.start("gated", server.endpoint(), business.url())) {
            String firstWorker = first.event("READY")[1];
            String secondWorker = second.event("READY")[1];
            assertNotEquals(firstWorker, secondWorker);
            server.createJob(RecoveryMode.NONE, 6);
            var original = server.scheduler.triggerJob(KEY, "six-shards", null);
            String[] firstCommit = first.event("COMMITTED");
            String[] secondCommit = second.event("COMMITTED");
            assertEquals(original.runId(), firstCommit[2]);
            assertEquals(original.runId(), secondCommit[2]);
            assertNotEquals(firstCommit[3], secondCommit[3]);
            var firstAttempt = server.store.findAttempt(firstCommit[1]);
            var secondAttempt = server.store.findAttempt(secondCommit[1]);
            List<ExecutionAttempt> held = List.of(firstAttempt, secondAttempt);
            Set<String> originalWorks = server.store.queryWorkItems(original.runId(), null, 10).stream()
                    .map(value -> value.workItemId()).collect(Collectors.toSet());
            assertEquals(6, originalWorks.size());
            assertHeld(server, held);

            try (Child survivor = Child.start("complete", server.endpoint(), business.url())) {
                String remainingWorker = survivor.event("READY")[1];
                assertNotEquals(firstWorker, remainingWorker);
                assertNotEquals(secondWorker, remainingWorker);
                for (int index = 0; index < 4; index++) {
                    assertEquals(original.runId(), survivor.event("COMMITTED")[2]);
                }
                await(() -> server.store.queryWorkItems(original.runId(), null, 10).stream()
                        .filter(value -> value.state() == JobWorkItemState.SUCCEEDED).count() == 4);
                assertHeld(server, held);
                assertEquals(JobRunState.OPEN, server.store.findRun(original.runId()).state());
                assertBusinessScope(business, original.runId(), ORIGINAL_DATE, 6);

                first.command("DRAIN");
                second.command("DRAIN");
                first.event("DRAINING");
                second.event("DRAINING");
                await(() -> observedPhase(server, firstAttempt.workerId(), WorkerPhase.DRAINING));
                await(() -> observedPhase(server, secondAttempt.workerId(), WorkerPhase.DRAINING));
                assertTrue(first.process.isAlive(), "排空请求不证明第一个进程已退出");
                assertTrue(second.process.isAlive(), "排空请求不证明第二个进程已退出");
                assertHeld(server, held);
                first.command("RELEASE");
                second.command("RELEASE");
                first.event("RELEASED");
                second.event("RELEASED");
                await(() -> server.store.findRun(original.runId()).state() == JobRunState.SUCCEEDED);
                assertTrue(first.process.isAlive(), "完成旧片后仍保留进程，以验证排空已禁止新领取");
                assertTrue(second.process.isAlive(), "完成旧片后仍保留进程，以验证排空已禁止新领取");
                assertEquals(originalWorks, server.store.queryWorkItems(original.runId(), null, 10).stream()
                        .map(value -> value.workItemId()).collect(Collectors.toSet()));
                for (String workId : originalWorks) {
                    var attempts = server.store.queryAttempts(workId, 0, 10);
                    assertEquals(1, attempts.size());
                    assertEquals(ExecutionAttemptState.SUCCEEDED, attempts.getFirst().state());
                }
                assertEquals(firstAttempt.workerId(), server.store.findAttempt(firstAttempt.attemptId()).workerId());
                assertEquals(secondAttempt.workerId(), server.store.findAttempt(secondAttempt.attemptId()).workerId());
                assertEquals(original.sharding(), server.store.findRun(original.runId()).sharding());
                assertBusinessScope(business, original.runId(), ORIGINAL_DATE, 6);

                var next = server.scheduler.triggerJob(KEY, "single-worker", NEXT_DATE);
                await(() -> server.store.findRun(next.runId()).state() == JobRunState.SUCCEEDED);
                assertBusinessScope(business, next.runId(), NEXT_DATE, 6);
                assertEquals(6, business.jdbc.queryForObject("SELECT COUNT(*) FROM business_invocation WHERE run_id=? AND worker_id=?",
                        Integer.class, next.runId(), remainingWorker));
                assertEquals(0, business.jdbc.queryForObject("SELECT COUNT(*) FROM business_invocation WHERE run_id=? AND worker_id IN (?,?)",
                        Integer.class, next.runId(), firstWorker, secondWorker));
                for (var work : server.store.queryWorkItems(next.runId(), null, 10)) {
                    assertEquals(1, server.store.queryAttempts(work.workItemId(), 0, 10).size());
                }
                first.stop();
                second.stop();
                assertFalse(first.process.isAlive());
                assertFalse(second.process.isAlive());
                survivor.stop();
            }
        }
    }

    /** 在途修改片数和默认日期只影响下一轮；新进程声明及重启不能覆盖管理配置或改写旧轮业务范围。 */
    @Test
    @Timeout(80)
    void testConfigurationChangeKeepsInFlightScopeAndSurvivesWorkerRestart() throws Exception {
        JobRun original;
        JobRun next;
        JobDefinition managed;
        JobConfigurationChange change;
        try (Business business = new Business(6); SchedulerHost server = new SchedulerHost(directory.resolve("scheduler"));
             Child first = Child.start("gated", server.endpoint(), business.url());
             Child second = Child.start("gated", server.endpoint(), business.url())) {
            first.event("READY");
            second.event("READY");
            server.createJob(RecoveryMode.NONE, 6);
            JobDefinition before = server.scheduler.findJob(KEY);
            assertNotNull(before);
            original = server.scheduler.triggerJob(KEY, "old-six", null);
            String[] firstCommit = first.event("COMMITTED");
            String[] secondCommit = second.event("COMMITTED");
            assertEquals(original.runId(), firstCommit[2]);
            assertEquals(original.runId(), secondCommit[2]);
            List<ExecutionAttempt> held = List.of(server.store.findAttempt(firstCommit[1]), server.store.findAttempt(secondCommit[1]));
            assertNotEquals(held.getFirst().workItemId(), held.getLast().workItemId());
            assertHeld(server, held);
            assertEquals(4, server.store.queryWorkItems(original.runId(), null, 10).stream()
                    .filter(value -> value.state() == JobWorkItemState.READY).count());

            JobSpec updated = new JobSpec(before.handlerKey(), NEXT_DATE, before.executionPolicy(), new Sharding(4, Map.of()), before.schedule());
            UpdateJobRequest request = new UpdateJobRequest(KEY, before.version(), "change-shards-and-date", updated,
                    "process-test-operator", "下一业务日期调整为四片");
            managed = server.scheduler.updateJob(request);
            assertEquals(before.version() + 1, managed.version());
            var changes = server.scheduler.queryJobChanges(KEY, 0, 10);
            assertEquals(1, changes.size());
            change = changes.getFirst();
            assertEquals(request, change.request());
            assertEquals(before, change.before());
            assertEquals(managed, change.after());
            assertEquals(original.parameters(), server.store.findRun(original.runId()).parameters());
            assertEquals(original.sharding(), server.store.findRun(original.runId()).sharding());

            String joiningWorker;
            try (Child joining = Child.start("complete", server.endpoint(), business.url())) {
                joiningWorker = joining.event("READY")[1];
                assertEquals(managed, server.scheduler.findJob(KEY));
                for (int index = 0; index < 4; index++) {
                    assertEquals(original.runId(), joining.event("COMMITTED")[2]);
                }
                await(() -> server.store.queryWorkItems(original.runId(), null, 10).stream()
                        .filter(value -> value.state() == JobWorkItemState.SUCCEEDED).count() == 4);
                assertHeld(server, held);
                assertBusinessScope(business, original.runId(), ORIGINAL_DATE, 6);
                assertEquals(4, business.jdbc.queryForObject("SELECT COUNT(*) FROM business_invocation WHERE run_id=? AND worker_id=? "
                        + "AND business_date=? AND shard_count=6", Integer.class, original.runId(), joiningWorker, ORIGINAL_DATE));
                assertEquals(0, business.jdbc.queryForObject("SELECT SUM(effect_count) FROM pending_record WHERE business_date=?",
                        Integer.class, NEXT_DATE));
                first.command("DRAIN");
                second.command("DRAIN");
                first.event("DRAINING");
                second.event("DRAINING");
                assertHeld(server, held);
                first.command("RELEASE");
                second.command("RELEASE");
                first.event("RELEASED");
                second.event("RELEASED");
                await(() -> server.store.findRun(original.runId()).state() == JobRunState.SUCCEEDED);
                first.stop();
                second.stop();
                joining.stop();
            }
            try (Child restarted = Child.start("complete", server.endpoint(), business.url())) {
                assertNotEquals(joiningWorker, restarted.event("READY")[1]);
                assertEquals(managed, server.scheduler.findJob(KEY));
                assertEquals(List.of(change), server.scheduler.queryJobChanges(KEY, 0, 10));
                next = server.scheduler.triggerJob(KEY, "new-four", null);
                await(() -> server.store.findRun(next.runId()).state() == JobRunState.SUCCEEDED);
                assertEquals(NEXT_DATE, next.parameters());
                assertEquals(managed.version(), next.definitionVersion());
                assertEquals(new Sharding(4, Map.of()), next.sharding());
                assertBusinessScope(business, next.runId(), NEXT_DATE, 4);
                assertEquals(List.of(0, 0), business.jdbc.queryForList("SELECT effect_count FROM pending_record "
                        + "WHERE business_date=? AND shard_index>=4 ORDER BY shard_index", Integer.class, NEXT_DATE));
                assertBusinessScope(business, original.runId(), ORIGINAL_DATE, 6);
                for (JobRun run : List.of(original, next)) {
                    var works = server.store.queryWorkItems(run.runId(), null, 10);
                    assertEquals(run.sharding().count(), works.size());
                    for (var work : works) {
                        var attempts = server.store.queryAttempts(work.workItemId(), 0, 10);
                        assertEquals(1, attempts.size());
                        assertEquals(ExecutionAttemptState.SUCCEEDED, attempts.getFirst().state());
                    }
                }
                restarted.stop();
            }
        }
        try (var reopened = EmbeddedSchedulerStore.open(directory.resolve("scheduler"), MAPPER, new SpringCronScheduleCalculator())) {
            assertEquals(managed, reopened.findJob(KEY));
            assertEquals(List.of(change), reopened.queryJobChanges(KEY, 0, 10));
            for (JobRun run : List.of(original, next)) {
                JobRun persisted = reopened.findRun(run.runId());
                assertEquals(JobRunState.SUCCEEDED, persisted.state());
                assertEquals(run.definitionVersion(), persisted.definitionVersion());
                assertEquals(run.parameters(), persisted.parameters());
                assertEquals(run.sharding(), persisted.sharding());
            }
        }
    }

    private static void assertHeld(SchedulerHost server, List<ExecutionAttempt> held) {
        for (ExecutionAttempt original : held) {
            var current = server.store.findAttempt(original.attemptId());
            assertEquals(ExecutionAttemptState.ACTIVE, current.state());
            assertEquals(original.workerId(), current.workerId());
            var work = server.store.findWorkItem(original.workItemId());
            assertEquals(JobWorkItemState.CLAIMED, work.state());
            assertEquals(original.attemptId(), work.currentAttemptId());
            assertEquals(1, server.store.queryAttempts(work.workItemId(), 0, 10).size());
        }
    }

    private static boolean observedPhase(SchedulerHost server, String owner, WorkerPhase phase) {
        return server.store.queryWorkers(KEY.application(), null, 10).stream()
                .anyMatch(observation -> observation.status().workerId().equals(owner) && observation.status().phase() == phase);
    }

    private static void assertBusinessScope(Business business, String runId, String date, int shards) {
        assertEquals(shards, business.invocations(runId));
        assertEquals(shards, business.jdbc.queryForObject("SELECT COUNT(DISTINCT shard_index) FROM business_invocation "
                + "WHERE run_id=? AND business_date=? AND shard_count=? AND shard_index>=0 AND shard_index<?",
                Integer.class, runId, date, shards, shards));
        assertEquals(shards, business.jdbc.queryForObject("SELECT COUNT(*) FROM pending_record WHERE business_date=? AND effect_count=1",
                Integer.class, date));
    }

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
            this(1);
        }

        private Business(int shards) throws Exception {
            String local = "jdbc:h2:mem:" + name;
            keeper = DriverManager.getConnection(local, "sa", "");
            try {
                jdbc = new JdbcTemplate(new DriverManagerDataSource(local, "sa", ""));
                jdbc.execute("CREATE TABLE pending_record(business_date VARCHAR(20),shard_index INT,effect_count INT NOT NULL, "
                        + "PRIMARY KEY(business_date,shard_index))");
                for (int index = 0; index < shards; index++) {
                    jdbc.update("INSERT INTO pending_record VALUES(?,?,0),(?,?,0)", ORIGINAL_DATE, index, NEXT_DATE, index);
                }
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
            createJob(recovery, 1);
        }

        private void createJob(RecoveryMode recovery, int shards) {
            scheduler.createJob(KEY, "recover-process", ORIGINAL_DATE,
                    new ExecutionPolicy(3, recovery, Duration.ZERO, Duration.ofSeconds(45), null),
                    JobDefinitionState.ENABLED, new Sharding(shards, Map.of()));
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
            command("STOP");
            assertTrue(process.waitFor(10, TimeUnit.SECONDS), () -> "幸存进程未正常退出:\n" + output);
            assertEquals(0, process.exitValue(), () -> "幸存进程退出失败:\n" + output);
        }

        private void command(String value) throws IOException {
            process.getOutputStream().write((value + "\n").getBytes(StandardCharsets.UTF_8));
            process.getOutputStream().flush();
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
