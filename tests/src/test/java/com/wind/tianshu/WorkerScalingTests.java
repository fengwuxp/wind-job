package com.wind.tianshu;

import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.WorkerPhase;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.http.WindJobHttpHandler;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 固定六片的真实 HTTP Worker 扩缩验证；实例数变化不改变逻辑片数或运行输入。
 * 业务 H2 表按已提交状态续做，本用例不承诺任意外部副作用恰好一次或实例间均匀分配。
 *
 * @author wuxp
 * @since 2026-11-03
 */
class WorkerScalingTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final String APPLICATION = "billing";
    private static final String HANDLER = "scaling-batch";
    private static final String BUSINESS_DATE = "2026-11-03";
    private static final String PROBE_DATE = "2026-11-04";
    private static final JobKey MAIN_JOB = new JobKey(APPLICATION, "scale-six-shards");
    private static final HandlerCapability CAPABILITY = new HandlerCapability("scaling-v1", RecoveryMode.NONE, true);
    private static final int SHARDS = 6;
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Duration REPORT_GRACE = Duration.ofSeconds(8);

    @TempDir
    Path directory;

    /**
     * 两实例各占一片，第三实例加入只处理未领取的四片；缩容请求发出后旧片仍归原执行者。
     * 第三实例此时仍能处理另一轮探针业务，证明其可继续领取；旧业务实际退出后由它完成原片剩余记录。
     */
    @Test
    @Timeout(35)
    void testScaleFromTwoToThreeThenOnePreservesShardOwnershipAndBusinessProgress() throws Exception {
        JdbcTemplate business = businessDatabase();
        Boundary firstBoundary = new Boundary(true);
        Boundary secondBoundary = new Boundary(true);
        Boundary thirdBoundary = new Boundary(false);
        try (Server server = new Server(directory.resolve("scheduler"));
             HttpSchedulerClient firstClient = client(server);
             HttpSchedulerClient secondClient = client(server);
             HttpSchedulerClient thirdClient = client(server)) {
            WindJobWorker first = worker(firstClient, binding(business, "first", firstBoundary));
            WindJobWorker second = worker(secondClient, binding(business, "second", secondBoundary));
            WindJobWorker third = worker(thirdClient, binding(business, "third", thirdBoundary));
            try {
                first.start();
                second.start();
                JobRun run = trigger(server.scheduler, MAIN_JOB, BUSINESS_DATE, SHARDS);
                assertTrue(firstBoundary.committed.await(WAIT.toSeconds(), TimeUnit.SECONDS));
                assertTrue(secondBoundary.committed.await(WAIT.toSeconds(), TimeUnit.SECONDS));
                JobContext firstExecution = firstBoundary.firstExecution.get();
                JobContext secondExecution = secondBoundary.firstExecution.get();
                assertNotNull(firstExecution);
                assertNotNull(secondExecution);
                assertNotEquals(firstExecution.shardRunId(), secondExecution.shardRunId());
                List<ExecutionAttempt> originals = List.of(server.store.findAttempt(firstExecution.attemptId()),
                        server.store.findAttempt(secondExecution.attemptId()));
                Set<String> heldWorks = Set.of(firstExecution.shardRunId(), secondExecution.shardRunId());
                List<JobWorkItem> initialWorks = server.store.queryWorkItems(run.runId(), null, 20);
                Set<String> originalWorkIds = initialWorks.stream().map(JobWorkItem::workItemId).collect(Collectors.toSet());
                assertEquals(SHARDS, originalWorkIds.size());
                assertHeldAttempts(server.store, originals);

                third.start();
                await(() -> successfulShards(server.store, run.runId()) == SHARDS - 2);
                assertHeldAttempts(server.store, originals);
                assertEquals(10, processed(business, BUSINESS_DATE));
                assertEquals(0, processed(business, PROBE_DATE));
                assertEquals(JobRunState.OPEN, server.store.findRun(run.runId()).state());
                assertEquals(4, thirdBoundary.executions.size());
                assertTrue(thirdBoundary.executions.values().stream().noneMatch(context -> heldWorks.contains(context.shardRunId())));
                String thirdOwner = server.store.findAttempt(thirdBoundary.firstExecution.get().attemptId()).workerId();

                first.shutdown(REPORT_GRACE);
                second.shutdown(REPORT_GRACE);
                await(() -> originals.stream().allMatch(attempt -> observedPhase(server.store, attempt.workerId(), WorkerPhase.DRAINING)));
                assertFalse(first.awaitTermination(Duration.ZERO));
                assertFalse(second.awaitTermination(Duration.ZERO));
                JobRun probe = trigger(server.scheduler, new JobKey(APPLICATION, "scale-probe"), PROBE_DATE, 1);
                await(() -> server.store.findRun(probe.runId()).state() == JobRunState.SUCCEEDED);
                JobWorkItem probeWork = server.store.queryWorkItems(probe.runId(), null, 10).getFirst();
                assertEquals(thirdOwner, server.store.queryAttempts(probeWork.workItemId(), 0, 10).getFirst().workerId());
                assertEquals(1, processed(business, PROBE_DATE));
                assertHeldAttempts(server.store, originals);
                assertEquals(10, processed(business, BUSINESS_DATE));
                assertEquals(1, firstBoundary.executions.size());
                assertEquals(1, secondBoundary.executions.size());

                firstBoundary.release.countDown();
                secondBoundary.release.countDown();
                assertTrue(first.awaitTermination(WAIT));
                assertTrue(second.awaitTermination(WAIT));
                await(() -> server.store.findRun(run.runId()).state() == JobRunState.SUCCEEDED);
                assertCompletedRun(server.store, run, originalWorkIds, heldWorks, originals, thirdOwner);
                assertEquals(12, processed(business, BUSINESS_DATE));
                assertEquals(12, business.queryForObject("SELECT COUNT(*) FROM pending_record WHERE business_date=? AND processed_count=1",
                        Integer.class, BUSINESS_DATE));
                assertEquals(1, business.queryForObject("SELECT COUNT(*) FROM pending_record WHERE processed_by='first'", Integer.class));
                assertEquals(1, business.queryForObject("SELECT COUNT(*) FROM pending_record WHERE processed_by='second'", Integer.class));
                assertEquals(10, business.queryForObject("SELECT COUNT(*) FROM pending_record WHERE business_date=? AND processed_by='third'",
                        Integer.class, BUSINESS_DATE));
                assertEquals(1, processed(business, PROBE_DATE));
                assertTrue(thirdBoundary.executions.values().stream().filter(context -> context.runId().equals(run.runId()))
                        .allMatch(context -> context.shardCount() == SHARDS));
                assertTrue(observedPhase(server.store, originals.getFirst().workerId(), WorkerPhase.STOPPED));
                assertTrue(observedPhase(server.store, originals.getLast().workerId(), WorkerPhase.STOPPED));
            } finally {
                firstBoundary.release.countDown();
                secondBoundary.release.countDown();
                stopWorkers(List.of(first, second, third));
            }
        }
    }

    private JdbcTemplate businessDatabase() {
        JdbcTemplate business = new JdbcTemplate(new DriverManagerDataSource("jdbc:h2:file:" + directory.resolve("business"), "sa", ""));
        business.execute("CREATE TABLE pending_record(id INT PRIMARY KEY, business_date VARCHAR(10) NOT NULL, "
                + "processed_count INT NOT NULL, processed_by VARCHAR(20))");
        for (int id = 0; id < SHARDS * 2; id++) {
            business.update("INSERT INTO pending_record VALUES(?,?,0,NULL)", id, BUSINESS_DATE);
        }
        business.update("INSERT INTO pending_record VALUES(100,?,0,NULL)", PROBE_DATE);
        return business;
    }

    private static HandlerBinding<String> binding(JdbcTemplate business, String workerLabel, Boundary boundary) {
        WindDataflowJobHandler<String, Integer> batches = new WindDataflowJobHandler<>() {
            @Override
            public List<Integer> fetch(String date, WindJobExecution execution) {
                JobContext context = execution.context();
                return business.queryForList("SELECT id FROM pending_record WHERE business_date=? AND processed_count=0 "
                                + "AND MOD(id,?)=? ORDER BY id LIMIT 1", Integer.class, date, context.shardCount(), context.shardIndex());
            }

            @Override
            public void process(String date, List<Integer> batch, WindJobExecution execution) throws InterruptedException {
                JobContext context = execution.context();
                boundary.executions.putIfAbsent(context.attemptId(), context);
                boundary.firstExecution.compareAndSet(null, context);
                for (int id : batch) {
                    business.update("UPDATE pending_record SET processed_count=processed_count+1,processed_by=? WHERE id=?", workerLabel, id);
                }
                boundary.committed.countDown();
                if (!boundary.release.await(WAIT.toSeconds(), TimeUnit.SECONDS)) {
                    throw new IllegalStateException("测试业务未获得安全边界放行");
                }
            }
        };
        return new HandlerBinding<>(HANDLER, CAPABILITY, value -> value, WindDataflowJobHandlers.streaming(batches));
    }

    private static JobRun trigger(WindJobServer scheduler, JobKey key, String parameters, int shards) {
        scheduler.createJob(key, HANDLER, parameters, new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(shards, Map.of()));
        return scheduler.triggerJob(key, "trigger", null);
    }

    private static int processed(JdbcTemplate business, String date) {
        return business.queryForObject("SELECT SUM(processed_count) FROM pending_record WHERE business_date=?", Integer.class, date);
    }

    private static long successfulShards(EmbeddedSchedulerStore store, String runId) {
        return store.queryWorkItems(runId, null, 20).stream().filter(work -> work.state() == JobWorkItemState.SUCCEEDED).count();
    }

    private static void assertHeldAttempts(EmbeddedSchedulerStore store, List<ExecutionAttempt> originals) {
        for (ExecutionAttempt original : originals) {
            ExecutionAttempt current = store.findAttempt(original.attemptId());
            assertEquals(ExecutionAttemptState.ACTIVE, current.state());
            assertEquals(original.workerId(), current.workerId());
            JobWorkItem work = store.findWorkItem(original.workItemId());
            assertEquals(JobWorkItemState.CLAIMED, work.state());
            assertEquals(original.attemptId(), work.currentAttemptId());
            assertEquals(1, store.queryAttempts(work.workItemId(), 0, 10).size());
        }
    }

    private static void assertCompletedRun(EmbeddedSchedulerStore store, JobRun original, Set<String> workIds, Set<String> heldWorks,
                                         List<ExecutionAttempt> originals, String lastOwner) {
        JobRun finished = store.findRun(original.runId());
        assertEquals(JobRunState.SUCCEEDED, finished.state());
        assertEquals(original.parameters(), finished.parameters());
        assertEquals(original.sharding(), finished.sharding());
        assertEquals(original.definitionVersion(), finished.definitionVersion());
        List<JobWorkItem> works = store.queryWorkItems(original.runId(), null, 20);
        assertEquals(workIds, works.stream().map(JobWorkItem::workItemId).collect(Collectors.toSet()));
        for (JobWorkItem work : works) {
            assertEquals(JobWorkItemState.SUCCEEDED, work.state());
            assertFalse(work.unresolvedExecution());
            List<ExecutionAttempt> attempts = store.queryAttempts(work.workItemId(), 0, 10);
            assertEquals(lastOwner, attempts.getLast().workerId());
            if (heldWorks.contains(work.workItemId())) {
                ExecutionAttempt originalAttempt = originals.stream().filter(attempt -> attempt.workItemId().equals(work.workItemId())).findFirst().orElseThrow();
                assertEquals(List.of(ExecutionAttemptState.YIELDED, ExecutionAttemptState.SUCCEEDED),
                        attempts.stream().map(ExecutionAttempt::state).toList());
                assertEquals(List.of(1, 2), attempts.stream().map(ExecutionAttempt::attemptNumber).toList());
                assertEquals(originalAttempt.attemptId(), attempts.getFirst().attemptId());
                assertEquals(originalAttempt.workerId(), attempts.getFirst().workerId());
                assertNotEquals(attempts.getFirst().workerId(), attempts.getLast().workerId());
            } else {
                assertEquals(1, attempts.size());
                assertEquals(ExecutionAttemptState.SUCCEEDED, attempts.getFirst().state());
                assertEquals(1, attempts.getFirst().attemptNumber());
            }
        }
    }

    private static boolean observedPhase(EmbeddedSchedulerStore store, String workerId, WorkerPhase phase) {
        return store.queryWorkers(APPLICATION, null, 10).stream()
                .anyMatch(observation -> observation.status().workerId().equals(workerId) && observation.status().phase() == phase);
    }

    private static HttpSchedulerClient client(Server server) {
        return new HttpSchedulerClient(URI.create("http://127.0.0.1:" + server.listener.getAddress().getPort() + "/worker/v2/"),
                APPLICATION, Duration.ofSeconds(2));
    }

    private static WindJobWorker worker(HttpSchedulerClient client, HandlerBinding<String> binding) {
        return new WindJobWorker(client, APPLICATION, client.workerId(), List.of(binding), 1,
                Duration.ofMillis(25), Duration.ofMillis(200), Duration.ofMillis(100), Duration.ofMillis(100));
    }

    private static void stopWorkers(List<WindJobWorker> workers) throws InterruptedException {
        workers.forEach(worker -> worker.shutdown(REPORT_GRACE));
        boolean allStopped = true;
        for (WindJobWorker worker : workers) {
            if (!worker.awaitTermination(WAIT)) {
                allStopped = false;
            }
        }
        assertTrue(allStopped, "所有测试Worker都应实际退出");
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "等待扩缩业务状态超时");
            TimeUnit.MILLISECONDS.sleep(10);
        }
    }

    private static final class Boundary {
        private final CountDownLatch committed = new CountDownLatch(1);
        private final CountDownLatch release;
        private final AtomicReference<JobContext> firstExecution = new AtomicReference<>();
        private final Map<String, JobContext> executions = new ConcurrentHashMap<>();

        private Boundary(boolean held) {
            release = new CountDownLatch(held ? 1 : 0);
        }
    }

    private static final class Server implements AutoCloseable {
        private final EmbeddedSchedulerStore store;
        private final WindJobServer scheduler;
        private final HttpServer listener;
        private final ExecutorService executor = Executors.newFixedThreadPool(8);

        private Server(Path path) throws IOException {
            store = EmbeddedSchedulerStore.create(path, MAPPER, new SpringCronScheduleCalculator());
            scheduler = new WindJobServer(store, Clock.systemDefaultZone(), Duration.ofSeconds(10));
            listener = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 16);
            listener.setExecutor(executor);
            listener.createContext("/worker/v2/", new WindJobHttpHandler(scheduler));
            listener.start();
        }

        @Override
        public void close() throws InterruptedException {
            listener.stop(0);
            executor.shutdown();
            assertTrue(executor.awaitTermination(WAIT.toSeconds(), TimeUnit.SECONDS));
            store.close();
        }
    }
}
