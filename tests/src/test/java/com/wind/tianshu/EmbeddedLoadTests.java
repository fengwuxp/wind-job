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
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.http.WindJobHttpHandler;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 有界历史下的混合业务验证；正式文件 Store、真实 HTTP Worker 与 H2 业务表均参与执行。
 * 样本规模、时间和文件大小仅用于解释本次验证，不构成生产吞吐或调度公平性承诺。
 *
 * @author wuxp
 * @since 2026-11-03
 */
class EmbeddedLoadTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final String APPLICATION = "billing";
    private static final JobKey HISTORY = new JobKey(APPLICATION, "history");
    private static final JobKey BATCH = new JobKey(APPLICATION, "mixed-batch");
    private static final HandlerCapability HISTORY_CAPABILITY = new HandlerCapability("history-v1", RecoveryMode.NONE);
    private static final HandlerCapability MIXED_CAPABILITY = new HandlerCapability("mixed-v1", RecoveryMode.AFTER_FAILURE);
    private static final int HISTORY_RUNS = 128;
    private static final int SHARDS = 8;
    private static final int SHORT_JOBS = 8;
    private static final int CAPACITY = 2;
    private static final Duration WAIT = Duration.ofSeconds(20);

    @TempDir
    Path directory;

    /**
     * 已有 128 轮历史时，双 Worker 各占满两格，分页查询仍可完成；保留一个长片期间短任务可以结束。
     * 第零片首次失败后重试，业务表每条记录只完成一次，历史分页无漏无重且文件重开后仍完整。
     */
    @Test
    void testMixedJobsAndQueriesPreserveFactsWithAccumulatedHistory() throws Exception {
        long started = System.nanoTime();
        Path database = directory.resolve("scheduler");
        JdbcTemplate business = business();
        Gates gates = new Gates();
        List<String> historyIds;
        String batchRunId;
        try (Server server = new Server(database);
             HttpSchedulerClient firstClient = client(server);
             HttpSchedulerClient secondClient = client(server);
             ExecutorService readers = Executors.newSingleThreadExecutor()) {
            historyIds = seedHistory(server.scheduler, database.resolve("scheduler.mv.db"));
            server.scheduler.declareHandler(APPLICATION, "mixed", MIXED_CAPABILITY);
            server.scheduler.createJob(BATCH, "mixed", "batch", policy(2, RecoveryMode.AFTER_FAILURE),
                    JobDefinitionState.ENABLED, new Sharding(SHARDS, Map.of()));
            JobRun batch = server.scheduler.triggerJob(BATCH, "mixed-batch", null);
            batchRunId = batch.runId();
            LoadProbe firstProbe = new LoadProbe();
            LoadProbe secondProbe = new LoadProbe();
            WindJobWorker first = worker(firstClient, binding(business, gates, firstProbe));
            WindJobWorker second = worker(secondClient, binding(business, gates, secondProbe));
            try {
                first.start();
                second.start();
                assertTrue(gates.full.await(WAIT.toSeconds(), TimeUnit.SECONDS), "两个实例应同时承担四个业务执行");
                assertEquals(CAPACITY, firstProbe.active.get());
                assertEquals(CAPACITY, secondProbe.active.get());
                CountDownLatch firstPage = new CountDownLatch(1);
                var browsing = readers.submit(() -> {
                    for (int traversal = 0; traversal < 4; traversal++) {
                        assertEquals(historyIds, history(server.scheduler, firstPage));
                    }
                    return 4;
                });
                assertTrue(firstPage.await(WAIT.toSeconds(), TimeUnit.SECONDS), "业务执行期间分页查询应返回");
                gates.firstWave.countDown();
                assertTrue(gates.longEntered.await(WAIT.toSeconds(), TimeUnit.SECONDS));
                List<JobRun> shortRuns = triggerShortJobs(server.scheduler);
                await(() -> shortRuns.stream().allMatch(run -> server.scheduler.findRun(run.runId()).state() == JobRunState.SUCCEEDED));
                assertEquals(JobRunState.OPEN, server.scheduler.findRun(batchRunId).state(), "长片尚未退出，不得提前收尾整轮");
                assertEquals(SHORT_JOBS, business.queryForObject("SELECT COUNT(*) FROM short_result WHERE completed_count=1", Integer.class));
                assertEquals(SHORT_JOBS, business.queryForObject("SELECT SUM(completed_count) FROM short_result", Integer.class));
                assertEquals(4, browsing.get(WAIT.toSeconds(), TimeUnit.SECONDS));
                gates.longRelease.countDown();
                await(() -> server.scheduler.findRun(batchRunId).state() == JobRunState.SUCCEEDED);
                assertEquals(64, business.queryForObject("SELECT COUNT(*) FROM batch_record WHERE processed_count=1", Integer.class));
                assertEquals(64, business.queryForObject("SELECT SUM(processed_count) FROM batch_record", Integer.class));
                verifyBatchHistory(server.scheduler, batchRunId);
            } finally {
                gates.firstWave.countDown();
                gates.longRelease.countDown();
                first.shutdown(Duration.ofSeconds(3));
                second.shutdown(Duration.ofSeconds(3));
                assertTrue(first.awaitTermination(WAIT));
                assertTrue(second.awaitTermination(WAIT));
            }
            assertEquals(CAPACITY, firstProbe.peak.get());
            assertEquals(CAPACITY, secondProbe.peak.get());
            assertEquals(0, firstProbe.active.get());
            assertEquals(0, secondProbe.active.get());
            assertEquals(historyIds, history(server.scheduler, new CountDownLatch(0)));
        }
        try (EmbeddedSchedulerStore reopened = EmbeddedSchedulerStore.open(database, MAPPER, new SpringCronScheduleCalculator())) {
            WindJobServer scheduler = new WindJobServer(reopened, Clock.systemDefaultZone(), Duration.ofSeconds(10));
            assertEquals(historyIds, history(scheduler, new CountDownLatch(0)));
            assertEquals(JobRunState.SUCCEEDED, scheduler.findRun(batchRunId).state());
            verifyBatchHistory(scheduler, batchRunId);
        }
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        System.out.println("TIANSHU_MIXED_SAMPLE historyRuns=" + HISTORY_RUNS + " shards=" + SHARDS + " shortJobs=" + SHORT_JOBS
                + " workers=2 capacityPerWorker=" + CAPACITY + " elapsedMillis=" + elapsedMillis
                + " closedFileBytes=" + Files.size(database.resolve("scheduler.mv.db")));
    }

    private JdbcTemplate business() {
        JdbcTemplate jdbc = new JdbcTemplate(new DriverManagerDataSource("jdbc:h2:file:" + directory.resolve("business"), "sa", ""));
        jdbc.execute("CREATE TABLE batch_record(id INT PRIMARY KEY, processed_count INT NOT NULL)");
        jdbc.update("INSERT INTO batch_record SELECT X,0 FROM SYSTEM_RANGE(0,63)");
        jdbc.execute("CREATE TABLE short_result(id INT PRIMARY KEY, completed_count INT NOT NULL)");
        jdbc.update("INSERT INTO short_result SELECT X,0 FROM SYSTEM_RANGE(0,7)");
        return jdbc;
    }

    private static List<String> seedHistory(WindJobServer scheduler, Path databaseFile) throws IOException {
        scheduler.declareHandler(APPLICATION, "history", HISTORY_CAPABILITY);
        scheduler.createJob(HISTORY, "history", "past", policy(1, RecoveryMode.NONE), JobDefinitionState.ENABLED);
        System.out.println("TIANSHU_HISTORY_SAMPLE runs=0 openFileBytes=" + Files.size(databaseFile));
        List<String> ids = new ArrayList<>();
        for (int index = 0; index < HISTORY_RUNS; index++) {
            JobRun run = scheduler.triggerJob(HISTORY, "history-" + index, null);
            var request = new ClaimWorkRequest(APPLICATION, "history-writer", "claim-" + index,
                    Map.of("history", HISTORY_CAPABILITY), 1, true);
            var assignments = scheduler.claimShards(request);
            assertEquals(1, assignments.size());
            var assignment = assignments.getFirst();
            assertEquals(run.runId(), assignment.context().runId());
            scheduler.startAttempt(assignment.context().attemptId(), "history-writer", "start-" + index);
            scheduler.report(new ReportExecutionRequest(assignment.context().attemptId(), "history-writer", ExecutionOutcome.SUCCEEDED, "历史样本完成"));
            assertEquals(JobRunState.SUCCEEDED, scheduler.findRun(run.runId()).state());
            ids.add(run.runId());
            if (ids.size() == 32 || ids.size() == HISTORY_RUNS) {
                System.out.println("TIANSHU_HISTORY_SAMPLE runs=" + ids.size() + " openFileBytes=" + Files.size(databaseFile));
            }
        }
        return ids.stream().sorted().toList();
    }

    private static List<String> history(WindJobServer scheduler, CountDownLatch firstPage) {
        List<String> ids = new ArrayList<>();
        String cursor = null;
        while (true) {
            List<JobRun> page = scheduler.queryRuns(HISTORY, cursor, 11);
            firstPage.countDown();
            assertTrue(page.size() <= 11);
            if (page.isEmpty()) {
                break;
            }
            for (JobRun run : page) {
                assertEquals(HISTORY, run.jobKey());
                assertEquals(JobRunState.SUCCEEDED, run.state());
                ids.add(run.runId());
            }
            assertTrue(ids.size() <= HISTORY_RUNS, "分页不得重复返回已有历史或越过任务范围");
            cursor = page.getLast().runId();
        }
        assertEquals(HISTORY_RUNS, ids.size());
        assertEquals(HISTORY_RUNS, new HashSet<>(ids).size());
        return ids;
    }

    private static List<JobRun> triggerShortJobs(WindJobServer scheduler) {
        List<JobRun> runs = new ArrayList<>();
        for (int index = 0; index < SHORT_JOBS; index++) {
            JobKey key = new JobKey(APPLICATION, "short-" + index);
            scheduler.createJob(key, "mixed", "short:" + index, policy(2, RecoveryMode.AFTER_FAILURE), JobDefinitionState.ENABLED);
            runs.add(scheduler.triggerJob(key, "trigger-short-" + index, null));
        }
        return runs;
    }

    private static HandlerBinding<String> binding(JdbcTemplate business, Gates gates, LoadProbe probe) {
        return new HandlerBinding<>("mixed", MIXED_CAPABILITY, value -> value, (input, execution) -> {
            int active = probe.active.incrementAndGet();
            probe.peak.accumulateAndGet(active, Math::max);
            try {
                if (input.startsWith("short:")) {
                    business.update("UPDATE short_result SET completed_count=completed_count+1 WHERE id=?", Integer.parseInt(input.substring(6)));
                    return;
                }
                gates.full.countDown();
                if (!gates.firstWave.await(WAIT.toSeconds(), TimeUnit.SECONDS)) {
                    throw new IllegalStateException("首批业务未获得放行");
                }
                var context = execution.context();
                if (context.shardIndex() == 0 && context.attemptNumber() == 1) {
                    throw new IOException("模拟业务提交前的可重试失败");
                }
                if (context.shardIndex() == 1) {
                    gates.longEntered.countDown();
                    if (!gates.longRelease.await(WAIT.toSeconds(), TimeUnit.SECONDS)) {
                        throw new IllegalStateException("长片未获得放行");
                    }
                }
                execution.checkActive();
                business.update("UPDATE batch_record SET processed_count=processed_count+1 WHERE MOD(id,?)=?",
                        context.shardCount(), context.shardIndex());
            } finally {
                probe.active.decrementAndGet();
            }
        });
    }

    private static void verifyBatchHistory(WindJobServer scheduler, String runId) {
        List<JobWorkItem> works = new ArrayList<>();
        String cursor = null;
        while (true) {
            List<JobWorkItem> page = scheduler.queryWorkItems(runId, cursor, 3);
            if (page.isEmpty()) {
                break;
            }
            works.addAll(page);
            assertTrue(works.size() <= SHARDS);
            cursor = page.getLast().workItemId();
        }
        assertEquals(SHARDS, works.size());
        assertEquals(SHARDS, works.stream().map(JobWorkItem::workItemId).distinct().count());
        for (JobWorkItem work : works) {
            assertEquals(JobWorkItemState.SUCCEEDED, work.state());
            assertFalse(work.unresolvedExecution());
            List<ExecutionAttempt> attempts = new ArrayList<>();
            int after = 0;
            while (true) {
                List<ExecutionAttempt> page = scheduler.queryAttempts(work.workItemId(), after, 1);
                if (page.isEmpty()) {
                    break;
                }
                attempts.addAll(page);
                assertTrue(attempts.size() <= 2);
                after = page.getLast().attemptNumber();
            }
            if (work.shard().index() == 0) {
                assertEquals(List.of(ExecutionAttemptState.FAILED, ExecutionAttemptState.SUCCEEDED),
                        attempts.stream().map(ExecutionAttempt::state).toList());
                assertEquals(List.of(1, 2), attempts.stream().map(ExecutionAttempt::attemptNumber).toList());
            } else {
                assertEquals(1, attempts.size());
                assertEquals(ExecutionAttemptState.SUCCEEDED, attempts.getFirst().state());
            }
        }
    }

    private static ExecutionPolicy policy(int attempts, RecoveryMode recovery) {
        return new ExecutionPolicy(attempts, recovery, Duration.ofMillis(20), Duration.ofMinutes(2), null);
    }

    private static HttpSchedulerClient client(Server server) {
        URI endpoint = URI.create("http://127.0.0.1:" + server.listener.getAddress().getPort() + "/worker/v2/");
        return new HttpSchedulerClient(endpoint, APPLICATION, Duration.ofSeconds(5));
    }

    private static WindJobWorker worker(HttpSchedulerClient client, HandlerBinding<String> binding) {
        return new WindJobWorker(client, APPLICATION, client.workerId(), List.of(binding), CAPACITY,
                Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(100), Duration.ofSeconds(1));
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "等待业务完成超时");
            TimeUnit.MILLISECONDS.sleep(20);
        }
    }

    private static final class Gates {
        private final CountDownLatch full = new CountDownLatch(CAPACITY * 2);
        private final CountDownLatch firstWave = new CountDownLatch(1);
        private final CountDownLatch longEntered = new CountDownLatch(1);
        private final CountDownLatch longRelease = new CountDownLatch(1);
    }

    private static final class LoadProbe {
        private final AtomicInteger active = new AtomicInteger();
        private final AtomicInteger peak = new AtomicInteger();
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
