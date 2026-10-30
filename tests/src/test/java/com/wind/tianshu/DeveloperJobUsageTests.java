package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.WindJobServer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.LocalDate;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * 可编译的业务接入示例：正式 Client/Server 承担领取、执行、续租与回报，业务只处理自己的数据。
 * 调度存储使用测试 H2，通信为进程内调用；不代表生产网络、Spring 自动装配或定时计划已经可用。
 *
 * @author wuxp
 * @since 2026-10-30
 */
class DeveloperJobUsageTests extends AbstractJdbcTests {

    private static final String APPLICATION = "warehouse";

    private static final String BUSINESS_DATE = "2026-10-28";

    private static final String OTHER_DATE = "2026-10-29";

    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(10);

    @BeforeEach
    void prepareBusinessRecords() {
        jdbc.execute("DROP TABLE IF EXISTS developer_job_record");
        jdbc.execute("CREATE TABLE developer_job_record (id INTEGER PRIMARY KEY, business_date VARCHAR(10) NOT NULL, processed_count INTEGER NOT NULL)");
        for (int id = 0; id < 8; id++) {
            jdbc.update("INSERT INTO developer_job_record VALUES (?, ?, 0)", id, BUSINESS_DATE);
        }
        jdbc.update("INSERT INTO developer_job_record VALUES (?, ?, 0)", 8, OTHER_DATE);
    }

    /** 普通任务解码本次业务日期；重复触发返回同一运行，不再次处理已完成业务。 */
    @Test
    void testOrdinaryJobUsesTypedInputAndReplaysAcceptedTrigger() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(30));
        WindJobScheduler scheduler = server;
        HandlerCapability capability = new HandlerCapability("daily-scan-v1", RecoveryMode.NONE);
        WindJobHandler<LocalDate> handler = (date, execution) -> {
            execution.checkActive();
            jdbc.update("UPDATE developer_job_record SET processed_count = processed_count + 1 WHERE business_date = ?", date.toString());
        };
        HandlerBinding<LocalDate> binding = new HandlerBinding<>("daily-scan", capability, LocalDate::parse, handler);
        WindJobWorker worker = worker(server, "ordinary-worker", binding);
        JobKey key = new JobKey(APPLICATION, "daily-scan");

        try {
            server.startReconciliation(Duration.ofMillis(25), 10);
            worker.start();
            scheduler.createJob(key, binding.handlerKey(), OTHER_DATE, noRecovery(), JobDefinitionState.ENABLED);

            JobRun accepted = scheduler.triggerJob(key, "manual-2026-10-28", BUSINESS_DATE);
            JobRun completed = awaitCompletedRun(scheduler, accepted.runId());
            JobRun replayed = scheduler.triggerJob(key, "manual-2026-10-28", BUSINESS_DATE);

            assertEquals(JobRunState.SUCCEEDED, completed.state());
            assertEquals(BUSINESS_DATE, completed.parameters());
            assertEquals(accepted.runId(), replayed.runId());
            assertEquals(1, scheduler.queryRuns(key, null, 10).size());
            List<JobWorkItem> shards = scheduler.queryWorkItems(completed.runId(), null, 10);
            assertEquals(1, shards.size());
            assertEquals(1, shards.getFirst().shard().count());
            assertEquals(List.of(ExecutionAttemptState.SUCCEEDED), attemptStates(scheduler, shards.getFirst()));
            assertProcessedCounts(List.of(1, 1, 1, 1, 1, 1, 1, 1, 0));
        } finally {
            shutdown(server, worker);
        }
    }

    /** 四个逻辑片由两个实例处理；指定片在写业务数据前失败一次，恢复不重跑成功片。 */
    @Test
    void testFourShardsOnTwoWorkersRetryOnlyFailedShard() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(30));
        WindJobScheduler scheduler = server;
        HandlerCapability capability = new HandlerCapability("sharded-scan-v1", RecoveryMode.AFTER_FAILURE);
        CountDownLatch bothWorkersEntered = new CountDownLatch(2);
        CountDownLatch allowProcessing = new CountDownLatch(1);
        WindJobHandler<LocalDate> handler = (date, execution) -> {
            var context = execution.context();
            if (context.attemptNumber() == 1) {
                bothWorkersEntered.countDown();
                if (!allowProcessing.await(WAIT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                    throw new IllegalStateException("测试未放行业务处理");
                }
            }
            if (context.shardIndex() == 1 && context.attemptNumber() == 1) {
                throw new IllegalStateException("模拟业务写入前的临时失败");
            }
            execution.checkActive();
            jdbc.update("UPDATE developer_job_record SET processed_count = processed_count + 1 WHERE business_date = ? AND MOD(id, ?) = ?",
                    date.toString(), context.shardCount(), context.shardIndex());
        };
        HandlerBinding<LocalDate> binding = new HandlerBinding<>("sharded-scan", capability, LocalDate::parse, handler);
        WindJobWorker first = worker(server, "shard-worker-a", binding);
        WindJobWorker second = worker(server, "shard-worker-b", binding);
        JobKey key = new JobKey(APPLICATION, "sharded-scan");
        ExecutionPolicy policy = new ExecutionPolicy(2, RecoveryMode.AFTER_FAILURE, Duration.ZERO, Duration.ofMinutes(1), null);

        try {
            server.startReconciliation(Duration.ofMillis(25), 10);
            first.start();
            second.start();
            scheduler.createJob(key, binding.handlerKey(), BUSINESS_DATE, policy, JobDefinitionState.ENABLED, new Sharding(4, Map.of()));
            JobRun accepted = scheduler.triggerJob(key, "sharded-2026-10-28", null);

            assertTrue(bothWorkersEntered.await(WAIT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS), "两个容量为 1 的 Worker 都应获得分片");
            allowProcessing.countDown();
            JobRun completed = awaitCompletedRun(scheduler, accepted.runId());

            assertEquals(JobRunState.SUCCEEDED, completed.state());
            List<JobWorkItem> shards = scheduler.queryWorkItems(completed.runId(), null, 10);
            assertEquals(4, shards.size());
            Set<String> workers = new HashSet<>();
            Set<Integer> shardIndexes = new HashSet<>();
            for (JobWorkItem shard : shards) {
                assertNotNull(shard.shard());
                assertEquals(4, shard.shard().count());
                shardIndexes.add(shard.shard().index());
                assertEquals(JobWorkItemState.SUCCEEDED, shard.state());
                assertFalse(shard.unresolvedExecution());
                assertEquals(BUSINESS_DATE, shard.parameters());
                List<ExecutionAttempt> attempts = scheduler.queryAttempts(shard.workItemId(), 0, 10);
                attempts.forEach(attempt -> workers.add(attempt.workerId()));
                List<ExecutionAttemptState> states = attempts.stream().map(ExecutionAttempt::state).toList();
                List<Integer> numbers = attempts.stream().map(ExecutionAttempt::attemptNumber).toList();
                if (shard.shard().index() == 1) {
                    assertEquals(List.of(ExecutionAttemptState.FAILED, ExecutionAttemptState.SUCCEEDED), states);
                    assertEquals(List.of(1, 2), numbers);
                } else {
                    assertEquals(List.of(ExecutionAttemptState.SUCCEEDED), states);
                    assertEquals(List.of(1), numbers);
                }
            }
            assertEquals(Set.of(0, 1, 2, 3), shardIndexes);
            assertEquals(Set.of("shard-worker-a", "shard-worker-b"), workers);
            assertEquals(1, scheduler.queryRuns(key, null, 10).size());
            assertProcessedCounts(List.of(1, 1, 1, 1, 1, 1, 1, 1, 0));
        } finally {
            allowProcessing.countDown();
            shutdown(server, first, second);
        }
    }

    /** 单批任务只处理两条；本轮成功不表示业务数据已全部处理。 */
    @Test
    void testSingleBatchLeavesRemainingBusinessRecordsForAnotherRun() throws Exception {
        WindJobHandler<LocalDate> handler = WindDataflowJobHandlers.singleBatch(pendingRecords());
        runDataflowJob("single-batch", handler);

        assertProcessedCounts(List.of(1, 1, 0, 0, 0, 0, 0, 0, 0));
    }

    /** 循环数据流反复取两条并提交业务结果，到空批时结束；不触及另一业务日期。 */
    @Test
    void testStreamingProcessesPendingBusinessRecordsUntilEmpty() throws Exception {
        WindJobHandler<LocalDate> handler = WindDataflowJobHandlers.streaming(pendingRecords());
        runDataflowJob("streaming", handler);

        assertProcessedCounts(List.of(1, 1, 1, 1, 1, 1, 1, 1, 0));
    }

    private void runDataflowJob(String name, WindJobHandler<LocalDate> handler) throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(30));
        WindJobScheduler scheduler = server;
        HandlerCapability capability = new HandlerCapability(name + "-v1", RecoveryMode.NONE);
        HandlerBinding<LocalDate> binding = new HandlerBinding<>(name, capability, LocalDate::parse, handler);
        WindJobWorker worker = worker(server, name + "-worker", binding);
        JobKey key = new JobKey(APPLICATION, name);

        try {
            server.startReconciliation(Duration.ofMillis(25), 10);
            worker.start();
            scheduler.createJob(key, name, BUSINESS_DATE, noRecovery(), JobDefinitionState.ENABLED);
            JobRun accepted = scheduler.triggerJob(key, name + "-2026-10-28", null);
            JobRun completed = awaitCompletedRun(scheduler, accepted.runId());

            assertEquals(JobRunState.SUCCEEDED, completed.state());
            List<JobWorkItem> shards = scheduler.queryWorkItems(completed.runId(), null, 10);
            assertEquals(1, shards.size());
            assertEquals(List.of(ExecutionAttemptState.SUCCEEDED), attemptStates(scheduler, shards.getFirst()));
        } finally {
            shutdown(server, worker);
        }
    }

    /** 按业务已提交标记重新取数；框架不保存本例的逐条进度，也不提供批次事务。 */
    private WindDataflowJobHandler<LocalDate, Integer> pendingRecords() {
        return new WindDataflowJobHandler<>() {
            @Override
            public List<Integer> fetch(LocalDate date, WindJobExecution execution) {
                return jdbc.queryForList("SELECT id FROM developer_job_record WHERE business_date = ? AND processed_count = 0 ORDER BY id LIMIT 2",
                        Integer.class, date.toString());
            }

            @Override
            public void process(LocalDate date, List<Integer> batch, WindJobExecution execution) {
                for (Integer id : batch) {
                    execution.checkActive();
                    jdbc.update("UPDATE developer_job_record SET processed_count = processed_count + 1 WHERE id = ? AND business_date = ? AND processed_count = 0",
                            id, date.toString());
                }
            }
        };
    }

    /** 此处轮询参数服务于快速测试，不是生产默认值。每个 Worker 容量为 1。 */
    private WindJobWorker worker(WindJobServer server, String workerId, HandlerBinding<?> binding) {
        return new WindJobWorker(server, APPLICATION, workerId, List.of(binding), 1,
                Duration.ofMillis(25), Duration.ofSeconds(5), Duration.ofMillis(100));
    }

    private ExecutionPolicy noRecovery() {
        return new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null);
    }

    /** 只观察公开运行事实；有限轮询等待回报完成，不推测线程执行时序。 */
    private JobRun awaitCompletedRun(WindJobScheduler scheduler, String runId) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            JobRun run = scheduler.findRun(runId);
            assertNotNull(run);
            if (run.state() != JobRunState.OPEN) {
                return run;
            }
            TimeUnit.MILLISECONDS.sleep(10);
        }
        return fail("运行未在期限内结束：" + runId);
    }

    private List<ExecutionAttemptState> attemptStates(WindJobScheduler scheduler, JobWorkItem shard) {
        return scheduler.queryAttempts(shard.workItemId(), 0, 10).stream().map(ExecutionAttempt::state).toList();
    }

    private void assertProcessedCounts(List<Integer> expected) {
        List<Integer> actual = jdbc.queryForList("SELECT processed_count FROM developer_job_record ORDER BY id", Integer.class);
        assertEquals(expected, actual, "逐条核对本次业务范围，包含不得处理的另一日期记录");
    }

    private void shutdown(WindJobServer server, WindJobWorker... workers) throws InterruptedException {
        for (WindJobWorker worker : workers) {
            worker.shutdown(Duration.ofSeconds(1));
        }
        server.shutdownReconciliation();
        boolean workersTerminated = true;
        for (WindJobWorker worker : workers) {
            if (!worker.awaitTermination(WAIT_TIMEOUT)) {
                workersTerminated = false;
            }
        }
        boolean serverTerminated = server.awaitReconciliationTermination(WAIT_TIMEOUT);
        assertTrue(workersTerminated, "Worker 应完成安全退出");
        assertTrue(serverTerminated, "Server 恢复扫描应退出");
    }
}
