package com.wind.tianshu;

import com.wind.tianshu.support.design.enums.RecoveryMode;
import com.wind.tianshu.support.design.enums.AttemptState;
import com.wind.tianshu.support.design.enums.RunState;
import com.wind.tianshu.support.design.enums.ShardState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.support.design.H2JobExecutionDesign;
import com.wind.tianshu.support.design.JobExecutionDesign.ExecutionAssignment;
import com.wind.tianshu.support.design.JobExecutionDesign.HandlerBinding;
import com.wind.tianshu.support.design.JobExecutionDesign.HandlerCapability;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.support.design.JobExecutionDesign.JobDefinition;
import com.wind.tianshu.support.design.JobExecutionDesign.JobRun;
import com.wind.tianshu.support.design.JobExecutionDesign.JobSpec;
import com.wind.tianshu.support.design.JobExecutionDesign.Sharding;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 用真实 H2 业务数据验证候选 API 的提供者责任，不代表正式 core 或生产 Worker 已实现。
 * 本切片覆盖普通执行、固定分片、数据流、取消和执行事实；自动恢复与 Cron 另行验证。
 *
 * @author wuxp
 * @since 2026-10-28
 */
@Execution(ExecutionMode.SAME_THREAD)
class JobExecutionDesignTests extends AbstractJdbcTests {

    private static final JobKey JOB = new JobKey("sample", "daily-scan");

    private static final LocalDate BUSINESS_DATE = LocalDate.of(2026, 10, 27);

    private static final HandlerCapability CAPABILITY = new HandlerCapability("v1", RecoveryMode.INCLUDING_UNCONFIRMED, true);

    private H2JobExecutionDesign scheduler;

    private H2JobExecutionDesign second;

    @BeforeEach
    void prepareBusinessRows() {
        scheduler = new H2JobExecutionDesign(jdbc, transactionManager, mapper, clock);
        scheduler.declareHandler("sample", "scan", CAPABILITY);
        second = new H2JobExecutionDesign(jdbc, transactionManager, mapper, clock);
        jdbc.execute("DROP TABLE IF EXISTS design_business_row");
        jdbc.execute("CREATE TABLE design_business_row (id INTEGER PRIMARY KEY, business_date VARCHAR(10) NOT NULL, processed_count INTEGER NOT NULL)");
        for (int id = 0; id < 8; id++) {
            jdbc.update("INSERT INTO design_business_row VALUES (?, ?, 0)", id, BUSINESS_DATE.toString());
        }
        jdbc.update("INSERT INTO design_business_row VALUES (8, ?, 0)", BUSINESS_DATE.plusDays(1).toString());
    }

    @Test
    void testSingleBatchCompletesAfterProcessingOneBatch() {
        JobRun run = createRun(new Sharding(1, Map.of()));

        executeAll(WindDataflowJobHandlers.singleBatch(new RowDataflow()));

        assertEquals(2, processedRows());
        assertEquals(RunState.SUCCEEDED, second.getRun(run.runId()).state());
        assertEquals(1, second.attempts(run.runId()).size());
    }

    @Test
    void testStreamingProcessesUntilNoBusinessRowsRemain() {
        JobRun run = createRun(new Sharding(1, Map.of()));

        executeAll(WindDataflowJobHandlers.streaming(new RowDataflow()));

        assertEquals(8, processedRows());
        assertEquals(8, totalWrites());
        assertEquals(RunState.SUCCEEDED, second.getRun(run.runId()).state());
        assertEquals(1, second.attempts(run.runId()).size());
    }

    @Test
    void testOrdinaryHandlerReceivesParametersAndShardScope() {
        scheduler.createJob(JOB, new JobSpec("scan", BUSINESS_DATE.toString(), new Sharding(1, Map.of(0, "tenant-a"))));
        JobRun run = scheduler.triggerJob(JOB, "manual-one", BUSINESS_DATE.plusDays(1).toString());
        List<JobContext> contexts = new ArrayList<>();

        executeAll((date, execution) -> {
            JobContext context = execution.context();
            contexts.add(context);
            jdbc.update("UPDATE design_business_row SET processed_count = processed_count + 1 WHERE business_date = ?", date.toString());
        });

        assertEquals(1, processedRows());
        assertEquals(BUSINESS_DATE.plusDays(1).toString(), run.snapshot().parameters());
        assertEquals("tenant-a", contexts.getFirst().shardParameter());
        assertEquals(0, contexts.getFirst().shardIndex());
        assertEquals(1, contexts.getFirst().shardCount());
        assertEquals(NOW, contexts.getFirst().scheduledAt());
        assertEquals(RunState.SUCCEEDED, second.getRun(run.runId()).state());
    }

    @Test
    void testTwoWorkersProcessFourLogicalShardsWithoutDuplicateRows() throws Exception {
        JobRun run = createRun(new Sharding(4, Map.of()));
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        List<ExecutionAssignment> assignments = new ArrayList<>();
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> claimTogether(scheduler, "worker-a", ready, start));
            var other = pool.submit(() -> claimTogether(second, "worker-b", ready, start));
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            assignments.addAll(first.get(10, TimeUnit.SECONDS));
            assignments.addAll(other.get(10, TimeUnit.SECONDS));
        }

        for (ExecutionAssignment assignment : assignments) {
            executeOn(scheduler, assignment, LocalDate::parse, (date, execution) -> {
                JobContext context = execution.context();
                jdbc.update("UPDATE design_business_row SET processed_count = processed_count + 1 WHERE business_date = ? AND MOD(id, ?) = ?",
                        date.toString(), context.shardCount(), context.shardIndex());
            });
        }

        assertEquals(4, assignments.size());
        assertEquals(Set.of(0, 1, 2, 3), assignments.stream().map(value -> value.context().shardIndex()).collect(Collectors.toSet()));
        assertEquals(8, processedRows());
        assertEquals(8, totalWrites());
        assertEquals(RunState.SUCCEEDED, second.getRun(run.runId()).state());
        assertEquals(4, second.attempts(run.runId()).size());
    }

    @Test
    void testConfigurationChangesDoNotChangeAcceptedShardScope() {
        JobDefinition original = scheduler.createJob(JOB, new JobSpec("scan", BUSINESS_DATE.toString(), new Sharding(4, Map.of(1, "range-b"))));
        JobRun oldRun = scheduler.triggerJob(JOB, "old-run", null);

        second.updateJob(JOB, original.version(), new JobSpec("scan", BUSINESS_DATE.plusDays(1).toString(), new Sharding(8, Map.of())));
        JobRun nextRun = scheduler.triggerJob(JOB, "next-run", null);

        assertEquals(4, second.shards(oldRun.runId()).size());
        assertEquals(8, second.shards(nextRun.runId()).size());
        assertEquals("range-b", second.shards(oldRun.runId()).get(1).shardParameter());
        assertEquals(BUSINESS_DATE.toString(), second.getRun(oldRun.runId()).snapshot().parameters());
        assertEquals(BUSINESS_DATE.plusDays(1).toString(), nextRun.snapshot().parameters());
    }

    @Test
    void testTriggerReplayPreservesSnapshotAndRejectsDifferentParameters() {
        JobRun original = createRun(new Sharding(1, Map.of()));
        JobDefinition definition = scheduler.getJob(JOB);
        scheduler.updateJob(JOB, definition.version(), new JobSpec("scan", "changed-default", new Sharding(2, Map.of())));

        JobRun replay = second.triggerJob(JOB, "run-one", null);
        SchedulerException conflict = assertThrows(SchedulerException.class, () -> second.triggerJob(JOB, "run-one", "different-input"));

        assertEquals(original, replay);
        assertEquals(SchedulerError.REQUEST_CONFLICT, conflict.getError());
        assertEquals(1, second.shards(replay.runId()).size());
    }

    @Test
    void testRestartCannotOverwriteConfigurationAndStaleUpdateIsRejected() {
        JobSpec initial = new JobSpec("scan", BUSINESS_DATE.toString(), new Sharding(1, Map.of()));
        JobDefinition first = scheduler.createJob(JOB, initial);
        JobDefinition updated = second.updateJob(JOB, first.version(), new JobSpec("scan", "managed", initial.sharding()));

        SchedulerException registration = assertThrows(SchedulerException.class, () -> scheduler.createJob(JOB, initial));
        SchedulerException stale = assertThrows(SchedulerException.class, () -> scheduler.updateJob(JOB, first.version(), initial));

        assertEquals(SchedulerError.REQUEST_CONFLICT, registration.getError());
        assertEquals(SchedulerError.STATE_CONFLICT, stale.getError());
        assertEquals(updated, scheduler.getJob(JOB));
    }

    @Test
    void testNoMatchingCapabilityDoesNotAllocateAttempt() {
        JobRun run = createRun(new Sharding(1, Map.of()));

        assertTrue(scheduler.claim("sample", "worker-a", Map.of("other-handler", CAPABILITY), 1).isEmpty());
        assertTrue(second.attempts(run.runId()).isEmpty());
        assertEquals(ShardState.READY, second.shards(run.runId()).getFirst().state());
    }

    @Test
    void testEmptyBatchCompletesWithoutProcessingAnotherBusinessDate() {
        scheduler.createJob(JOB, new JobSpec("scan", BUSINESS_DATE.minusDays(1).toString(), new Sharding(1, Map.of())));
        JobRun run = scheduler.triggerJob(JOB, "empty", null);

        executeAll(WindDataflowJobHandlers.streaming(new RowDataflow()));

        assertEquals(0, processedRows());
        assertEquals(RunState.SUCCEEDED, second.getRun(run.runId()).state());
    }

    @Test
    void testFailureKeepsCommittedBusinessEffectsAndStopsStreaming() {
        JobRun run = createRun(new Sharding(1, Map.of()));
        WindDataflowJobHandler<LocalDate, Integer> handler = new RowDataflow() {
            @Override
            public void process(LocalDate date, List<Integer> batch, WindJobExecution execution) {
                jdbc.update("UPDATE design_business_row SET processed_count = processed_count + 1 WHERE id = ?", batch.getFirst());
                throw new IllegalStateException("部分写入后失败");
            }
        };

        executeAll(WindDataflowJobHandlers.streaming(handler));

        assertEquals(1, processedRows());
        assertEquals(RunState.FAILED, second.getRun(run.runId()).state());
        assertEquals(AttemptState.FAILED, second.attempts(run.runId()).getFirst().state());
        assertEquals("业务执行失败", second.attempts(run.runId()).getFirst().detail());
    }

    @Test
    void testCancellationDuringFetchPreventsProcessingFetchedBatch() {
        JobRun run = createRun(new Sharding(1, Map.of()));
        WindDataflowJobHandler<LocalDate, Integer> handler = new RowDataflow() {
            @Override
            public List<Integer> fetch(LocalDate date, WindJobExecution execution) {
                List<Integer> rows = super.fetch(date, execution);
                second.cancelRun(run.runId());
                return rows;
            }
        };

        executeAll(WindDataflowJobHandlers.streaming(handler));

        assertEquals(0, processedRows());
        assertEquals(RunState.CANCELLED, second.getRun(run.runId()).state());
        assertEquals(AttemptState.CANCELLED, second.attempts(run.runId()).getFirst().state());
    }

    @Test
    void testCancellationAtBatchBoundaryPreservesCompletedBatch() {
        JobRun run = createRun(new Sharding(1, Map.of()));
        WindDataflowJobHandler<LocalDate, Integer> handler = new RowDataflow() {
            @Override
            public void process(LocalDate date, List<Integer> batch, WindJobExecution execution) {
                super.process(date, batch, execution);
                second.cancelRun(run.runId());
            }
        };

        executeAll(WindDataflowJobHandlers.streaming(handler));

        assertEquals(2, processedRows());
        assertEquals(RunState.CANCELLED, second.getRun(run.runId()).state());
    }

    @Test
    void testNormalReturnAfterCancellationKeepsConfirmedSuccess() {
        JobRun run = createRun(new Sharding(1, Map.of()));

        executeAll((date, execution) -> {
            jdbc.update("UPDATE design_business_row SET processed_count = 1 WHERE id = 0");
            second.cancelRun(run.runId());
        });

        assertEquals(1, processedRows());
        assertEquals(RunState.SUCCEEDED, second.getRun(run.runId()).state());
        assertTrue(second.getRun(run.runId()).cancelRequested());
    }

    @Test
    void testCancellationBeforeClaimDoesNotInventAttempt() {
        JobRun run = createRun(new Sharding(4, Map.of()));

        second.cancelRun(run.runId());

        assertTrue(scheduler.claim("sample", "worker-a", Map.of("scan", CAPABILITY), 4).isEmpty());
        assertTrue(second.attempts(run.runId()).isEmpty());
        assertEquals(RunState.CANCELLED, second.getRun(run.runId()).state());
    }

    @Test
    void testNullBatchIsFailureRatherThanEmptySuccess() {
        JobRun run = createRun(new Sharding(1, Map.of()));
        WindDataflowJobHandler<LocalDate, Integer> handler = new RowDataflow() {
            @Override
            public List<Integer> fetch(LocalDate date, WindJobExecution execution) {
                return null;
            }
        };

        executeAll(WindDataflowJobHandlers.streaming(handler));

        assertEquals(0, processedRows());
        assertEquals(RunState.FAILED, second.getRun(run.runId()).state());
    }

    @Test
    void testInvalidParametersFailBeforeBusinessInvocation() {
        scheduler.createJob(JOB, new JobSpec("scan", "invalid-date", new Sharding(1, Map.of())));
        JobRun run = scheduler.triggerJob(JOB, "bad-input", null);

        executeAll((date, execution) -> jdbc.update("UPDATE design_business_row SET processed_count = 1"));

        assertEquals(0, processedRows());
        assertEquals(RunState.FAILED, second.getRun(run.runId()).state());
    }

    @Test
    void testRepeatedExecutionAssignmentCannotRepeatBusinessWork() {
        JobRun run = createRun(new Sharding(1, Map.of()));
        ExecutionAssignment assignment = scheduler.claim("sample", "worker-a", Map.of("scan", CAPABILITY), 1).getFirst();
        WindJobHandler<LocalDate> handler = (date, execution) -> jdbc.update("UPDATE design_business_row SET processed_count = processed_count + 1 WHERE id = 0");
        executeOn(scheduler, assignment, LocalDate::parse, handler);

        SchedulerException repeated = assertThrows(SchedulerException.class, () -> executeOn(second, assignment, LocalDate::parse, handler));

        assertEquals(SchedulerError.EXECUTION_EXPIRED, repeated.getError());
        assertEquals(1, totalWrites());
        assertEquals(1, second.attempts(run.runId()).size());
    }

    @Test
    void testExpiredAssignmentDoesNotInvokeBusinessHandler() {
        JobRun run = createRun(new Sharding(1, Map.of()));
        ExecutionAssignment assignment = scheduler.claim("sample", "worker-a", Map.of("scan", CAPABILITY), 1).getFirst();
        clock.advance(Duration.ofSeconds(30));

        SchedulerException expired = assertThrows(SchedulerException.class,
                () -> executeOn(scheduler, assignment, LocalDate::parse, (date, execution) -> jdbc.update("UPDATE design_business_row SET processed_count = 1")));

        assertEquals(SchedulerError.EXECUTION_EXPIRED, expired.getError());
        assertEquals(0, processedRows());
        assertEquals(RunState.OPEN, second.getRun(run.runId()).state());
    }

    @Test
    void testAdmissionFailureRollsBackWholeRunAndAllowsRequestRetry() {
        scheduler.createJob(JOB, new JobSpec("scan", BUSINESS_DATE.toString(), new Sharding(2, Map.of())));
        jdbc.execute("ALTER TABLE simulation_record ADD CONSTRAINT reject_design_shards CHECK (record_kind <> 'design_shard')");
        try {
            assertThrows(RuntimeException.class, () -> scheduler.triggerJob(JOB, "run-one", null));
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record WHERE record_kind IN ('design_run', 'design_shard', 'design_trigger')", Integer.class));
        } finally {
            jdbc.execute("ALTER TABLE simulation_record DROP CONSTRAINT reject_design_shards");
        }

        JobRun run = second.triggerJob(JOB, "run-one", null);

        assertNotNull(run);
        assertEquals(2, scheduler.shards(run.runId()).size());
    }

    @Test
    void testShardingRejectsInvalidScopeAndFreezesParameters() {
        Map<Integer, String> parameters = new HashMap<>();
        parameters.put(1, "original");
        Sharding sharding = new Sharding(2, parameters);
        parameters.put(1, "changed");

        assertEquals("original", sharding.parameters().get(1));
        assertThrows(IllegalArgumentException.class, () -> new Sharding(0, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> new Sharding(2, Map.of(2, "outside")));
        assertFalse(sharding.parameters().containsKey(0));
    }

    private <P> void executeOn(H2JobExecutionDesign owner, ExecutionAssignment assignment, Function<String, P> decoder, WindJobHandler<P> handler) {
        owner.execute(assignment, new HandlerBinding<>(assignment.handlerKey(), CAPABILITY, decoder, handler));
    }

    private JobRun createRun(Sharding sharding) {
        scheduler.createJob(JOB, new JobSpec("scan", BUSINESS_DATE.toString(), sharding));
        return scheduler.triggerJob(JOB, "run-one", null);
    }

    private void executeAll(WindJobHandler<LocalDate> handler) {
        for (ExecutionAssignment assignment : scheduler.claim("sample", "worker-a", Map.of("scan", CAPABILITY), 16)) {
            executeOn(scheduler, assignment, LocalDate::parse, handler);
        }
    }

    private List<ExecutionAssignment> claimTogether(H2JobExecutionDesign candidate, String worker, CountDownLatch ready, CountDownLatch start) throws InterruptedException {
        ready.countDown();
        if (!start.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("并发领取未能开始");
        }
        return candidate.claim("sample", worker, Map.of("scan", CAPABILITY), 2);
    }

    private int processedRows() {
        return jdbc.queryForObject("SELECT COUNT(*) FROM design_business_row WHERE processed_count > 0", Integer.class);
    }

    private int totalWrites() {
        return jdbc.queryForObject("SELECT SUM(processed_count) FROM design_business_row", Integer.class);
    }

    private class RowDataflow implements WindDataflowJobHandler<LocalDate, Integer> {

        @Override
        public List<Integer> fetch(LocalDate date, WindJobExecution execution) {
            JobContext context = execution.context();
            return jdbc.queryForList("SELECT id FROM design_business_row WHERE business_date = ? AND processed_count = 0 AND MOD(id, ?) = ? ORDER BY id LIMIT 2",
                    Integer.class, date.toString(), context.shardCount(), context.shardIndex());
        }

        @Override
        public void process(LocalDate date, List<Integer> batch, WindJobExecution execution) {
            for (int id : batch) {
                jdbc.update("UPDATE design_business_row SET processed_count = processed_count + 1 WHERE id = ?", id);
            }
        }
    }
}
