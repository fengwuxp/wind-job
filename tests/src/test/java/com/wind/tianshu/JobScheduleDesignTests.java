package com.wind.tianshu;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.support.design.H2JobExecutionDesign;
import com.wind.tianshu.support.design.JobExecutionDesign.ExecutionAssignment;
import com.wind.tianshu.support.design.JobExecutionDesign.HandlerBinding;
import com.wind.tianshu.support.design.JobExecutionDesign.HandlerCapability;
import com.wind.tianshu.support.design.JobExecutionDesign.JobDefinition;
import com.wind.tianshu.support.design.JobExecutionDesign.JobRun;
import com.wind.tianshu.support.design.JobExecutionDesign.JobSpec;
import com.wind.tianshu.support.design.JobExecutionDesign.Sharding;
import com.wind.tianshu.support.design.enums.RecoveryMode;
import com.wind.tianshu.support.design.enums.RunState;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 定时受理与现有执行候选的端到端验证，不代表生产调度器。
 *
 * @author wuxp
 * @since 2026-10-28
 */
@Execution(ExecutionMode.SAME_THREAD)
class JobScheduleDesignTests extends AbstractJdbcTests {

    private static final JobKey JOB = new JobKey("sample", "daily-scan");

    private static final String BUSINESS_DATE = "2026-10-12";

    private static final HandlerCapability CAPABILITY = new HandlerCapability("v1", RecoveryMode.NONE, false);

    private H2JobExecutionDesign scheduler;

    private H2JobExecutionDesign second;

    private JobDefinition definition;

    @BeforeEach
    void prepare() {
        scheduler = new H2JobExecutionDesign(jdbc, transactionManager, mapper, clock);
        second = new H2JobExecutionDesign(jdbc, transactionManager, mapper, clock);
        scheduler.declareHandler(JOB.application(), "scan", CAPABILITY);
        definition = scheduler.createJob(JOB, new JobSpec("scan", BUSINESS_DATE, new Sharding(4, Map.of())));
        scheduler.configureSchedule(JOB, definition.version(), "0 */5 * * * *", ZoneOffset.UTC);
        jdbc.execute("DROP TABLE IF EXISTS schedule_business_row");
        jdbc.execute("CREATE TABLE schedule_business_row (id INTEGER PRIMARY KEY, business_date VARCHAR(10) NOT NULL, processed_count INTEGER NOT NULL)");
        for (int id = 0; id < 8; id++) {
            jdbc.update("INSERT INTO schedule_business_row VALUES (?, ?, 0)", id, BUSINESS_DATE);
        }
        jdbc.update("INSERT INTO schedule_business_row VALUES (8, '2026-10-13', 0)");
    }

    @Test
    void testTwoScannersAcceptOneScheduledRunAndProcessItsShards() throws Exception {
        Instant due = NOW.plus(Duration.ofMinutes(5));
        clock.set(due.plusSeconds(3));
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        List<Optional<JobRun>> results;
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> scanTogether(scheduler, ready, start));
            var other = pool.submit(() -> scanTogether(second, ready, start));
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            results = List.of(first.get(10, TimeUnit.SECONDS), other.get(10, TimeUnit.SECONDS));
        }

        List<JobRun> runs = results.stream().flatMap(Optional::stream).toList();
        assertEquals(1, runs.size());
        JobRun run = runs.getFirst();
        assertEquals(due, run.scheduledAt());
        assertEquals(BUSINESS_DATE, run.snapshot().parameters());
        assertEquals(4, scheduler.shards(run.runId()).size());
        second.updateJob(JOB, definition.version(), new JobSpec("scan", "2026-10-13", new Sharding(2, Map.of())));
        List<ExecutionAssignment> assignments = second.claim(JOB.application(), "worker", Map.of("scan", CAPABILITY), 4);
        assertEquals(Set.of(0, 1, 2, 3), assignments.stream().map(value -> value.context().shardIndex()).collect(Collectors.toSet()));
        for (ExecutionAssignment assignment : assignments) {
            second.execute(assignment, new HandlerBinding<>("scan", CAPABILITY, LocalDate::parse, (date, execution) -> {
                var context = execution.context();
                assertEquals(due, context.scheduledAt());
                jdbc.update("UPDATE schedule_business_row SET processed_count = processed_count + 1 WHERE business_date = ? AND MOD(id, ?) = ?",
                        date.toString(), context.shardCount(), context.shardIndex());
            }));
        }
        assertEquals(8, jdbc.queryForObject("SELECT SUM(processed_count) FROM schedule_business_row", Integer.class));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM schedule_business_row WHERE business_date = ? AND processed_count <> 1",
                Integer.class, BUSINESS_DATE));
        assertEquals(0, jdbc.queryForObject("SELECT processed_count FROM schedule_business_row WHERE id = 8", Integer.class));
        assertEquals(RunState.SUCCEEDED, scheduler.getRun(run.runId()).state());
        assertEquals(BUSINESS_DATE, scheduler.getRun(run.runId()).snapshot().parameters());
        assertEquals(4, scheduler.attempts(run.runId()).size());
        assertEquals(NOW.plus(Duration.ofMinutes(10)), scheduler.nextScheduledAt(JOB));
    }

    @Test
    void testStaleScannerCannotAcceptAfterDefinitionUpdate() {
        JobDefinition updated = second.updateJob(JOB, definition.version(), new JobSpec("scan", "2026-10-13", new Sharding(2, Map.of())));
        second.configureSchedule(JOB, updated.version(), "0 */5 * * * *", ZoneOffset.UTC);
        clock.advance(Duration.ofMinutes(5));

        SchedulerException failure = assertThrows(SchedulerException.class, () -> scheduler.scanDue(JOB, definition.version()));

        assertEquals(SchedulerError.STATE_CONFLICT, failure.getError());
        assertEquals(NOW.plus(Duration.ofMinutes(5)), scheduler.nextScheduledAt(JOB));
        assertEquals(0, recordCount("design_run"));
    }

    @Test
    void testRepeatedScheduleRegistrationDoesNotResetCursor() {
        clock.advance(Duration.ofMinutes(5));
        JobRun first = scheduler.scanDue(JOB, definition.version()).orElseThrow();

        second.configureSchedule(JOB, definition.version(), "0 */5 * * * *", ZoneOffset.UTC);
        SchedulerException conflict = assertThrows(SchedulerException.class,
                () -> second.configureSchedule(JOB, definition.version(), "0 */10 * * * *", ZoneOffset.UTC));

        assertEquals(SchedulerError.REQUEST_CONFLICT, conflict.getError());
        assertEquals(NOW.plus(Duration.ofMinutes(10)), scheduler.nextScheduledAt(JOB));
        assertFalse(second.scanDue(JOB, definition.version()).isPresent());
        assertEquals(1, recordCount("design_run"));
        assertEquals(NOW.plus(Duration.ofMinutes(5)), first.scheduledAt());
    }

    @Test
    void testFailedShardInsertRollsBackCursorAndRun() {
        clock.advance(Duration.ofMinutes(5));
        jdbc.execute("ALTER TABLE simulation_record ADD CONSTRAINT reject_scheduled_shards CHECK (record_kind <> 'design_shard')");
        try {
            assertThrows(RuntimeException.class, () -> scheduler.scanDue(JOB, definition.version()));
            assertEquals(NOW.plus(Duration.ofMinutes(5)), scheduler.nextScheduledAt(JOB));
            assertEquals(0, recordCount("design_run"));
            assertEquals(0, recordCount("design_shard"));
        } finally {
            jdbc.execute("ALTER TABLE simulation_record DROP CONSTRAINT reject_scheduled_shards");
        }

        JobRun run = second.scanDue(JOB, definition.version()).orElseThrow();
        assertEquals(NOW.plus(Duration.ofMinutes(5)), run.scheduledAt());
        assertEquals(4, scheduler.shards(run.runId()).size());
        assertFalse(scheduler.scanDue(JOB, definition.version()).isPresent());
    }

    @Test
    void testUnconfirmedOldExecutionBlocksScheduledAcceptance() {
        scheduler.triggerJob(JOB, "manual", null);
        assertEquals(1, scheduler.claim(JOB.application(), "worker", Map.of("scan", CAPABILITY), 1).size());
        clock.advance(Duration.ofMinutes(5));

        SchedulerException failure = assertThrows(SchedulerException.class, () -> second.scanDue(JOB, definition.version()));

        assertEquals(SchedulerError.STATE_CONFLICT, failure.getError());
        assertEquals(NOW.plus(Duration.ofMinutes(5)), scheduler.nextScheduledAt(JOB));
        assertEquals(1, recordCount("design_run"));
    }

    private Optional<JobRun> scanTogether(H2JobExecutionDesign candidate, CountDownLatch ready, CountDownLatch start) throws InterruptedException {
        ready.countDown();
        if (!start.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("扫描者未同时就绪");
        }
        return candidate.scanDue(JOB, definition.version());
    }

    private int recordCount(String kind) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record WHERE record_kind = ?", Integer.class, kind);
    }
}
