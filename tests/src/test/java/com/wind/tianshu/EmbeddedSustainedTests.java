package com.wind.tianshu;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 正式文件 Store 的有界连续运行观察；通过公开调度入口形成历史，不改引擎参数或绕过同步确认。
 * 每段请求耗时只代表本机串行调用，不包含 HTTP、真实业务时长或生产并发；文件占用不线性外推容量。
 *
 * @author wuxp
 * @since 2026-11-03
 */
class EmbeddedSustainedTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final JobKey KEY = new JobKey("billing", "sustained-history");
    private static final HandlerCapability CAPABILITY = new HandlerCapability("sustained-v1", RecoveryMode.NONE);
    private static final String HANDLER = "history";
    private static final String WORKER = "sample-worker";
    private static final int STAGES = 3;
    private static final int RUNS_PER_STAGE = 128;
    private static final int TOTAL_RUNS = STAGES * RUNS_PER_STAGE;
    private static final Duration IDLE = Duration.ofSeconds(10);
    private static final Duration LEASE = Duration.ofSeconds(30);

    @TempDir
    Path directory;

    /**
     * 连续执行两段后空闲十秒，再追加第三段；每段历史完整，空闲与重开不能刷新或丢失已确认事实。
     * 耗时分位和文件大小仅记录观察值，90秒是防挂起预算，不是吞吐或响应时间验收线。
     */
    @Test
    @Timeout(90)
    void testSustainedHistoryPreservesFactsThroughIdleAndReopen() throws Exception {
        long started = System.nanoTime();
        Path database = directory.resolve("scheduler");
        Path databaseFile = database.resolve("scheduler.mv.db");
        List<JobRun> completed = new ArrayList<>();
        List<ReceiptSample> receipts = new ArrayList<>();
        long peakSampledBytes;
        try (EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(database, MAPPER, new SpringCronScheduleCalculator())) {
            WindJobServer scheduler = scheduler(store);
            scheduler.declareHandler(KEY.application(), HANDLER, CAPABILITY);
            scheduler.createJob(KEY, HANDLER, "bounded-sample", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                    Duration.ofMinutes(2), null), JobDefinitionState.ENABLED);
            peakSampledBytes = recordSize(databaseFile, "opened", 0, started);
            for (int stage = 1; stage <= STAGES; stage++) {
                StageMeasurements measurements = new StageMeasurements();
                long stageStarted = System.nanoTime();
                for (int offset = 0; offset < RUNS_PER_STAGE; offset++) {
                    int sequence = (stage - 1) * RUNS_PER_STAGE + offset;
                    ReceiptSample sample = executeCompletedRun(scheduler, sequence, measurements, completed);
                    if (offset == 0) {
                        receipts.add(sample);
                    }
                }
                assertHistory(scheduler, completed, measurements);
                measurements.print(stage, completed.size(), stageStarted);
                peakSampledBytes = Math.max(peakSampledBytes, recordSize(databaseFile, "stage-" + stage, completed.size(), started));
                if (stage == 2) {
                    peakSampledBytes = Math.max(peakSampledBytes, recordSize(databaseFile, "before-idle", completed.size(), started));
                    TimeUnit.NANOSECONDS.sleep(IDLE.toNanos());
                    peakSampledBytes = Math.max(peakSampledBytes, recordSize(databaseFile, "after-idle-before-query", completed.size(), started));
                    assertHistory(scheduler, completed);
                    peakSampledBytes = Math.max(peakSampledBytes, recordSize(databaseFile, "after-idle-query", completed.size(), started));
                }
            }
            assertEquals(TOTAL_RUNS, completed.size());
            assertTrue(store.queryOpenRuns(null, 1).isEmpty());
            peakSampledBytes = Math.max(peakSampledBytes, recordSize(databaseFile, "before-close", completed.size(), started));
        }

        long closedBytes = recordSize(databaseFile, "closed", completed.size(), started);
        try (EmbeddedSchedulerStore store = EmbeddedSchedulerStore.open(database, MAPPER, new SpringCronScheduleCalculator())) {
            WindJobServer scheduler = scheduler(store);
            assertHistory(scheduler, completed);
            for (ReceiptSample receipt : receipts) {
                JobRun replayed = scheduler.triggerJob(KEY, receipt.requestId(), null);
                JobRun finished = completed.stream().filter(run -> run.runId().equals(receipt.accepted().runId())).findFirst().orElseThrow();
                assertEquals(finished, replayed, "原触发重放返回同一运行的当前事实，不恢复受理时的 OPEN 状态");
                assertEquals(JobRunState.SUCCEEDED, replayed.state());
                assertEquals(receipt.accepted().runId(), replayed.runId());
                assertEquals(receipt.accepted().definitionVersion(), replayed.definitionVersion());
                assertEquals(receipt.accepted().parameters(), replayed.parameters());
                assertEquals(receipt.accepted().scheduledAt(), replayed.scheduledAt());
                assertEquals(receipt.accepted().acceptedAt(), replayed.acceptedAt());
                scheduler.report(receipt.report());
                var attempts = scheduler.queryAttempts(receipt.workItemId(), 0, 10);
                assertEquals(1, attempts.size(), "原回报重放不得增加执行尝试");
                assertEquals(receipt.report().attemptId(), attempts.getFirst().attemptId());
                assertEquals(ExecutionAttemptState.SUCCEEDED, attempts.getFirst().state());
            }
            assertHistory(scheduler, completed);
            assertTrue(store.queryOpenRuns(null, 1).isEmpty());
        }
        System.out.println("TIANSHU_SUSTAINED_SUMMARY stages=" + STAGES + " runsPerStage=" + RUNS_PER_STAGE + " totalRuns=" + completed.size()
                + " idleSeconds=" + IDLE.toSeconds() + " elapsedMillis=" + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)
                + " peakSampledFileBytes=" + peakSampledBytes + " closedFileBytes=" + closedBytes
                + " reopenedClosedFileBytes=" + Files.size(databaseFile));
    }

    /** 回报代表样本空操作已完成，工作与运行的后继由正式 Server/Store 计算。 */
    private static ReceiptSample executeCompletedRun(WindJobServer scheduler, int sequence, StageMeasurements measurements,
                                                     List<JobRun> completed) {
        String requestId = "trigger-" + sequence;
        JobRun accepted = measurements.measure("trigger", () -> scheduler.triggerJob(KEY, requestId, null));
        ClaimWorkRequest claim = new ClaimWorkRequest(KEY.application(), WORKER, "claim-" + sequence,
                Map.of(HANDLER, CAPABILITY), 1, true);
        var assignments = measurements.measure("claim", () -> scheduler.claimShards(claim));
        assertEquals(1, assignments.size());
        var assignment = assignments.getFirst();
        assertEquals(accepted.runId(), assignment.context().runId());
        measurements.measure("start", () -> scheduler.startAttempt(assignment.context().attemptId(), WORKER, "start-" + sequence));
        ReportExecutionRequest report = new ReportExecutionRequest(assignment.context().attemptId(), WORKER,
                ExecutionOutcome.SUCCEEDED, "空操作样本已完成");
        measurements.measure("report-and-close", () -> {
            scheduler.report(report);
            return null;
        });
        JobRun finished = measurements.measure("find-run", () -> scheduler.findRun(accepted.runId()));
        assertEquals(JobRunState.SUCCEEDED, finished.state());
        assertEquals("bounded-sample", finished.parameters());
        completed.add(finished);
        return new ReceiptSample(requestId, accepted, assignment.context().shardRunId(), report);
    }

    private static void assertHistory(WindJobServer scheduler, List<JobRun> expected) {
        assertHistory(scheduler, expected, new StageMeasurements());
    }

    private static void assertHistory(WindJobServer scheduler, List<JobRun> expected, StageMeasurements measurements) {
        List<JobRun> actual = new ArrayList<>();
        String cursor = null;
        while (true) {
            String afterRunId = cursor;
            List<JobRun> page = measurements.measure("history-page", () -> scheduler.queryRuns(KEY, afterRunId, 37));
            assertTrue(page.size() <= 37);
            if (page.isEmpty()) {
                break;
            }
            actual.addAll(page);
            assertTrue(actual.size() <= expected.size(), "历史查询不得重复页或增加运行");
            cursor = page.getLast().runId();
        }
        assertEquals(expected.stream().sorted(Comparator.comparing(JobRun::runId)).toList(), actual);
        assertEquals(expected.size(), actual.stream().map(JobRun::runId).distinct().count());
    }

    private static long recordSize(Path databaseFile, String phase, int runs, long started) throws IOException {
        long bytes = Files.size(databaseFile);
        System.out.println("TIANSHU_SUSTAINED_FILE phase=" + phase + " runs=" + runs + " bytes=" + bytes
                + " elapsedMillis=" + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
        return bytes;
    }

    private static WindJobServer scheduler(EmbeddedSchedulerStore store) {
        return new WindJobServer(store, Clock.systemDefaultZone(), LEASE);
    }

    private record ReceiptSample(String requestId, JobRun accepted, String workItemId, ReportExecutionRequest report) {
    }

    /** 测量公开调用从进入至返回的总耗时；不采集私有方法或单独 SQL，异常直接传播。 */
    private static final class StageMeasurements {
        private final Map<String, List<Long>> nanosByOperation = new LinkedHashMap<>();

        private <T> T measure(String operation, Supplier<T> action) {
            long start = System.nanoTime();
            T result = action.get();
            nanosByOperation.computeIfAbsent(operation, ignored -> new ArrayList<>()).add(System.nanoTime() - start);
            return result;
        }

        private void print(int stage, int totalRuns, long started) {
            System.out.println("TIANSHU_SUSTAINED_STAGE stage=" + stage + " runs=" + totalRuns
                    + " elapsedMillis=" + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
            nanosByOperation.forEach((operation, values) -> {
                List<Long> ordered = values.stream().sorted().toList();
                System.out.println("TIANSHU_SUSTAINED_LATENCY stage=" + stage + " operation=" + operation + " count=" + ordered.size()
                        + " p50Micros=" + percentileMicros(ordered, 50) + " p95Micros=" + percentileMicros(ordered, 95)
                        + " maxMicros=" + TimeUnit.NANOSECONDS.toMicros(ordered.getLast()));
            });
        }

        private static long percentileMicros(List<Long> ordered, int percentile) {
            int rank = (ordered.size() * percentile + 99) / 100;
            return TimeUnit.NANOSECONDS.toMicros(ordered.get(rank - 1));
        }
    }
}
