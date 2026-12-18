package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.spi.SchedulerClient;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * 回报窗口的业务验收：业务已完成后有界等待，未知不改写，退出必须包含实际通信资源。
 * H2 时间可控，Client 的等待使用真实单调时间；不证明生产时钟校准。
 *
 * @author wuxp
 * @since 2026-10-30
 */
class WindJobWorkerReportingTests extends AbstractJdbcTests {

    private static final HandlerCapability CAPABILITY = new HandlerCapability("report-window-v1", RecoveryMode.NONE);

    private static final Duration SHORT_ATTEMPT = Duration.ofMillis(800);

    private WindJobServer server;

    @BeforeEach
    void prepare() {
        server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        server.declareHandler("billing", "report-window", CAPABILITY);
        jdbc.execute("DROP TABLE IF EXISTS report_business_result");
        jdbc.execute("CREATE TABLE report_business_result (name VARCHAR(20) PRIMARY KEY, processed_count INTEGER NOT NULL)");
        jdbc.update("INSERT INTO report_business_result VALUES ('first', 0), ('second', 0)");
    }

    /** 首次回报未送达，空闲轮询间隔长于尝试期限时仍应在期限内重发原结果，不能重新执行业务。 */
    @Test
    void testReportRecoversWithinAttemptDeadlineWithLongPollInterval() throws Exception {
        JobRun run = trigger("first", Duration.ofSeconds(5));
        CountDownLatch reported = new CountDownLatch(1);
        List<ReportExecutionRequest> reports = new CopyOnWriteArrayList<>();
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            ReportExecutionRequest request = invocation.getArgument(0);
            reports.add(request);
            if (reports.size() == 1) {
                throw unavailable();
            }
            server.report(request);
            reported.countDown();
            return null;
        }).when(client).report(any());
        HandlerBinding<String> binding = new HandlerBinding<>("report-window", CAPABILITY, value -> value, this::completeBusiness);
        WindJobWorker worker = new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofSeconds(30), Duration.ofSeconds(1), Duration.ofMillis(10));
        try {
            worker.start();
            assertTrue(reported.await(5, TimeUnit.SECONDS), "回报恢复不能等待下一轮空闲领取");
            assertEquals(reports.getFirst(), reports.getLast(), "重发必须保持原尝试身份和结果");
            assertEquals(List.of(1, 0), businessCounts());
            assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
        } finally {
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    /** 回报持续失败，原业务只执行一次；到期后能处理另一任务，原结果由 Server 保留待核实。 */
    @Test
    void testUnavailableReportsReleaseCapacityAtAttemptDeadline() throws Exception {
        JobRun first = trigger("first", SHORT_ATTEMPT);
        CountDownLatch attempted = new CountDownLatch(1);
        CountDownLatch secondReported = new CountDownLatch(1);
        List<ReportExecutionRequest> reports = new CopyOnWriteArrayList<>();
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            ReportExecutionRequest request = invocation.getArgument(0);
            if (belongsTo(request, first)) {
                reports.add(request);
                attempted.countDown();
                throw unavailable();
            }
            server.report(request);
            secondReported.countDown();
            return null;
        }).when(client).report(any());
        WindJobWorker worker = worker(client, this::completeBusiness);
        try {
            worker.start();
            assertTrue(attempted.await(5, TimeUnit.SECONDS));
            JobRun second = trigger("second", Duration.ofSeconds(10));
            assertTrue(secondReported.await(3, TimeUnit.SECONDS), "原回报到期后必须释放已完成业务的容量");
            assertEquals(JobRunState.SUCCEEDED, server.findRun(second.runId()).state());
            assertEquals(List.of(1, 1), businessCounts());
            for (ReportExecutionRequest report : reports) {
                assertEquals(reports.getFirst(), report, "回报重试保持原内容与身份");
            }
            assertEquals(JobRunState.OPEN, server.findRun(first.runId()).state());
            clock.advance(SHORT_ATTEMPT);
            server.reconcileOpenRuns(null, 10);
            var shard = server.queryWorkItems(first.runId(), null, 1).getFirst();
            assertEquals(JobWorkItemState.UNKNOWN, shard.state());
            assertTrue(shard.unresolvedExecution());
            assertEquals(1, server.queryAttempts(shard.workItemId(), 0, 10).size());
        } finally {
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    /** 单次回报一直不返回，也受整个尝试窗口限制；取消等待后其它任务能执行。 */
    @Test
    void testBlockingReportIsInterruptedAtAttemptDeadline() throws Exception {
        JobRun first = trigger("first", SHORT_ATTEMPT);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        CountDownLatch secondReported = new CountDownLatch(1);
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            ReportExecutionRequest request = invocation.getArgument(0);
            if (belongsTo(request, first)) {
                entered.countDown();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException stopped) {
                    interrupted.countDown();
                    Thread.currentThread().interrupt();
                }
                throw unavailable();
            }
            server.report(request);
            secondReported.countDown();
            return null;
        }).when(client).report(any());
        WindJobWorker worker = worker(client, this::completeBusiness);
        try {
            worker.start();
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            trigger("second", Duration.ofSeconds(10));
            assertTrue(interrupted.await(3, TimeUnit.SECONDS), "最后一次网络等待也必须有界");
            assertTrue(secondReported.await(3, TimeUnit.SECONDS));
            assertEquals(List.of(1, 1), businessCounts());
            assertEquals(JobRunState.OPEN, server.findRun(first.runId()).state());
        } finally {
            release.countDown();
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    /** 关闭收紧已经发出的回报等待；本地退出后未接受的结果仍由失效恢复处理。 */
    @Test
    void testShutdownShortensInFlightReportWait() throws Exception {
        JobRun run = trigger("first", Duration.ofSeconds(20));
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            entered.countDown();
            try {
                release.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException stopped) {
                interrupted.countDown();
                Thread.currentThread().interrupt();
            }
            throw unavailable();
        }).when(client).report(any());
        WindJobWorker worker = worker(client, this::completeBusiness);
        try {
            worker.start();
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            worker.shutdown(Duration.ofMillis(150));
            assertTrue(worker.awaitTermination(Duration.ofSeconds(2)), "关闭宽限必须约束在途回报");
            assertTrue(interrupted.await(1, TimeUnit.SECONDS));
            assertEquals(List.of(1, 0), businessCounts());
            assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
            clock.advance(Duration.ofSeconds(10));
            server.reconcileOpenRuns(null, 10);
            assertEquals(JobWorkItemState.UNKNOWN, server.queryWorkItems(run.runId(), null, 1).getFirst().state());
        } finally {
            release.countDown();
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    /** 外部调用忽略中断时不伪称整个 Worker 已退出；迟到提交仍保留真实成功。 */
    @Test
    void testLateCommitIsPreservedAndUncooperativeCallPreventsTermination() throws Exception {
        JobRun run = trigger("first", Duration.ofSeconds(20));
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        AtomicInteger reports = new AtomicInteger();
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            reports.incrementAndGet();
            entered.countDown();
            long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            boolean finished = false;
            while (!finished && System.nanoTime() < until) {
                try {
                    finished = release.await(100, TimeUnit.MILLISECONDS);
                } catch (InterruptedException ignored) {
                    interrupted.countDown();
                }
            }
            server.report(invocation.getArgument(0));
            return null;
        }).when(client).report(any());
        WindJobWorker worker = worker(client, this::completeBusiness);
        try {
            worker.start();
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            worker.shutdown(Duration.ofMillis(150));
            assertTrue(interrupted.await(2, TimeUnit.SECONDS));
            assertFalse(worker.awaitTermination(Duration.ofMillis(100)), "仍在运行的通信调用必须计入退出等待");
            assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
            release.countDown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
            assertEquals(1, reports.get());
            assertEquals(List.of(1, 0), businessCounts());
            assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
            var shard = server.queryWorkItems(run.runId(), null, 1).getFirst();
            assertEquals(ExecutionAttemptState.SUCCEEDED, server.queryAttempts(shard.workItemId(), 0, 10).getFirst().state());
        } finally {
            release.countDown();
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    /** 不响应中断的旧调用继续占通信容量；新业务可以执行，回报等待真实容量释放。 */
    @Test
    void testUncooperativeReportKeepsItsCommunicationCapacityUntilExit() throws Exception {
        JobRun first = trigger("first", SHORT_ATTEMPT);
        CountDownLatch firstReport = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch secondBusiness = new CountDownLatch(1);
        CountDownLatch secondReport = new CountDownLatch(1);
        CountDownLatch secondReported = new CountDownLatch(1);
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger peakInFlight = new AtomicInteger();
        AtomicInteger secondReports = new AtomicInteger();
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            ReportExecutionRequest request = invocation.getArgument(0);
            int calls = inFlight.incrementAndGet();
            peakInFlight.accumulateAndGet(calls, Math::max);
            try {
                if (belongsTo(request, first)) {
                    firstReport.countDown();
                    long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                    boolean released = false;
                    while (!released && System.nanoTime() < until) {
                        try {
                            released = releaseFirst.await(100, TimeUnit.MILLISECONDS);
                        } catch (InterruptedException ignored) {
                            // 模拟无法立即停止的外部调用，不把 Future 取消当作调用退出。
                        }
                    }
                    throw unavailable();
                }
                secondReports.incrementAndGet();
                secondReport.countDown();
                server.report(request);
                secondReported.countDown();
                return null;
            } finally {
                inFlight.decrementAndGet();
            }
        }).when(client).report(any());
        WindJobWorker worker = worker(client, (parameters, execution) -> {
            completeBusiness(parameters, execution);
            if ("second".equals(parameters)) {
                secondBusiness.countDown();
            }
        });
        try {
            worker.start();
            assertTrue(firstReport.await(5, TimeUnit.SECONDS));
            JobRun second = trigger("second", Duration.ofSeconds(10));
            assertTrue(secondBusiness.await(3, TimeUnit.SECONDS));
            assertFalse(secondReport.await(150, TimeUnit.MILLISECONDS), "旧调用尚未退出，不能增发超出容量的回报");
            releaseFirst.countDown();
            assertTrue(secondReported.await(3, TimeUnit.SECONDS));
            assertEquals(1, peakInFlight.get());
            assertEquals(1, secondReports.get(), "释放容量后只发出第二次业务的原回报，不积压一批重复请求");
            assertEquals(List.of(1, 1), businessCounts());
            assertEquals(JobRunState.OPEN, server.findRun(first.runId()).state());
            assertEquals(JobRunState.SUCCEEDED, server.findRun(second.runId()).state());
        } finally {
            releaseFirst.countDown();
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    /** Handler 尚未返回不能释放容量；它在关闭宽限之后返回也不能再发送首次报告。 */
    @Test
    void testShutdownDoesNotSendFirstReportAfterGraceExpired() throws Exception {
        JobRun run = trigger("first", Duration.ofSeconds(20));
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger reports = new AtomicInteger();
        SchedulerClient client = mock(SchedulerClient.class, delegatesTo(server));
        doAnswer(invocation -> {
            reports.incrementAndGet();
            server.report(invocation.getArgument(0));
            return null;
        }).when(client).report(any());
        WindJobWorker worker = worker(client, (parameters, execution) -> {
            entered.countDown();
            release.await(10, TimeUnit.SECONDS);
            completeBusiness(parameters, execution);
        });
        try {
            worker.start();
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            worker.shutdown(Duration.ofMillis(100));
            assertFalse(worker.awaitTermination(Duration.ofMillis(250)), "等待中的业务不能被假定退出");
            release.countDown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
            assertEquals(0, reports.get(), "首次报告也不能越过关闭期限");
            assertEquals(List.of(1, 0), businessCounts());
            assertEquals(JobRunState.OPEN, server.findRun(run.runId()).state());
        } finally {
            release.countDown();
            worker.shutdown();
            assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
        }
    }

    private JobRun trigger(String name, Duration timeout) {
        JobKey key = new JobKey("billing", "report-" + name);
        server.createJob(key, "report-window", name,
                new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, timeout, null), JobDefinitionState.ENABLED);
        return server.triggerJob(key, "trigger-" + name, null);
    }

    private WindJobWorker worker(SchedulerClient client, WindJobHandler<String> handler) {
        HandlerBinding<String> binding = new HandlerBinding<>("report-window", CAPABILITY, value -> value, handler);
        return new WindJobWorker(client, "billing", "worker", List.of(binding), 1,
                Duration.ofMillis(25), Duration.ofMillis(100), Duration.ofMillis(10));
    }

    private void completeBusiness(String name, WindJobExecution execution) {
        jdbc.update("UPDATE report_business_result SET processed_count = processed_count + 1 WHERE name = ?", name);
    }

    private List<Integer> businessCounts() {
        return jdbc.queryForList("SELECT processed_count FROM report_business_result ORDER BY name", Integer.class);
    }

    private boolean belongsTo(ReportExecutionRequest request, JobRun run) {
        var attempt = store.findAttempt(request.attemptId());
        return store.findWorkItem(attempt.workItemId()).runId().equals(run.runId());
    }

    private SchedulerException unavailable() {
        return new SchedulerException(SchedulerError.UNAVAILABLE, "测试通信不可用");
    }
}
