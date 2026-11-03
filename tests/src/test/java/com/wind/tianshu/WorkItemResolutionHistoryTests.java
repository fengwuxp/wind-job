package com.wind.tianshu;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.WorkItemResolution;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.AcceptJobRunRequest;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.JobWorkInput;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 管理调用方通过正式 Java 能力追溯人工处置；使用真实 H2 事务，不验证管理 HTTP 或生产数据库。
 *
 * @author wuxp
 * @since 2026-11-01
 */
class WorkItemResolutionHistoryTests extends AbstractJdbcTests {

    private static final JobKey KEY = new JobKey("billing", "resolution-history");

    private static final Duration LEASE = Duration.ofSeconds(10);

    private WindJobServer server;

    private WindJobScheduler management;

    @BeforeEach
    void setUpServer() {
        declareTestHandler("scan");
        server = new WindJobServer(store, clock, LEASE);
        management = server;
    }

    /** 核实旧执行风险后可查询依据，重放保留原时间，未知结果及原尝试不被改写。 */
    @Test
    void testUnknownHistoryPreservesOriginalResultAndReplayReceipt() {
        var run = createUnknownRun();
        var work = management.queryWorkItems(run.runId(), null, 10).getFirst();
        var attempts = management.queryAttempts(work.workItemId(), 0, 10);
        var request = resolution(work, "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE);
        var resolvedAt = clock.instant();
        var result = management.resolveWorkItem(request);
        var history = management.queryWorkItemResolutions(work.workItemId(), 0, 10);

        assertEquals(List.of(new WorkItemResolution(request, result, resolvedAt)), history);
        assertEquals(JobWorkItemState.UNKNOWN, history.getFirst().result().state());
        assertFalse(history.getFirst().result().unresolvedExecution());
        assertEquals("case-42", history.getFirst().request().evidence());
        assertEquals("operator-a", history.getFirst().request().operatorId());
        assertEquals(JobRunState.UNKNOWN, run.state());
        assertEquals(ExecutionAttemptState.UNCONFIRMED, attempts.getFirst().state());
        clock.advance(Duration.ofMinutes(1));
        WindJobScheduler restarted = new WindJobServer(peer, clock, LEASE);
        assertEquals(result, restarted.resolveWorkItem(request));
        assertEquals(history, restarted.queryWorkItemResolutions(work.workItemId(), 0, 10));
        assertEquals(run, restarted.findRun(run.runId()));
        assertEquals(attempts, restarted.queryAttempts(work.workItemId(), 0, 10));
        assertThrows(UnsupportedOperationException.class, history::clear);

        var conflicting = new ResolveWorkItemRequest(work.workItemId(), work.version(), "safe", request.action(),
                "不同依据", "case-43", "operator-b");
        assertEquals(SchedulerError.REQUEST_CONFLICT,
                assertThrows(SchedulerException.class, () -> restarted.resolveWorkItem(conflicting)).getError());
        assertEquals(history, restarted.queryWorkItemResolutions(work.workItemId(), 0, 10));
    }

    /** 同时刻的多次处置按版本分页，其他工作不串入，后续风险核实不覆盖先前业务处置快照。 */
    @Test
    void testVersionPaginationKeepsEachSnapshotAndWorkScope() {
        var works = createLegacyBlockedWorks();
        var firstWork = works.getFirst();
        var confirm = resolution(firstWork, "z-confirm", WorkItemResolutionAction.CONFIRM_SUCCEEDED);
        var confirmed = management.resolveWorkItem(confirm);
        var firstPage = management.queryWorkItemResolutions(firstWork.workItemId(), 0, 1);
        var safe = resolution(confirmed, "a-safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE);
        var riskResolved = management.resolveWorkItem(safe);
        management.resolveWorkItem(resolution(works.getLast(), "other", WorkItemResolutionAction.ABANDON));

        assertEquals(1, firstPage.size());
        assertEquals(confirm, firstPage.getFirst().request());
        assertEquals(confirmed, firstPage.getFirst().result());
        assertTrue(confirmed.unresolvedExecution());
        var secondPage = management.queryWorkItemResolutions(firstWork.workItemId(), confirmed.version(), 1);
        assertEquals(1, secondPage.size());
        assertEquals(safe, secondPage.getFirst().request());
        assertEquals(riskResolved, secondPage.getFirst().result());
        assertFalse(riskResolved.unresolvedExecution());
        assertEquals(firstPage.getFirst().resolvedAt(), secondPage.getFirst().resolvedAt());
        assertEquals(firstPage, management.queryWorkItemResolutions(firstWork.workItemId(), 0, 1));
        assertTrue(management.queryWorkItemResolutions(firstWork.workItemId(), riskResolved.version(), 1).isEmpty());
        assertEquals(2, management.queryWorkItemResolutions(firstWork.workItemId(), 0, 10).size());
        assertEquals(1, management.queryWorkItemResolutions(works.getLast().workItemId(), 0, 10).size());
        assertEquals(confirmed, management.resolveWorkItem(confirm));
        assertEquals(riskResolved, store.findWorkItem(firstWork.workItemId()));
    }

    /** 两个管理者依据同一版本提交不同处置，只有成功提交者的事实可见。 */
    @Test
    void testConcurrentResolutionsExposeOnlyCommittedWinner() throws Exception {
        var work = createLegacyBlockedWorks().getFirst();
        var first = resolution(work, "confirm", WorkItemResolutionAction.CONFIRM_SUCCEEDED);
        var second = resolution(work, "abandon", WorkItemResolutionAction.ABANDON);
        WindJobScheduler another = new WindJobServer(peer, clock, LEASE);
        var start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var a = executor.submit(() -> {
                assertTrue(start.await(5, TimeUnit.SECONDS));
                return tryResolve(management, first);
            });
            var b = executor.submit(() -> {
                assertTrue(start.await(5, TimeUnit.SECONDS));
                return tryResolve(another, second);
            });
            start.countDown();
            boolean firstWon = a.get(5, TimeUnit.SECONDS);
            boolean secondWon = b.get(5, TimeUnit.SECONDS);
            assertTrue(firstWon != secondWon);
            var history = management.queryWorkItemResolutions(work.workItemId(), 0, 10);
            assertEquals(1, history.size());
            var winner = first;
            if (secondWon) {
                winner = second;
            }
            assertEquals(winner, history.getFirst().request());
            assertEquals(store.findWorkItem(work.workItemId()), history.getFirst().result());
        }
    }

    /** 处置记录写入失败时工作变化一并回滚，不出现没有依据的核实结果。 */
    @Test
    void testResolutionWriteFailureRollsBackWorkAndHistory() {
        var run = createUnknownRun();
        var work = management.queryWorkItems(run.runId(), null, 10).getFirst();
        var request = resolution(work, "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE);
        jdbc.execute("ALTER TABLE simulation_record ADD CONSTRAINT reject_resolution CHECK (record_kind <> 'resolution')");
        try {
            assertEquals(SchedulerError.UNAVAILABLE,
                    assertThrows(SchedulerException.class, () -> management.resolveWorkItem(request)).getError());
            assertEquals(work, store.findWorkItem(work.workItemId()));
            assertTrue(management.queryWorkItemResolutions(work.workItemId(), 0, 10).isEmpty());
            assertEquals(run, management.findRun(run.runId()));
        } finally {
            jdbc.execute("ALTER TABLE simulation_record DROP CONSTRAINT reject_resolution");
        }
        var recovered = management.resolveWorkItem(request);
        assertEquals(recovered, management.queryWorkItemResolutions(work.workItemId(), 0, 10).getFirst().result());
    }

    /** 升级前的三字段回执可直接查询和重放；缺省 shard 仍表示旧任意工作。 */
    @Test
    void testOldReceiptJsonRemainsReadableAndReplayable() {
        String receipt = """
                {"request":{"workItemId":"old-work","expectedVersion":3,"requestId":"safe",
                  "action":"CONFIRM_EXECUTION_SAFE","reason":"已核实旧执行","evidence":"old-case","operatorId":"old-operator"},
                 "result":{"workItemId":"old-work","runId":"old-run","workKey":"range-a","parameters":"old-input",
                  "state":"ABANDONED","currentAttemptId":null,"unresolvedExecution":false,
                  "availableAt":"2026-10-13T00:00:00Z","version":4},
                 "resolvedAt":"2026-10-13T00:00:00Z"}
                """;
        jdbc.update("INSERT INTO simulation_record (record_kind, record_key, record_value) VALUES (?, ?, ?)",
                "resolution", "8:old-work4:safe", receipt);
        WindJobScheduler restarted = new WindJobServer(peer, clock, LEASE);
        var history = restarted.queryWorkItemResolutions("old-work", 0, 10);
        assertEquals(1, history.size());
        var record = history.getFirst();
        assertEquals(4, record.result().version());
        assertEquals(JobWorkItemState.ABANDONED, record.result().state());
        assertNull(record.result().shard());
        assertEquals("old-case", record.request().evidence());
        assertEquals(NOW, record.resolvedAt());
        clock.advance(Duration.ofHours(1));
        assertEquals(record.result(), restarted.resolveWorkItem(record.request()));
        assertEquals(history, restarted.queryWorkItemResolutions("old-work", 0, 10));
        assertEquals(receipt, jdbc.queryForObject("SELECT record_value FROM simulation_record WHERE record_kind = 'resolution'", String.class));
    }

    /** 分页错误不得伪装成没有处置；合法的空页不要求工作存在或版本连续。 */
    @Test
    void testInvalidPaginationAndEmptyHistory() {
        assertTrue(management.queryWorkItemResolutions("missing", 0, 10).isEmpty());
        assertTrue(management.queryWorkItemResolutions("missing", 17, 10).isEmpty());
        assertEquals(SchedulerError.STATE_CONFLICT,
                assertThrows(SchedulerException.class, () -> management.queryWorkItemResolutions("missing", -1, 10)).getError());
        assertEquals(SchedulerError.STATE_CONFLICT,
                assertThrows(SchedulerException.class, () -> management.queryWorkItemResolutions("missing", 0, 0)).getError());
        assertEquals(SchedulerError.STATE_CONFLICT,
                assertThrows(SchedulerException.class, () -> management.queryWorkItemResolutions("missing", 0, -1)).getError());
    }

    /** 管理查询的实际 JDBC 失败必须显式传播，不能让操作者误判没有历史。 */
    @Test
    void testStorageReadFailureIsNotAnEmptyHistory() {
        jdbc.execute("ALTER TABLE simulation_record RENAME TO resolution_unavailable");
        try {
            assertEquals(SchedulerError.UNAVAILABLE,
                    assertThrows(SchedulerException.class, () -> management.queryWorkItemResolutions("work", 0, 10)).getError());
        } finally {
            jdbc.execute("ALTER TABLE resolution_unavailable RENAME TO simulation_record");
        }
    }

    private JobRun createUnknownRun() {
        management.createJob(KEY, "scan", "input", policy(), JobDefinitionState.ENABLED);
        var run = management.triggerJob(KEY, "first", null);
        var grant = server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "claim", testHandler("scan"), 1, true)).getFirst();
        server.startAttempt(grant.context().attemptId(), "worker", "start");
        server.report(new ReportExecutionRequest(grant.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "结果未知"));
        return management.findRun(run.runId());
    }

    private List<JobWorkItem> createLegacyBlockedWorks() {
        var definition = store.createJob(KEY, "scan", "input", policy(), JobDefinitionState.ENABLED);
        var run = store.acceptRun(new AcceptJobRunRequest(definition, "legacy", NOW,
                List.of(new JobWorkInput("a", "input-a"), new JobWorkInput("b", "input-b"))));
        store.claim(new ClaimWorkRequest(KEY.application(), "worker", "claim", testHandler("scan"), 2), LEASE);
        clock.advance(LEASE);
        server.reconcileOpenRuns(null, 10);
        var works = management.queryWorkItems(run.runId(), null, 10);
        assertEquals(List.of(JobWorkItemState.BLOCKED, JobWorkItemState.BLOCKED), works.stream().map(JobWorkItem::state).toList());
        return works;
    }

    private ExecutionPolicy policy() {
        return new ExecutionPolicy(1, false, Duration.ZERO, Duration.ofMinutes(1), null);
    }

    private ResolveWorkItemRequest resolution(JobWorkItem work, String requestId, WorkItemResolutionAction action) {
        return new ResolveWorkItemRequest(work.workItemId(), work.version(), requestId, action, "已核实处置依据", "case-42", "operator-a");
    }

    private boolean tryResolve(WindJobScheduler scheduler, ResolveWorkItemRequest request) {
        try {
            scheduler.resolveWorkItem(request);
            return true;
        } catch (SchedulerException error) {
            assertEquals(SchedulerError.STATE_CONFLICT, error.getError());
            return false;
        }
    }
}
