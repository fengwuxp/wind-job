package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Clock;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 调度服务对同一持久状态的使用路径。
 *
 * @author wuxp
 * @since 2026-10-29
 */
class WindJobServerTests extends AbstractJdbcTests {

    private static final Duration LEASE = Duration.ofSeconds(10);

    private final JobKey key = new JobKey("billing", "settlement");

    private final ExecutionPolicy policy = new ExecutionPolicy(2, false, Duration.ZERO, Duration.ofMinutes(1), null);

    private WindJobServer server;

    @BeforeEach
    void prepareServer() {
        declareTestHandler("scan");
        server = new WindJobServer(store, clock, LEASE);
    }

    @Test
    void testDefaultSingleShardAndTriggerReplay() {
        var definition = server.createJob(key, "scan", "default", policy, JobDefinitionState.ENABLED);
        assertEquals(1, definition.sharding().count());
        var first = server.triggerJob(key, "request", "2026-10-12");
        server.pauseJob(key, definition.version());
        clock.advance(Duration.ofSeconds(5));
        assertEquals(first, server.triggerJob(key, "request", "2026-10-12"));
        assertEquals(SchedulerError.REQUEST_CONFLICT,
                assertThrows(SchedulerException.class, () -> server.triggerJob(key, "request", "2026-10-13")).getError());
        assertEquals(1, server.queryWorkItems(first.runId(), null, 10).size());
    }

    @Test
    void testShardClaimsReportAndRunQuery() {
        server.createJob(key, "scan", "default", policy, JobDefinitionState.ENABLED, new Sharding(2, Map.of(1, "east")));
        var run = server.triggerJob(key, "trigger", "input");
        var assignments = server.claimShards(new ClaimWorkRequest("billing", "worker", "claim", testHandler("scan"), 2));
        assertEquals(2, assignments.size());
        assertEquals(Set.of(0, 1), assignments.stream().map(item -> item.context().shardIndex()).collect(java.util.stream.Collectors.toSet()));
        for (var assignment : assignments) {
            assertEquals("input", assignment.parameters());
            assertNotNull(server.renew(assignment.context().attemptId(), "worker"));
            server.report(new ReportExecutionRequest(assignment.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null));
        }
        assertEquals(JobRunState.SUCCEEDED, server.findRun(run.runId()).state());
        assertTrue(server.queryWorkItems(run.runId(), null, 10).stream().allMatch(item -> item.state() == JobWorkItemState.SUCCEEDED));
    }

    @Test
    void testReconciliationClosesRunAfterReportWasCommittedBeforeRestart() {
        var definition = server.createJob(key, "scan", "input", policy, JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "first", null);
        var claim = server.claimShards(new ClaimWorkRequest("billing", "worker", "claim", testHandler("scan"), 1)).getFirst();
        store.reportAttempt(new ReportExecutionRequest(claim.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null));
        assertEquals(JobRunState.OPEN, store.findRun(run.runId()).state());
        var restarted = new WindJobServer(peer, clock, LEASE);
        assertNotNull(restarted.reconcileOpenRuns(null, 10));
        assertEquals(JobRunState.SUCCEEDED, restarted.findRun(run.runId()).state());
        assertNotNull(restarted.triggerJob(key, "second", null));
        assertEquals(1, definition.sharding().count());
    }

    @Test
    void testReconciliationRecoversExpiredAttemptAndCancelledWaitingShard() {
        server.createJob(key, "scan", "input", policy, JobDefinitionState.ENABLED, new Sharding(2, Map.of()));
        var run = server.triggerJob(key, "first", null);
        var assignment = server.claimShards(new ClaimWorkRequest("billing", "worker", "claim", testHandler("scan"), 1)).getFirst();
        server.cancelRun(run.runId());
        clock.advance(LEASE);
        server.reconcileOpenRuns(null, 10);
        var works = server.queryWorkItems(run.runId(), null, 10);
        assertEquals(Set.of(JobWorkItemState.UNKNOWN, JobWorkItemState.CANCELLED), works.stream().map(item -> item.state()).collect(java.util.stream.Collectors.toSet()));
        assertEquals(JobRunState.UNKNOWN, server.findRun(run.runId()).state());
        assertTrue(store.findWorkItem(assignment.context().shardRunId()).unresolvedExecution());
        server.reconcileOpenRuns(null, 10);
        assertEquals(1, server.queryAttempts(assignment.context().shardRunId(), 0, 10).size());
    }

    @Test
    void testLegacyDefinitionIsNotConvertedToShard() {
        store.createJob(key, "legacy", "input", policy, JobDefinitionState.ENABLED);
        SchedulerException failure = assertThrows(SchedulerException.class, () -> server.triggerJob(key, "trigger", null));
        assertEquals(SchedulerError.STATE_CONFLICT, failure.getError());
        assertNull(store.findJob(key).sharding());
        assertFalse(store.queryOpenRuns(null, 10).stream().anyMatch(run -> run.jobKey().equals(key)));
    }

    @Test
    void testReconciliationUsesStoreTimeForRunTimeout() {
        var timeoutPolicy = new ExecutionPolicy(2, false, Duration.ZERO, Duration.ofMinutes(1), Duration.ofSeconds(10));
        server.createJob(key, "scan", "input", timeoutPolicy, JobDefinitionState.ENABLED);
        var run = server.triggerJob(key, "trigger", null);
        var fastServer = new WindJobServer(peer, Clock.offset(clock, Duration.ofHours(1)), LEASE);
        fastServer.reconcileOpenRuns(null, 10);
        assertEquals(JobWorkItemState.READY, store.queryWorkItems(run.runId(), null, 1).getFirst().state());
        assertEquals(JobRunState.OPEN, store.findRun(run.runId()).state());

        clock.advance(Duration.ofSeconds(10));
        var slowServer = new WindJobServer(peer, Clock.offset(clock, Duration.ofHours(-1)), LEASE);
        slowServer.reconcileOpenRuns(null, 10);
        assertEquals(JobWorkItemState.FAILED, store.queryWorkItems(run.runId(), null, 1).getFirst().state());
        assertEquals(JobRunState.FAILED, store.findRun(run.runId()).state());
    }
}
