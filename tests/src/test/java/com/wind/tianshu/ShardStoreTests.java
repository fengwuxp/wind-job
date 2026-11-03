package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.Shard;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.spi.SchedulerClient;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import com.wind.tianshu.spi.model.AcceptJobRunRequest;
import com.wind.tianshu.spi.model.JobWorkInput;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;

import java.time.Duration;
import java.util.Map;
import java.util.HashMap;
import java.util.Set;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.CountDownLatch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ShardStoreTests extends AbstractJdbcTests {

    @BeforeEach
    void declareHandlers() {
        declareTestHandler("scan");
        declareTestHandler("legacy-handler");
    }

    @Test
    void testAcceptedTriggerReplaySurvivesDefinitionVersionAndClockChange() {
        JobKey key = new JobKey("billing", "trigger-replay");
        var definition = store.createJob(key, "scan", "default", new ExecutionPolicy(1, false, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(2, Map.of(0, "original")));
        var accepted = store.acceptShardRun(key, definition.version(), "trigger", NOW, "business-input");
        var paused = peer.changeJobState(key, definition.version(), JobDefinitionState.PAUSED);
        clock.advance(Duration.ofSeconds(15));

        var replay = peer.acceptShardRun(key, paused.version(), "trigger", NOW.plusSeconds(15), "business-input");

        assertEquals(accepted, replay);
        assertEquals("original", replay.sharding().parameters().get(0));
        assertEquals(2, store.queryWorkItems(replay.runId(), null, 10).size());
        assertThrows(SchedulerException.class,
                () -> peer.acceptShardRun(key, paused.version(), "trigger", NOW.plusSeconds(15), "different-input"));
    }

    @Test
    void testShardClaimReplayRejectsEntireBatchAfterOneCompletes() {
        JobKey key = new JobKey("billing", "replay-shard");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(1, false, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(2, Map.of()));
        store.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        var request = new ClaimWorkRequest("billing", "worker", "claim", testHandler("scan"), 2);
        var batch = store.claimShards(request, Duration.ofSeconds(10));
        assertEquals(batch, peer.claimShards(request, Duration.ofSeconds(10)));
        var first = batch.getFirst();
        var work = store.findWorkItem(first.context().shardRunId());
        store.reportAttempt(new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null));
        assertEquals(JobWorkItemState.SUCCEEDED, store.findWorkItem(work.workItemId()).state());
        SchedulerException failure = assertThrows(SchedulerException.class, () -> peer.claimShards(request, Duration.ofSeconds(10)));
        assertEquals(SchedulerError.EXECUTION_EXPIRED, failure.getError());
        assertEquals(2, jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record WHERE record_kind = 'attempt'", Integer.class));
    }

    @Test
    void testShardClaimReplayWaitsForLegacyArbitraryRiskToBeVerified() {
        JobKey key = new JobKey("billing", "replay-risk");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(1, false, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        var run = store.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        var request = new ClaimWorkRequest("billing", "worker", "claim", testHandler("scan"), 1);
        var original = store.claimShards(request, Duration.ofSeconds(10)).getFirst();

        String oldRunId = UUID.randomUUID().toString();
        String oldWorkId = UUID.randomUUID().toString();
        String oldAttemptId = UUID.randomUUID().toString();
        var oldRun = new JobRun(oldRunId, key, definition.version(), definition.handlerKey(), definition.parameters(), definition.executionPolicy(),
                "old", NOW, NOW, JobRunState.ABANDONED, null, 1L, null, definition.handlerCapability());
        var oldWork = new JobWorkItem(oldWorkId, oldRunId, "0", "input", JobWorkItemState.ABANDONED, null, true, NOW, 1L,
                null);
        var oldAttempt = new ExecutionAttempt(oldAttemptId, oldWorkId, 1, "old-worker", ExecutionAttemptState.EXPIRED,
                NOW.minusSeconds(20), NOW.minusSeconds(10), NOW, NOW, "过期");
        jdbc.update("INSERT INTO simulation_record (record_kind, record_key, record_value) VALUES (?, ?, ?)", "run", oldRunId, mapper.writeValueAsString(oldRun));
        jdbc.update("INSERT INTO simulation_record (record_kind, record_key, record_value) VALUES (?, ?, ?)", "work", oldWorkId, mapper.writeValueAsString(oldWork));
        jdbc.update("INSERT INTO simulation_record (record_kind, record_key, record_value) VALUES (?, ?, ?)", "attempt", oldAttemptId, mapper.writeValueAsString(oldAttempt));

        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> peer.claimShards(request, Duration.ofSeconds(10))).getError());
        store.resolveWorkItem(new ResolveWorkItemRequest(oldWorkId, oldWork.version(), "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE,
                "已核实旧执行", "evidence", "operator"));
        clock.advance(Duration.ofSeconds(1));
        var replay = peer.claimShards(request, Duration.ofSeconds(10)).getFirst();
        assertEquals(original.context().attemptId(), replay.context().attemptId());
        assertEquals(original.leaseExpiresAt(), replay.leaseExpiresAt());
        assertTrue(replay.storeTime().isAfter(original.storeTime()));
        clock.advance(Duration.ofSeconds(9));
        assertEquals(SchedulerError.EXECUTION_EXPIRED, assertThrows(SchedulerException.class,
                () -> peer.claimShards(request, Duration.ofSeconds(10))).getError());
        assertEquals(run.runId(), replay.context().runId());
    }

    @Test
    void testLegacyClaimReplayRejectsCompletedAttemptBeforeLeaseExpiry() {
        JobKey key = new JobKey("billing", "replay-legacy");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(1, false, Duration.ZERO, Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
        store.acceptRun(new AcceptJobRunRequest(definition, "trigger", NOW, List.of(new JobWorkInput("range", "input"))));
        var request = new ClaimWorkRequest("billing", "worker", "claim", testHandler("scan"), 1);
        var batch = store.claim(request, Duration.ofSeconds(10));
        assertEquals(batch, peer.claim(request, Duration.ofSeconds(10)));
        var first = batch.getFirst();
        var work = store.findWorkItem(first.context().workItemId());
        store.reportAttempt(new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null));
        assertEquals(JobWorkItemState.SUCCEEDED, store.findWorkItem(work.workItemId()).state());
        SchedulerException failure = assertThrows(SchedulerException.class, () -> peer.claim(request, Duration.ofSeconds(10)));
        assertEquals(SchedulerError.EXECUTION_EXPIRED, failure.getError());
        assertEquals(1, store.queryAttempts(work.workItemId(), 0, 10).size());
    }

    /** 正式分片未知收尾后可受理新轮，过期历史与未知风险保留。 */
    @Test
    void testClosedUnknownShardAllowsNextRunWithoutChangingRisk() {
        JobKey key = new JobKey("billing", "unknown");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(2, false, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        var run = store.acceptShardRun(key, definition.version(), "first", NOW, null);
        var assignment = store.claimShards(new ClaimWorkRequest("billing", "worker", "first", testHandler("scan"), 1), Duration.ofSeconds(10)).getFirst();
        var work = store.findWorkItem(assignment.context().shardRunId());
        clock.advance(Duration.ofSeconds(10));
        assertTrue(store.expireAttempt(assignment.context().attemptId(), "worker"));
        assertEquals(JobWorkItemState.UNKNOWN, store.findWorkItem(work.workItemId()).state());
        assertTrue(store.closeRun(run.runId(), run.version()));
        assertNotNull(store.acceptShardRun(key, definition.version(), "second", NOW.plusSeconds(10), null));
        assertEquals(JobRunState.UNKNOWN, store.findRun(run.runId()).state());
        assertTrue(store.findWorkItem(work.workItemId()).unresolvedExecution());
        assertEquals(ExecutionAttemptState.EXPIRED, store.findAttempt(assignment.context().attemptId()).state());
    }

    @Test
    void testSuccessfulRecoveryHistoryDoesNotRequireConfirmationBeforeNewShardRun() {
        JobKey key = new JobKey("billing", "safe-unknown");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(2, true, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        var run = store.acceptShardRun(key, definition.version(), "first", NOW, null);
        var first = store.claimShards(new ClaimWorkRequest("billing", "worker-a", "first", testHandler("scan"), 1), Duration.ofSeconds(10)).getFirst();
        clock.advance(Duration.ofSeconds(10));
        assertTrue(store.expireAttempt(first.context().attemptId(), "worker-a"));
        var retry = store.claimShards(new ClaimWorkRequest("billing", "worker-b", "retry", testHandler("scan"), 1), Duration.ofSeconds(10)).getFirst();
        store.reportAttempt(new ReportExecutionRequest(retry.context().attemptId(), "worker-b", ExecutionOutcome.SUCCEEDED, "done"));
        assertTrue(store.closeRun(run.runId(), run.version()));

        assertEquals(run.runId(), peer.acceptShardRun(key, definition.version(), "first", NOW, null).runId());
        assertNotNull(peer.acceptShardRun(key, definition.version(), "second", NOW, null));
        var work = store.findWorkItem(first.context().shardRunId());
        store.resolveWorkItem(new ResolveWorkItemRequest(work.workItemId(), work.version(), "safe", WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE,
                "旧执行及副作用已核实", "evidence", "operator"));
        assertNotNull(peer.acceptShardRun(key, definition.version(), "second", NOW, null));
    }

    @Test
    void testConfigurationIsCopiedAndRunSnapshotSurvivesPause() {
        JobKey key = new JobKey("billing", "snapshot");
        Map<Integer, String> source = new HashMap<>();
        source.put(0, "initial");
        var sharding = new Sharding(1, source);
        source.put(0, "mutated");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(1, false, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, sharding);
        var run = store.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        peer.changeJobState(key, definition.version(), JobDefinitionState.PAUSED);
        assertEquals("initial", store.findRun(run.runId()).sharding().parameters().get(0));
        assertEquals("initial", store.queryWorkItems(run.runId(), null, 1).getFirst().shard().parameter());
    }

    @Test
    void testRetriesPreserveShardIdentityAndCreateNewAttempt() {
        JobKey key = new JobKey("billing", "retry");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(2, true, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(1, Map.of(0, "part")));
        store.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        var first = store.claimShards(new ClaimWorkRequest("billing", "worker", "first", testHandler("scan"), 1), Duration.ofSeconds(10)).getFirst();
        var work = store.findWorkItem(first.context().shardRunId());
        store.reportAttempt(new ReportExecutionRequest(first.context().attemptId(), "worker", ExecutionOutcome.FAILED, "failed", true));
        assertEquals(JobWorkItemState.READY, store.findWorkItem(work.workItemId()).state());
        var second = peer.claimShards(new ClaimWorkRequest("billing", "worker", "second", testHandler("scan"), 1), Duration.ofSeconds(10)).getFirst();
        assertEquals(first.context().shardRunId(), second.context().shardRunId());
        assertEquals(2, second.context().attemptNumber());
        assertEquals("part", second.context().shardParameter());
        assertEquals(2, store.queryAttempts(work.workItemId(), 0, 10).size());
    }

    @Test
    void testLegacyAndShardClaimsDoNotTranslateEachOther() {
        JobKey legacy = new JobKey("billing", "legacy");
        var policy = new ExecutionPolicy(2, true, Duration.ZERO, Duration.ofMinutes(1), null);
        var definition = store.createJob(legacy, "legacy-handler", "input", policy, JobDefinitionState.ENABLED);
        store.acceptRun(new AcceptJobRunRequest(definition, "trigger", NOW, List.of(new JobWorkInput("range-a", "local-input"))));
        var shardRequest = new ClaimWorkRequest("billing", "worker", "shard-claim", testHandler("legacy-handler"), 1);
        assertTrue(store.claimShards(shardRequest, Duration.ofSeconds(10)).isEmpty());
        var oldRequest = new ClaimWorkRequest("billing", "worker", "old-claim", testHandler("legacy-handler"), 1);
        assertEquals("range-a", store.claim(oldRequest, Duration.ofSeconds(10)).getFirst().context().workKey());
        assertThrows(RuntimeException.class, () -> store.claimShards(oldRequest, Duration.ofSeconds(10)));
        assertThrows(RuntimeException.class, () -> store.acceptShardRun(legacy, definition.version(), "trigger", NOW, null));
    }

    @Test
    void testConcurrentSameTriggerAcceptsOneRun() throws Exception {
        JobKey key = new JobKey("billing", "race");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(1, false, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(2, Map.of()));
        CountDownLatch start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> { start.await(); return store.acceptShardRun(key, definition.version(), "trigger", NOW, null); });
            var second = pool.submit(() -> { start.await(); return peer.acceptShardRun(key, definition.version(), "trigger", NOW, null); });
            start.countDown();
            assertEquals(first.get(), second.get());
        }
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record WHERE record_kind = 'run'", Integer.class));
        assertEquals(2, jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record WHERE record_kind = 'work'", Integer.class));
    }

    @Test
    void testMissingShardMetadataCannotBeClaimedAsLegacyWork() {
        JobKey key = new JobKey("billing", "corrupt");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(2, false, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        var run = store.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        var work = store.queryWorkItems(run.runId(), null, 1).getFirst();
        var corrupted = new JobWorkItem(work.workItemId(), work.runId(), work.workKey(), work.parameters(), work.state(),
                work.currentAttemptId(), work.unresolvedExecution(), work.availableAt(), work.version());
        jdbc.update("UPDATE simulation_record SET record_value = ? WHERE record_kind = 'work' AND record_key = ?",
                mapper.writeValueAsString(corrupted), work.workItemId());
        var request = new ClaimWorkRequest("billing", "worker", "claim", testHandler("scan"), 1);

        assertThrows(RuntimeException.class, () -> store.claim(request, Duration.ofSeconds(10)));
        assertThrows(RuntimeException.class, () -> store.claimShards(request, Duration.ofSeconds(10)));
        assertEquals(0, store.queryAttempts(work.workItemId(), 0, 10).size());
    }

    @Test
    void testShardCreationRollsBackAfterPartialInsert() {
        JobKey key = new JobKey("billing", "rollback");
        var definition = store.createJob(key, "scan", "input", new ExecutionPolicy(2, false, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(2, Map.of()));
        jdbc.execute("ALTER TABLE simulation_record ADD CONSTRAINT reject_second_shard CHECK (record_kind <> 'work' OR record_value NOT LIKE '%\"index\":1%')");
        try {
            assertThrows(RuntimeException.class, () -> store.acceptShardRun(key, definition.version(), "trigger", NOW, null));
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record WHERE record_kind IN ('run', 'work', 'trigger', 'shard_trigger')", Integer.class));
        } finally {
            jdbc.execute("ALTER TABLE simulation_record DROP CONSTRAINT reject_second_shard");
        }
        var run = peer.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        assertEquals(2, store.queryWorkItems(run.runId(), null, 10).size());
    }

    @Test
    void testFixedShardsAreCreatedAndClaimedWithTheirSnapshot() throws Exception {
        JobKey key = new JobKey("billing", "sharded");
        var definition = store.createJob(key, "scan", "default", new ExecutionPolicy(2, false, Duration.ZERO, Duration.ofMinutes(1), null),
                JobDefinitionState.ENABLED, new Sharding(2, Map.of(1, "region-b")));
        var run = store.acceptShardRun(key, definition.version(), "manual-1", NOW, "override");
        SchedulerClient client = new SchedulerClient() {
            @Override
            public void reportWorkerStatus(WorkerStatus status) {
                store.reportWorkerStatus(status);
            }

            public void declareHandler(String application, String handlerKey, HandlerCapability capability) {
                store.declareHandler(application, handlerKey, capability);
            }
            public List<ExecutionAssignment> claim(ClaimWorkRequest request) { return store.claim(request, Duration.ofSeconds(10)); }
            public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) { return store.claimShards(request, Duration.ofSeconds(10)); }
            public LeaseRenewal startAttempt(String attemptId, String workerId, String requestId) { return store.startAttempt(attemptId, workerId, requestId); }
            public void releaseNotStarted(String attemptId, String workerId, String requestId, String reason) { store.releaseNotStarted(attemptId, workerId, requestId, reason); }
            public LeaseRenewal renew(String attemptId, String workerId) { return store.renew(attemptId, workerId, Duration.ofSeconds(10)); }
            public void report(ReportExecutionRequest request) {
                store.reportAttempt(request);
            }
        };
        var request = new ClaimWorkRequest("billing", "worker", "claim-1", testHandler("scan"), 2);
        var assignments = client.claimShards(request);

        assertEquals(2, assignments.size());
        assertEquals(Set.of(0, 1), assignments.stream().map(value -> value.context().shardIndex()).collect(java.util.stream.Collectors.toSet()));
        assertEquals("override", run.parameters());
        assertEquals(2, store.queryWorkItems(run.runId(), null, 10).size());
        assertEquals(run, peer.acceptShardRun(key, definition.version(), "manual-1", NOW, "override"));
        assertThrows(RuntimeException.class, () -> peer.acceptShardRun(key, definition.version(), "manual-1", NOW, "other"));
        assertThrows(RuntimeException.class, () -> peer.acceptRun(new AcceptJobRunRequest(definition, "manual-1", NOW,
                List.of(new JobWorkInput("legacy", "input")))));
        assertThrows(RuntimeException.class, () -> client.claim(request));
        jdbc.execute("CREATE TABLE shard_business (id INTEGER PRIMARY KEY, processed INTEGER NOT NULL)");
        for (int i = 0; i < 4; i++) {
            jdbc.update("INSERT INTO shard_business VALUES (?, 0)", i);
        }
        WindJobHandler<String> handler = (parameters, execution) -> {
            assertEquals("override", parameters);
            var context = execution.context();
            jdbc.update("UPDATE shard_business SET processed = processed + 1 WHERE MOD(id, ?) = ?", context.shardCount(), context.shardIndex());
        };
        for (var assignment : assignments) {
            client.renew(assignment.context().attemptId(), "worker");
            handler.execute(assignment.parameters(), new WindJobExecution() {
                public com.wind.tianshu.model.JobContext context() { return assignment.context(); }
                public boolean isStopRequested() { return false; }
            });
            client.report(new ReportExecutionRequest(assignment.context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null));
        }
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM shard_business WHERE processed <> 1", Integer.class));
        assertTrue(store.queryWorkItems(run.runId(), null, 10).stream().allMatch(work -> work.state() == JobWorkItemState.SUCCEEDED));
    }
}
