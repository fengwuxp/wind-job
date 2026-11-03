package com.wind.tianshu;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.MisfirePolicy;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.UpdateJobRequest;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.support.H2SchedulerStore;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.ObjectNode;

import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 输入资源预算覆盖受理与旧快照，坏工作不反复发权，也不阻挡正常工作。
 *
 * @author wuxp
 * @since 2026-10-30
 */
class ExecutionInputBoundaryTests extends AbstractJdbcTests {

    private static final HandlerCapability CAPABILITY = new HandlerCapability("v1", RecoveryMode.NONE);

    private static final ExecutionPolicy POLICY = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null);

    private static final JobKey KEY = new JobKey("billing", "input-limit");

    private WindJobServer server;

    @BeforeEach
    void prepare() {
        server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        server.declareHandler(KEY.application(), "scan", CAPABILITY);
    }

    /** 正好达到总输入预算允许受理，超出一个字节不能留下定义或运行。 */
    @Test
    void testInputBudgetIncludesIdentityAndAcceptsExactBoundary() {
        int remaining = 128 * 1024 - KEY.application().length() - KEY.name().length() - "scan".length() - CAPABILITY.contractId().length();
        String input = "x".repeat(remaining);
        var job = server.createJob(KEY, spec(input), JobDefinitionState.ENABLED);
        assertNotNull(server.triggerJob(KEY, "exact", null));
        JobKey tooLarge = new JobKey(KEY.application(), KEY.name() + "x");
        assertEquals(SchedulerError.REQUEST_CONFLICT,
                assertThrows(SchedulerException.class, () -> server.createJob(tooLarge, spec(input), JobDefinitionState.ENABLED)).getError());
        assertTrue(server.queryRuns(tooLarge, null, 10).isEmpty());
        assertEquals(job, server.findJob(KEY));
    }

    /** UTF-8字节、分片参数也占预算；更新或手动覆盖失败不改已有事实。 */
    @Test
    void testUpdateAndManualOverrideCannotExceedBudget() {
        var job = server.createJob(KEY, spec("small"), JobDefinitionState.ENABLED);
        String oversized = "中".repeat(50_000);
        assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class, () ->
                server.updateJob(new UpdateJobRequest(KEY, job.version(), "change", spec(oversized), "operator", "test"))).getError());
        assertEquals(job, server.findJob(KEY));
        assertTrue(server.queryJobChanges(KEY, 0, 10).isEmpty());
        assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class, () -> server.triggerJob(KEY, "override", oversized)).getError());
        assertTrue(server.queryRuns(KEY, null, 10).isEmpty());
        assertThrows(SchedulerException.class, () -> server.createJob(new JobKey("billing", "large-shard"),
                new JobSpec("scan", "small", POLICY, new Sharding(1, Map.of(0, oversized)), null), JobDefinitionState.ENABLED));
    }

    /** 历史快照超过新预算仍可查询；领取仅记录一次未开始拒绝，正常任务仍可获权。 */
    @Test
    void testOldOversizedInputIsRejectedOnceAndOtherJobCanRun() {
        var bad = createOldOversizedRun(false);
        JobKey goodKey = new JobKey(KEY.application(), "good");
        server.createJob(goodKey, spec("small"), JobDefinitionState.ENABLED);
        var good = server.triggerJob(goodKey, "good", null);
        var claimed = server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "claim", Map.of("scan", CAPABILITY), 2, true));
        assertEquals(1, claimed.size());
        assertEquals(good.runId(), claimed.getFirst().context().runId());
        var work = server.queryWorkItems(bad.runId(), null, 10).getFirst();
        assertEquals(JobWorkItemState.FAILED, work.state());
        var attempts = server.queryAttempts(work.workItemId(), 0, 10);
        assertEquals(1, attempts.size());
        assertEquals(ExecutionAttemptState.REJECTED, attempts.getFirst().state());
        assertTrue(attempts.getFirst().detail().contains("输入"));
        assertFalse(work.unresolvedExecution());
        server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "again", Map.of("scan", CAPABILITY), 1, true));
        assertEquals(1, server.queryAttempts(work.workItemId(), 0, 10).size());
        server.reconcileOpenRuns(null, 10);
        assertEquals(JobRunState.FAILED, server.findRun(bad.runId()).state());
        assertEquals(1024 * 1024, server.findRun(bad.runId()).parameters().length());
        assertNotNull(server.triggerJob(KEY, "after-correction", "small"));
    }

    /** 输入错误不能将旧未知结果伪装成已确认失败。 */
    @Test
    void testOversizedHistoryKeepsExistingUnknownRisk() {
        var run = createOldOversizedRun(true);
        assertTrue(server.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "claim", Map.of("scan", CAPABILITY), 1, true)).isEmpty());
        var work = server.queryWorkItems(run.runId(), null, 10).getFirst();
        assertEquals(JobWorkItemState.UNKNOWN, work.state());
        assertTrue(work.unresolvedExecution());
        server.reconcileOpenRuns(null, 10);
        assertEquals(JobRunState.UNKNOWN, server.findRun(run.runId()).state());
    }

    /** 已有超限计划配置不会阻断同页的后续正常任务，也不能生成无法交付的运行。 */
    @Test
    void testOldOversizedDefinitionDoesNotStopOtherScheduledJobs() {
        var schedule = new JobSchedule("* * * * * *", "UTC", MisfirePolicy.FIRE_ONCE);
        JobKey badKey = new JobKey(KEY.application(), "a-old-input");
        var bad = server.createJob(badKey, new JobSpec("scan", "small", POLICY, new Sharding(1, Map.of()), schedule), JobDefinitionState.ENABLED);
        ObjectNode old = (ObjectNode) mapper.valueToTree(bad);
        old.put("parameters", "x".repeat(1024 * 1024));
        jdbc.update("UPDATE simulation_record SET record_value = ? WHERE record_kind = 'job' AND record_key = ?", old.toString(),
                H2SchedulerStore.jobKey(badKey));
        JobKey goodKey = new JobKey(KEY.application(), "z-good-input");
        server.createJob(goodKey, new JobSpec("scan", "small", POLICY, new Sharding(1, Map.of()), schedule), JobDefinitionState.ENABLED);
        clock.advance(Duration.ofSeconds(1));

        server.scanScheduledJobs(null, 10);

        assertTrue(server.queryRuns(badKey, null, 10).isEmpty());
        assertEquals(1, server.queryRuns(goodKey, null, 10).size());
        assertEquals(1024 * 1024, server.findJob(badKey).parameters().length());
    }

    private JobRun createOldOversizedRun(boolean unresolved) {
        server.createJob(KEY, spec("small"), JobDefinitionState.ENABLED);
        var run = server.triggerJob(KEY, "old", null);
        var work = server.queryWorkItems(run.runId(), null, 10).getFirst();
        String input = "x".repeat(1024 * 1024);
        ObjectNode runJson = (ObjectNode) mapper.valueToTree(run);
        runJson.put("parameters", input);
        ObjectNode workJson = (ObjectNode) mapper.valueToTree(work);
        workJson.put("parameters", input).put("unresolvedExecution", unresolved);
        jdbc.update("UPDATE simulation_record SET record_value = ? WHERE record_kind = 'run' AND record_key = ?", runJson.toString(), run.runId());
        jdbc.update("UPDATE simulation_record SET record_value = ? WHERE record_kind = 'work' AND record_key = ?", workJson.toString(), work.workItemId());
        return server.findRun(run.runId());
    }

    private JobSpec spec(String input) {
        return new JobSpec("scan", input, POLICY, new Sharding(1, Map.of()), null);
    }
}
