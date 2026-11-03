package com.wind.tianshu;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.MisfirePolicy;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.support.H2SchedulerStore;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 正式受理前提和回报截止边界；不从旧无版本领取推导新 Worker 的可执行性。
 *
 * @author wuxp
 * @since 2026-10-30
 */
class SchedulerAdmissionFailureTests extends AbstractJdbcTests {

    private static final JobKey KEY = new JobKey("billing", "first-start");

    private static final HandlerCapability CAPABILITY = new HandlerCapability("first-v1", RecoveryMode.NONE);

    /** 应用未启动时可以先配置；错过计划只保留补偿，声明后生成可领取的运行。 */
    @Test
    void testScheduleWaitsForFirstHandlerDeclaration() {
        var policy = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null);
        var schedule = new JobSchedule("* * * * * *", "UTC", MisfirePolicy.FIRE_ONCE);
        var job = store.createJob(KEY, new JobSpec("first", "input", policy, new Sharding(1, Map.of()), schedule), JobDefinitionState.ENABLED);
        clock.advance(Duration.ofSeconds(1));
        assertNull(store.acceptScheduledRun(KEY, job.version()));
        assertTrue(store.queryRuns(KEY, null, 10).isEmpty());
        clock.advance(Duration.ofSeconds(1));
        assertNull(store.acceptScheduledRun(KEY, job.version()));

        store.declareHandler(KEY.application(), "first", CAPABILITY);
        var run = store.acceptScheduledRun(KEY, job.version());
        assertNotNull(run);
        assertEquals(CAPABILITY, run.handlerCapability());
        assertEquals(NOW.plusSeconds(2), run.scheduledAt());
        var claimed = store.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "claim", Map.of("first", CAPABILITY), 1, true), Duration.ofSeconds(10));
        assertEquals(1, claimed.size());
        assertEquals(run.runId(), claimed.getFirst().context().runId());
    }

    /** 首次人工受理缺少处理能力时明确拒绝，声明后原请求仍可正常受理。 */
    @Test
    void testManualTriggerRejectsMissingCapabilityWithoutSavingRun() {
        var policy = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null);
        var server = new WindJobServer(store, clock, Duration.ofSeconds(10));
        server.createJob(KEY, new JobSpec("first", "input", policy, new Sharding(1, Map.of()), null), JobDefinitionState.ENABLED);
        var failure = assertThrows(SchedulerException.class, () -> server.triggerJob(KEY, "manual", null));
        assertEquals(SchedulerError.STATE_CONFLICT, failure.getError());
        assertTrue(server.queryRuns(KEY, null, 10).isEmpty());
        server.declareHandler(KEY.application(), "first", CAPABILITY);
        assertEquals(CAPABILITY, server.triggerJob(KEY, "manual", null).handlerCapability());
    }

    /** 同事务计算跨越运行截止时刻，已接受的失败仍保持失败事实，不能转成失联未知。 */
    @Test
    void testFailureReportUsesOneTimeBoundaryThroughCommit() {
        HandlerCapability capability = new HandlerCapability("deadline-v1", RecoveryMode.AFTER_FAILURE);
        store.declareHandler(KEY.application(), "first", capability);
        var policy = new ExecutionPolicy(2, RecoveryMode.AFTER_FAILURE, Duration.ZERO, Duration.ofMinutes(1), Duration.ofSeconds(10));
        var job = store.createJob(KEY, new JobSpec("first", "input", policy, new Sharding(1, Map.of()), null), JobDefinitionState.ENABLED);
        var run = store.acceptShardRun(KEY, job.version(), "manual", NOW, null);
        var grant = store.claimShards(new ClaimWorkRequest(KEY.application(), "worker", "claim", Map.of("first", capability), 1, true), Duration.ofSeconds(10)).getFirst();
        store.startAttempt(grant.context().attemptId(), "worker", "start");
        AtomicInteger reads = new AtomicInteger();
        Clock crossingDeadline = new Clock() {
            @Override public ZoneId getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(ZoneId zone) { return this; }
            @Override public Instant instant() { return NOW.plusSeconds(9).plusMillis(500L * reads.getAndIncrement()); }
        };
        var reportingStore = new H2SchedulerStore(jdbc, transactionManager, mapper, crossingDeadline);
        reportingStore.reportAttempt(new ReportExecutionRequest(grant.context().attemptId(), "worker", ExecutionOutcome.FAILED, "确认失败", true));
        assertEquals(ExecutionAttemptState.FAILED, store.findAttempt(grant.context().attemptId()).state());
        assertEquals(NOW.plusSeconds(9), store.findAttempt(grant.context().attemptId()).finishedAt());
        clock.advance(Duration.ofSeconds(11));
        new WindJobServer(store, clock, Duration.ofSeconds(10)).reconcileOpenRuns(null, 10);
        assertEquals(JobWorkItemState.FAILED, store.queryWorkItems(run.runId(), null, 10).getFirst().state());
        assertEquals(ExecutionAttemptState.FAILED, store.findAttempt(grant.context().attemptId()).state());
    }
}
