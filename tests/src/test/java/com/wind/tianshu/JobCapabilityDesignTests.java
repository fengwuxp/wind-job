package com.wind.tianshu;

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
import com.wind.tianshu.support.design.JobExecutionDesign.RecoveryPolicy;
import com.wind.tianshu.support.design.JobExecutionDesign.Sharding;
import com.wind.tianshu.support.design.enums.AttemptState;
import com.wind.tianshu.support.design.enums.RecoveryMode;
import com.wind.tianshu.support.design.enums.RunState;
import com.wind.tianshu.support.design.enums.ShardState;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 以 H2 中的业务写入和调度事实验证处理器能力与运行策略的边界。
 * 测试不证明真实 Worker 注册、通信身份认证或生产部署。
 *
 * @author wuxp
 * @since 2026-10-28
 */
@Execution(ExecutionMode.SAME_THREAD)
class JobCapabilityDesignTests extends AbstractJdbcTests {

    private static final JobKey JOB = new JobKey("sample", "capability-scan");

    private static final String HANDLER = "scan";

    private H2JobExecutionDesign scheduler;

    private H2JobExecutionDesign second;

    @BeforeEach
    void prepareBusinessRows() {
        scheduler = new H2JobExecutionDesign(jdbc, transactionManager, mapper, clock);
        second = new H2JobExecutionDesign(jdbc, transactionManager, mapper, clock);
        jdbc.execute("DROP TABLE IF EXISTS design_capability_row");
        jdbc.execute("CREATE TABLE design_capability_row (id INTEGER PRIMARY KEY, writes INTEGER NOT NULL)");
        jdbc.update("INSERT INTO design_capability_row VALUES (1, 0)");
    }

    @Test
    void testPolicyBeyondDeclaredFailureRecoveryDoesNotAllocateAttempt() {
        scheduler.declareHandler(JOB.application(), HANDLER, new HandlerCapability("v1", RecoveryMode.AFTER_FAILURE, false));
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 2);
        HandlerCapability capability = new HandlerCapability("v1", RecoveryMode.NONE, false);

        List<ExecutionAssignment> assignments = scheduler.claim(JOB.application(), "worker-a", Map.of(HANDLER, capability), 1);

        assertTrue(assignments.isEmpty());
        assertTrue(second.attempts(run.runId()).isEmpty());
        assertEquals(ShardState.READY, second.shards(run.runId()).getFirst().state());
        assertEquals(RunState.OPEN, second.getRun(run.runId()).state());
        assertEquals(0, businessWrites());
    }

    @Test
    void testUnknownRecoveryNeedsDeclarationEvenWithZeroRetries() {
        scheduler.declareHandler(JOB.application(), HANDLER, new HandlerCapability("v1", RecoveryMode.INCLUDING_UNCONFIRMED, false));
        JobRun run = createRun(RecoveryMode.INCLUDING_UNCONFIRMED, 0);
        HandlerCapability capability = new HandlerCapability("v1", RecoveryMode.AFTER_FAILURE, false);

        List<ExecutionAssignment> assignments = scheduler.claim(JOB.application(), "worker-a", Map.of(HANDLER, capability), 1);

        assertTrue(assignments.isEmpty());
        assertTrue(second.attempts(run.runId()).isEmpty());
        assertEquals(ShardState.READY, second.shards(run.runId()).getFirst().state());
        assertEquals(RunState.OPEN, second.getRun(run.runId()).state());
    }

    @Test
    void testCompatibleWorkerCanClaimAndCompleteBusinessWithoutChangingPolicy() {
        scheduler.declareHandler(JOB.application(), HANDLER, new HandlerCapability("v1", RecoveryMode.INCLUDING_UNCONFIRMED, false));
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        HandlerCapability inadequate = new HandlerCapability("v1", RecoveryMode.NONE, false);
        HandlerCapability compatible = new HandlerCapability("v1", RecoveryMode.INCLUDING_UNCONFIRMED, false);
        assertTrue(scheduler.claim(JOB.application(), "worker-a", Map.of(HANDLER, inadequate), 1).isEmpty());

        ExecutionAssignment assignment = second.claim(JOB.application(), "worker-b", Map.of(HANDLER, compatible), 1).getFirst();
        second.execute(assignment, binding(HANDLER, compatible, (parameters, execution) -> {
            assertEquals("business-input", parameters);
            jdbc.update("UPDATE design_capability_row SET writes = writes + 1 WHERE id = 1");
        }));

        assertEquals(1, businessWrites());
        assertEquals(RunState.SUCCEEDED, scheduler.getRun(run.runId()).state());
        assertEquals(RecoveryMode.AFTER_FAILURE, scheduler.getRun(run.runId()).snapshot().recoveryPolicy().mode());
        assertEquals(List.of(AttemptState.SUCCEEDED), scheduler.attempts(run.runId()).stream().map(value -> value.state()).toList());
    }

    @Test
    void testLocalCapabilityDowngradeAfterClaimRejectsBusinessInvocation() {
        scheduler.declareHandler(JOB.application(), HANDLER, new HandlerCapability("v1", RecoveryMode.INCLUDING_UNCONFIRMED, true));
        JobRun run = createRun(RecoveryMode.INCLUDING_UNCONFIRMED, 1);
        HandlerCapability declared = new HandlerCapability("v1", RecoveryMode.INCLUDING_UNCONFIRMED, true);
        HandlerCapability local = new HandlerCapability("v1", RecoveryMode.AFTER_FAILURE, true);
        ExecutionAssignment assignment = scheduler.claim(JOB.application(), "worker-a", Map.of(HANDLER, declared), 1).getFirst();

        assertThrows(SchedulerException.class, () -> scheduler.execute(assignment, binding(HANDLER, local,
                (parameters, execution) -> jdbc.update("UPDATE design_capability_row SET writes = writes + 1 WHERE id = 1"))));

        assertEquals(0, businessWrites());
        assertEquals(RunState.OPEN, second.getRun(run.runId()).state());
        assertEquals(ShardState.READY, second.shards(run.runId()).getFirst().state());
        assertEquals(0, second.shards(run.runId()).getFirst().retries());
        assertEquals(List.of(AttemptState.REJECTED), second.attempts(run.runId()).stream().map(value -> value.state()).toList());

        ExecutionAssignment retry = second.claim(JOB.application(), "worker-b", Map.of(HANDLER, declared), 1).getFirst();
        second.execute(retry, binding(HANDLER, declared,
                (parameters, execution) -> jdbc.update("UPDATE design_capability_row SET writes = writes + 1 WHERE id = 1")));
        assertEquals(1, businessWrites());
        assertEquals(0, scheduler.shards(run.runId()).getFirst().retries());
        assertEquals(RunState.SUCCEEDED, scheduler.getRun(run.runId()).state());
    }

    @Test
    void testDifferentHandlerKeyWithSameCapabilityCannotInvokeBusiness() {
        scheduler.declareHandler(JOB.application(), HANDLER, new HandlerCapability("v1", RecoveryMode.NONE, false));
        JobRun run = createRun(RecoveryMode.NONE, 0);
        HandlerCapability capability = new HandlerCapability("v1", RecoveryMode.NONE, false);
        ExecutionAssignment assignment = scheduler.claim(JOB.application(), "worker-a", Map.of(HANDLER, capability), 1).getFirst();

        assertThrows(SchedulerException.class, () -> scheduler.execute(assignment, binding("other-handler", capability,
                (parameters, execution) -> jdbc.update("UPDATE design_capability_row SET writes = writes + 1 WHERE id = 1"))));

        assertEquals(0, businessWrites());
        assertEquals(RunState.OPEN, second.getRun(run.runId()).state());
        assertEquals(ShardState.READY, second.shards(run.runId()).getFirst().state());
        assertEquals(0, second.shards(run.runId()).getFirst().retries());
        assertEquals(List.of(AttemptState.REJECTED), second.attempts(run.runId()).stream().map(value -> value.state()).toList());
    }

    @Test
    void testWorkerCannotClaimSameNamedHandlerFromAnotherApplication() {
        HandlerCapability capability = new HandlerCapability("v1", RecoveryMode.NONE, false);
        scheduler.declareHandler(JOB.application(), HANDLER, capability);
        scheduler.declareHandler("other-app", HANDLER, capability);
        JobRun run = createRun(RecoveryMode.NONE, 0);

        assertTrue(scheduler.claim("other-app", "worker-a", Map.of(HANDLER, capability), 1).isEmpty());
        assertEquals(ShardState.READY, second.shards(run.runId()).getFirst().state());
        assertTrue(second.attempts(run.runId()).isEmpty());
        assertEquals(1, scheduler.claim(JOB.application(), "worker-b", Map.of(HANDLER, capability), 1).size());
    }

    @Test
    void testSameHandlerKeyWithDifferentContractCannotClaim() {
        HandlerCapability declared = new HandlerCapability("v1", RecoveryMode.NONE, false);
        HandlerCapability incompatible = new HandlerCapability("v2", RecoveryMode.NONE, false);
        scheduler.declareHandler(JOB.application(), HANDLER, declared);
        JobRun run = createRun(RecoveryMode.NONE, 0);

        assertTrue(scheduler.claim(JOB.application(), "worker-a", Map.of(HANDLER, incompatible), 1).isEmpty());
        assertEquals(ShardState.READY, second.shards(run.runId()).getFirst().state());
        assertTrue(second.attempts(run.runId()).isEmpty());
        assertEquals(1, scheduler.claim(JOB.application(), "worker-b", Map.of(HANDLER, declared), 1).size());
    }

    @Test
    void testForgedShardContextCannotChangeBusinessRange() {
        HandlerCapability capability = new HandlerCapability("v1", RecoveryMode.NONE, false);
        scheduler.declareHandler(JOB.application(), HANDLER, capability);
        JobRun run = createRun(RecoveryMode.NONE, 0);
        ExecutionAssignment original = scheduler.claim(JOB.application(), "worker-a", Map.of(HANDLER, capability), 1).getFirst();
        JobContext context = original.context();
        JobContext forgedContext = new JobContext(context.jobKey(), context.runId(), context.shardRunId(), context.shardIndex(),
                2, "forged", context.attemptId(), context.attemptNumber(), context.scheduledAt());
        ExecutionAssignment forged = new ExecutionAssignment(forgedContext, original.workerId(), original.handlerKey(),
                original.parameters(), original.expiresAt());
        WindJobHandler<String> handler = (parameters, execution) -> jdbc.update(
                "UPDATE design_capability_row SET writes = writes + 1 WHERE id = 1 AND ? = 1", execution.context().shardCount());

        try {
            scheduler.execute(forged, binding(HANDLER, capability, handler));
        } catch (SchedulerException rejected) {
            scheduler.execute(original, binding(HANDLER, capability, handler));
        }

        assertEquals(1, businessWrites());
        assertEquals(RunState.SUCCEEDED, second.getRun(run.runId()).state());
        assertEquals(1, second.attempts(run.runId()).size());
    }

    @Test
    void testConcurrentDeliveryOfSameAssignmentInvokesBusinessAtMostOnce() throws Exception {
        HandlerCapability capability = new HandlerCapability("v1", RecoveryMode.NONE, false);
        scheduler.declareHandler(JOB.application(), HANDLER, capability);
        JobRun run = createRun(RecoveryMode.NONE, 0);
        ExecutionAssignment assignment = scheduler.claim(JOB.application(), "worker-a", Map.of(HANDLER, capability), 1).getFirst();
        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch secondStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger entries = new AtomicInteger();
        WindJobHandler<String> handler = (parameters, execution) -> {
            if (entries.incrementAndGet() == 1) {
                firstEntered.countDown();
                if (!releaseFirst.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("业务执行未释放");
                }
            }
            jdbc.update("UPDATE design_capability_row SET writes = writes + 1 WHERE id = 1");
        };
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> scheduler.execute(assignment, binding(HANDLER, capability, handler)));
            assertTrue(firstEntered.await(5, TimeUnit.SECONDS));
            var repeated = pool.submit(() -> {
                secondStarted.countDown();
                try {
                    second.execute(assignment, binding(HANDLER, capability, handler));
                } catch (SchedulerException ignored) {
                    // 同一授权已被执行时，拒绝重复投递也是合法结果。
                }
            });
            try {
                assertTrue(secondStarted.await(5, TimeUnit.SECONDS));
                try {
                    repeated.get(1, TimeUnit.SECONDS);
                } catch (TimeoutException waitingForFirst) {
                    // 等待正在执行的同一授权也是合法结果。
                }
            } finally {
                releaseFirst.countDown();
            }
            first.get(10, TimeUnit.SECONDS);
            repeated.get(10, TimeUnit.SECONDS);
        }

        assertEquals(1, entries.get());
        assertEquals(1, businessWrites());
        assertEquals(1, second.attempts(run.runId()).size());
        assertEquals(RunState.SUCCEEDED, second.getRun(run.runId()).state());
    }

    @Test
    void testYieldWithoutDeclaredSafetyIsRejectedAndCurrentAttemptCanComplete() {
        scheduler.declareHandler(JOB.application(), HANDLER, new HandlerCapability("v1", RecoveryMode.NONE, false));
        JobRun run = createRun(RecoveryMode.NONE, 0);
        HandlerCapability capability = new HandlerCapability("v1", RecoveryMode.NONE, false);
        ExecutionAssignment assignment = scheduler.claim(JOB.application(), "worker-a", Map.of(HANDLER, capability), 1).getFirst();

        SchedulerException rejected = assertThrows(SchedulerException.class, () -> second.requestYield(assignment));
        scheduler.execute(assignment, binding(HANDLER, capability,
                (parameters, execution) -> jdbc.update("UPDATE design_capability_row SET writes = writes + 1 WHERE id = 1")));

        assertEquals(SchedulerError.STATE_CONFLICT, rejected.getError());
        assertEquals(1, businessWrites());
        assertEquals(RunState.SUCCEEDED, second.getRun(run.runId()).state());
        assertEquals(List.of(AttemptState.SUCCEEDED), second.attempts(run.runId()).stream().map(value -> value.state()).toList());
    }

    @Test
    void testNewPolicyAndCapabilityDoNotEraseEarlierUnknownAttempt() {
        scheduler.declareHandler(JOB.application(), HANDLER, new HandlerCapability("v1", RecoveryMode.INCLUDING_UNCONFIRMED, false));
        JobRun run = createRun(RecoveryMode.NONE, 0);
        HandlerCapability original = new HandlerCapability("v1", RecoveryMode.NONE, false);
        scheduler.claim(JOB.application(), "worker-a", Map.of(HANDLER, original), 1).getFirst();
        clock.advance(Duration.ofSeconds(30));
        assertEquals(1, second.recoverExpired());
        var definition = scheduler.getJob(JOB);
        RecoveryPolicy upgraded = new RecoveryPolicy(RecoveryMode.INCLUDING_UNCONFIRMED, 1, Duration.ZERO);
        scheduler.updateJob(JOB, definition.version(), new JobSpec(HANDLER, "new-input", definition.spec().sharding(), upgraded));

        SchedulerException rejected = assertThrows(SchedulerException.class, () -> second.triggerJob(JOB, "new-run", null));

        assertEquals(SchedulerError.STATE_CONFLICT, rejected.getError());
        assertEquals(RunState.OPEN, scheduler.getRun(run.runId()).state());
        assertEquals(ShardState.BLOCKED, scheduler.shards(run.runId()).getFirst().state());
        assertEquals(List.of(AttemptState.EXPIRED), scheduler.attempts(run.runId()).stream().map(value -> value.state()).toList());
        assertEquals(0, businessWrites());
    }

    @Test
    void testManagementCannotEnableRecoveryAboveDeclaredCapability() {
        HandlerCapability declared = new HandlerCapability("v1", RecoveryMode.AFTER_FAILURE, false);
        scheduler.declareHandler(JOB.application(), HANDLER, declared);
        JobDefinition original = scheduler.createJob(JOB, new JobSpec(HANDLER, "managed-input", new Sharding(1, Map.of())));
        RecoveryPolicy unsafe = new RecoveryPolicy(RecoveryMode.INCLUDING_UNCONFIRMED, 0, Duration.ZERO);

        SchedulerException rejected = assertThrows(SchedulerException.class, () -> second.updateJob(JOB, original.version(),
                new JobSpec(HANDLER, "modified-input", original.spec().sharding(), unsafe)));

        assertTrue(Set.of(SchedulerError.STATE_CONFLICT, SchedulerError.REQUEST_CONFLICT).contains(rejected.getError()));
        assertEquals(original, scheduler.getJob(JOB));
        JobRun run = scheduler.triggerJob(JOB, "still-original", null);
        assertEquals("managed-input", run.snapshot().parameters());
        assertEquals(RecoveryMode.NONE, run.snapshot().recoveryPolicy().mode());
    }

    @Test
    void testUndeclaredHandlerKeepsConservativeDefinitionVisibleWhileOffline() {
        JobDefinition original = scheduler.createJob(JOB, new JobSpec(HANDLER, "offline-input", new Sharding(1, Map.of())));
        RecoveryPolicy unsafe = new RecoveryPolicy(RecoveryMode.AFTER_FAILURE, 0, Duration.ZERO);

        assertThrows(SchedulerException.class, () -> scheduler.updateJob(JOB, original.version(),
                new JobSpec(HANDLER, "other-input", original.spec().sharding(), unsafe)));

        assertEquals(original, second.getJob(JOB));
        assertEquals("offline-input", second.getJob(JOB).spec().parameters());
    }

    @Test
    void testUndeclaredHandlerCannotCreateDefinitionWithUnknownRecoveryEnabled() {
        RecoveryPolicy unsafe = new RecoveryPolicy(RecoveryMode.INCLUDING_UNCONFIRMED, 0, Duration.ZERO);

        assertThrows(SchedulerException.class, () -> scheduler.createJob(JOB,
                new JobSpec(HANDLER, "input", new Sharding(1, Map.of()), unsafe)));

        SchedulerException missing = assertThrows(SchedulerException.class, () -> second.getJob(JOB));
        assertEquals(SchedulerError.NOT_FOUND, missing.getError());
        assertEquals(0, businessWrites());
    }

    @Test
    void testConflictingDeclarationCannotOverwriteManagedDefinition() {
        HandlerCapability originalCapability = new HandlerCapability("v1", RecoveryMode.AFTER_FAILURE, false);
        scheduler.declareHandler(JOB.application(), HANDLER, originalCapability);
        JobDefinition original = scheduler.createJob(JOB, new JobSpec(HANDLER, "managed-input", new Sharding(1, Map.of())));
        second.declareHandler(JOB.application(), HANDLER, originalCapability);

        SchedulerException rejected = assertThrows(SchedulerException.class, () -> second.declareHandler(JOB.application(), HANDLER,
                new HandlerCapability("v1", RecoveryMode.AFTER_FAILURE, true)));

        assertTrue(Set.of(SchedulerError.STATE_CONFLICT, SchedulerError.REQUEST_CONFLICT).contains(rejected.getError()));
        assertEquals(original, scheduler.getJob(JOB));
        JobRun run = scheduler.triggerJob(JOB, "unchanged", null);
        assertEquals("managed-input", run.snapshot().parameters());
    }

    private JobRun createRun(RecoveryMode mode, int retries) {
        RecoveryPolicy policy = new RecoveryPolicy(mode, retries, Duration.ZERO);
        scheduler.createJob(JOB, new JobSpec(HANDLER, "business-input", new Sharding(1, Map.of()), policy));
        return scheduler.triggerJob(JOB, "initial-run", null);
    }

    private HandlerBinding<String> binding(String handlerKey, HandlerCapability capability, WindJobHandler<String> handler) {
        return new HandlerBinding<>(handlerKey, capability, Function.identity(), handler);
    }

    private int businessWrites() {
        return jdbc.queryForObject("SELECT writes FROM design_capability_row WHERE id = 1", Integer.class);
    }
}
