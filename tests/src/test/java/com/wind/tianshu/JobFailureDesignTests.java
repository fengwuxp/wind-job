package com.wind.tianshu;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.exception.WindJobException;
import com.wind.tianshu.exception.WindJobFailureException;
import com.wind.tianshu.exception.WindJobFailureException.Kind;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.support.design.H2JobExecutionDesign;
import com.wind.tianshu.support.design.JobExecutionDesign.ExecutionAssignment;
import com.wind.tianshu.support.design.JobExecutionDesign.HandlerBinding;
import com.wind.tianshu.support.design.JobExecutionDesign.HandlerCapability;
import com.wind.tianshu.support.design.JobExecutionDesign.JobRun;
import com.wind.tianshu.support.design.JobExecutionDesign.JobSpec;
import com.wind.tianshu.support.design.JobExecutionDesign.RecoveryPolicy;
import com.wind.tianshu.support.design.JobExecutionDesign.Sharding;
import com.wind.tianshu.support.design.enums.RecoveryMode;
import com.wind.tianshu.support.design.enums.AttemptState;
import com.wind.tianshu.support.design.enums.RunState;
import com.wind.tianshu.support.design.enums.ShardState;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.LocalDate;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 通过真实 H2 状态验证业务失败分类和报告重放。
 *
 * @author wuxp
 * @since 2026-10-28
 */
class JobFailureDesignTests extends AbstractJdbcTests {

    private static final JobKey JOB = new JobKey("sample", "failure-classification");

    private static final HandlerCapability CAPABILITY = new HandlerCapability("v1", RecoveryMode.INCLUDING_UNCONFIRMED, true);

    private H2JobExecutionDesign scheduler;

    @BeforeEach
    void prepare() {
        scheduler = new H2JobExecutionDesign(jdbc, transactionManager, mapper, clock);
        scheduler.declareHandler("sample", "scan", CAPABILITY);
    }

    @Test
    void testInvalidParametersDoNotInvokeBusinessOrRetry() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 2);
        AtomicInteger calls = new AtomicInteger();

        execute(claim(), Integer::parseInt, (value, execution) -> calls.incrementAndGet());

        assertEquals(0, calls.get());
        assertEquals(RunState.FAILED, scheduler.getRun(run.runId()).state());
        assertEquals(0, scheduler.shards(run.runId()).getFirst().retries());
        assertTrue(scheduler.claim(JOB.application(), "worker-b", Map.of("scan", CAPABILITY), 1).isEmpty());
    }

    @Test
    void testInvalidBusinessDateDoesNotConsumeRetryBudget() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 2);
        AtomicInteger calls = new AtomicInteger();

        execute(claim(), LocalDate::parse, (value, execution) -> calls.incrementAndGet());

        assertEquals(0, calls.get());
        assertEquals(RunState.FAILED, scheduler.getRun(run.runId()).state());
        assertEquals(0, scheduler.shards(run.runId()).getFirst().retries());
    }

    @Test
    void testExplicitUnknownFromDecoderIsNotDowngradedToInvalidParameters() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        AtomicInteger calls = new AtomicInteger();

        execute(claim(), value -> {
            throw new WindJobFailureException(Kind.UNCONFIRMED, "解码所需依赖的结果未知");
        }, (value, execution) -> calls.incrementAndGet());

        assertEquals(0, calls.get());
        assertEquals(RunState.OPEN, scheduler.getRun(run.runId()).state());
        assertEquals(ShardState.BLOCKED, scheduler.shards(run.runId()).getFirst().state());
        assertEquals(ExecutionOutcome.UNCONFIRMED, scheduler.attempts(run.runId()).getFirst().reportedOutcome());
        assertEquals(0, scheduler.shards(run.runId()).getFirst().retries());
    }

    @Test
    void testNonParameterDecoderFailureCanRetryWhenPolicyAllows() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        AtomicInteger businessCalls = new AtomicInteger();

        execute(claim(), value -> {
            throw new IllegalStateException("临时解码依赖不可用");
        }, (value, execution) -> businessCalls.incrementAndGet());

        assertEquals(0, businessCalls.get());
        assertEquals(ShardState.READY, scheduler.shards(run.runId()).getFirst().state());
        assertEquals(1, scheduler.shards(run.runId()).getFirst().retries());
        assertTrue(scheduler.attempts(run.runId()).getFirst().retryable());
        clock.advance(Duration.ofSeconds(1));
        execute(claim(), Function.identity(), (value, execution) -> businessCalls.incrementAndGet());

        assertEquals(1, businessCalls.get());
        assertEquals(RunState.SUCCEEDED, scheduler.getRun(run.runId()).state());
        assertEquals(2, scheduler.attempts(run.runId()).size());
    }

    @Test
    void testExplicitNonRetryableFailureDoesNotConsumeRetryBudget() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 2);

        execute(claim(), Function.identity(), (value, execution) -> {
            throw new WindJobFailureException(Kind.NON_RETRYABLE, "业务无法处理");
        });

        assertEquals(RunState.FAILED, scheduler.getRun(run.runId()).state());
        assertEquals(0, scheduler.shards(run.runId()).getFirst().retries());
    }

    @Test
    void testUnconfirmedBusinessResultBlocksUnsafeRecovery() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 2);

        execute(claim(), Function.identity(), (value, execution) -> {
            throw new WindJobFailureException(Kind.UNCONFIRMED, "下游结果未知");
        });

        assertEquals(ShardState.BLOCKED, scheduler.shards(run.runId()).getFirst().state());
        assertEquals(ExecutionOutcome.UNCONFIRMED, scheduler.attempts(run.runId()).getFirst().reportedOutcome());
    }

    @Test
    void testUnconfirmedBusinessResultCanRecoverWhenDeclaredSafe() {
        JobRun run = createRun(RecoveryMode.INCLUDING_UNCONFIRMED, 1);

        execute(claim(), Function.identity(), (value, execution) -> {
            throw new WindJobFailureException(Kind.UNCONFIRMED, "下游结果未知");
        });

        assertEquals(ShardState.READY, scheduler.shards(run.runId()).getFirst().state());
        assertEquals(1, scheduler.shards(run.runId()).getFirst().retries());
    }

    @Test
    void testReportReplayMustPreserveRetryability() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        ExecutionAssignment assignment = claim();
        scheduler.report(assignment, ExecutionOutcome.FAILED, "失败", false);

        scheduler.report(assignment, ExecutionOutcome.FAILED, "失败", false);
        SchedulerException conflict = assertThrows(SchedulerException.class,
                () -> scheduler.report(assignment, ExecutionOutcome.FAILED, "失败", true));

        assertEquals(SchedulerError.REQUEST_CONFLICT, conflict.getError());
        assertEquals(1, scheduler.attempts(run.runId()).size());
        assertEquals(RunState.FAILED, scheduler.getRun(run.runId()).state());
    }

    @Test
    void testStoppedReportWithoutStopIntentDoesNotCreateRetry() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        ExecutionAssignment assignment = claim();

        SchedulerException rejected = assertThrows(SchedulerException.class,
                () -> scheduler.report(assignment, ExecutionOutcome.STOPPED, "停止", false));

        assertEquals(SchedulerError.STATE_CONFLICT, rejected.getError());
        assertEquals(AttemptState.ACTIVE, scheduler.attempts(run.runId()).getFirst().state());
        assertEquals(ShardState.CLAIMED, scheduler.shards(run.runId()).getFirst().state());
        assertEquals(0, scheduler.shards(run.runId()).getFirst().retries());
    }

    @Test
    void testNonRetryableFailureDoesNotEraseEarlierUnknownExecution() {
        JobRun run = createRun(RecoveryMode.INCLUDING_UNCONFIRMED, 1);
        scheduler.report(claim(), ExecutionOutcome.UNCONFIRMED, "未知", false);
        clock.advance(Duration.ofSeconds(1));

        execute(claim(), Function.identity(), (value, execution) -> {
            throw new WindJobFailureException(Kind.NON_RETRYABLE, "参数错误");
        });

        assertEquals(RunState.UNKNOWN, scheduler.getRun(run.runId()).state());
        assertEquals(2, scheduler.attempts(run.runId()).size());
    }

    @Test
    void testBusinessSchedulerExceptionIsRecordedAsBusinessFailure() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        IllegalStateException cause = new IllegalStateException("下游服务不可用");
        WindJobException failure = new SchedulerException(SchedulerError.UNAVAILABLE, "业务调用失败", cause);

        execute(claim(), Function.identity(), (value, execution) -> {
            throw failure;
        });

        assertSame(cause, failure.getCause());
        assertEquals(ExecutionOutcome.FAILED, scheduler.attempts(run.runId()).getFirst().reportedOutcome());
        assertEquals(ShardState.READY, scheduler.shards(run.runId()).getFirst().state());
    }

    @Test
    void testExplicitFailureKeepsCauseButDoesNotPersistSensitiveMessage() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        IllegalStateException cause = new IllegalStateException("secret-downstream");
        WindJobFailureException failure = new WindJobFailureException(Kind.NON_RETRYABLE, "secret-business", cause);

        execute(claim(), Function.identity(), (value, execution) -> { throw failure; });

        assertSame(cause, failure.getCause());
        var attempt = scheduler.attempts(run.runId()).getFirst();
        assertEquals(ExecutionOutcome.FAILED, attempt.reportedOutcome());
        assertFalse(attempt.retryable());
        assertFalse(attempt.detail().contains("secret"));
    }

    @Test
    void testDecoderFailureDoesNotPersistInput() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        execute(claim(), value -> { throw new IllegalArgumentException("secret-input"); }, (value, execution) -> { });
        var attempt = scheduler.attempts(run.runId()).getFirst();
        assertEquals(ExecutionOutcome.FAILED, attempt.reportedOutcome());
        assertFalse(attempt.retryable());
        assertFalse(attempt.detail().contains("secret-input"));
    }

    @Test
    void testUnknownResultDoesNotPersistSensitiveMessage() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        execute(claim(), Function.identity(), (value, execution) -> {
            throw new WindJobFailureException(Kind.UNCONFIRMED, "secret-unknown");
        });
        var attempt = scheduler.attempts(run.runId()).getFirst();
        assertEquals(ExecutionOutcome.UNCONFIRMED, attempt.reportedOutcome());
        assertEquals(ShardState.BLOCKED, scheduler.shards(run.runId()).getFirst().state());
        assertFalse(attempt.detail().contains("secret-unknown"));
    }

    @Test
    void testOrdinaryFailureDoesNotPersistSensitiveMessage() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        execute(claim(), Function.identity(), (value, execution) -> { throw new IllegalStateException("secret-ordinary"); });
        var attempt = scheduler.attempts(run.runId()).getFirst();
        assertEquals(ExecutionOutcome.FAILED, attempt.reportedOutcome());
        assertTrue(attempt.retryable());
        assertFalse(attempt.detail().contains("secret-ordinary"));
    }

    @Test
    void testExpiredControlCannotBeReportedAsBusinessFailure() {
        JobRun run = createRun(RecoveryMode.AFTER_FAILURE, 1);
        ExecutionAssignment assignment = claim();

        WindJobException failure = assertThrows(WindJobException.class, () -> execute(assignment, Function.identity(), (value, execution) -> {
            clock.advance(Duration.ofSeconds(30));
            execution.checkActive();
        }));

        SchedulerException expired = assertInstanceOf(SchedulerException.class, failure);
        assertEquals(SchedulerError.EXECUTION_EXPIRED, expired.getError());
        assertEquals(AttemptState.ACTIVE, scheduler.attempts(run.runId()).getFirst().state());
        scheduler.recoverExpired();
        assertEquals(ShardState.BLOCKED, scheduler.shards(run.runId()).getFirst().state());
    }

    private <P> void execute(ExecutionAssignment assignment, Function<String, P> decoder, WindJobHandler<P> handler) {
        scheduler.execute(assignment, new HandlerBinding<>(assignment.handlerKey(), CAPABILITY, decoder, handler));
    }

    private JobRun createRun(RecoveryMode mode, int maxRetries) {
        RecoveryPolicy policy = new RecoveryPolicy(mode, maxRetries, Duration.ofSeconds(1));
        scheduler.createJob(JOB, new JobSpec("scan", "invalid-integer", new Sharding(1, Map.of()), policy));
        return scheduler.triggerJob(JOB, "run-one", null);
    }

    private ExecutionAssignment claim() {
        return scheduler.claim(JOB.application(), "worker-a", Map.of("scan", CAPABILITY), 1).getFirst();
    }
}
