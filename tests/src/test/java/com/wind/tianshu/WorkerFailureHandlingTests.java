package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.exception.WindJobFailureException;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.server.WindJobServer;
import org.junit.jupiter.api.Test;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * 正式 Worker 的输入转换、业务失败及诊断出口；真实 Server 和 H2 保留执行历史。
 *
 * @author wuxp
 * @since 2026-10-30
 */
class WorkerFailureHandlingTests extends AbstractJdbcTests {

    private static final HandlerCapability CAPABILITY = new HandlerCapability("failure-v1", RecoveryMode.AFTER_FAILURE);

    @Test
    void testMalformedJsonDoesNotInvokeHandlerOrRetry() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(30));
        AtomicInteger businessCalls = new AtomicInteger();
        AtomicReference<Throwable> decodingFailure = new AtomicReference<>();
        HandlerBinding<JsonNode> binding = new HandlerBinding<>("json", CAPABILITY, mapper::readTree,
                (parameters, execution) -> businessCalls.incrementAndGet());
        WindJobWorker worker = worker(server, binding, (context, failure) -> decodingFailure.set(failure));
        try {
            worker.start();
            JobRun run = trigger(server, binding.handlerKey(), "{\"account\":\"sensitive-parameter\"");
            await(() -> server.findRun(run.runId()).state() == JobRunState.FAILED);

            List<ExecutionAttempt> attempts = attempts(server, run);
            assertEquals(1, attempts.size());
            assertEquals(ExecutionAttemptState.FAILED, attempts.getFirst().state());
            assertEquals(0, businessCalls.get());
            assertInstanceOf(JacksonException.class, decodingFailure.get());
            assertFalse(attempts.getFirst().detail().contains("sensitive-parameter"));
        } finally {
            shutdown(worker);
        }
    }

    @Test
    void testExplicitUnconfirmedDecoderFailureKeepsUnknownFact() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(30));
        AtomicInteger businessCalls = new AtomicInteger();
        HandlerBinding<String> binding = new HandlerBinding<>("unknown", CAPABILITY, value -> {
            throw new WindJobFailureException(WindJobFailureException.Kind.UNCONFIRMED, "sensitive-unknown");
        }, (parameters, execution) -> businessCalls.incrementAndGet());
        WindJobWorker worker = worker(server, binding);
        try {
            worker.start();
            JobRun run = trigger(server, binding.handlerKey(), "input");
            await(() -> server.findRun(run.runId()).state() == JobRunState.UNKNOWN);

            List<ExecutionAttempt> attempts = attempts(server, run);
            assertEquals(1, attempts.size());
            assertEquals(ExecutionAttemptState.UNCONFIRMED, attempts.getFirst().state());
            assertTrue(work(server, run).unresolvedExecution());
            assertEquals(JobRunState.UNKNOWN, server.findRun(run.runId()).state());
            assertEquals(0, businessCalls.get());
            assertFalse(attempts.getFirst().detail().contains("sensitive-unknown"));
        } finally {
            shutdown(worker);
        }
    }

    @Test
    void testTemporaryBusinessFailureStillRetriesAndPreservesHistory() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(30));
        AtomicInteger entered = new AtomicInteger();
        List<String> processed = new CopyOnWriteArrayList<>();
        HandlerBinding<String> binding = new HandlerBinding<>("business", CAPABILITY, value -> value, (parameters, execution) -> {
            if (entered.incrementAndGet() == 1) {
                throw new IllegalStateException("temporary-before-write");
            }
            processed.add(parameters);
        });
        WindJobWorker worker = worker(server, binding);
        try {
            worker.start();
            JobRun run = trigger(server, binding.handlerKey(), "record-1");
            await(() -> server.findRun(run.runId()).state() == JobRunState.SUCCEEDED);

            assertEquals(List.of(ExecutionAttemptState.FAILED, ExecutionAttemptState.SUCCEEDED),
                    attempts(server, run).stream().map(ExecutionAttempt::state).toList());
            assertEquals(List.of("record-1"), processed);
        } finally {
            shutdown(worker);
        }
    }

    @Test
    void testLocalDiagnosticReceivesOriginalFailureAndExecutionIdentity() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(30));
        IllegalStateException cause = new IllegalStateException("sensitive-downstream");
        WindJobFailureException failure = new WindJobFailureException(WindJobFailureException.Kind.NON_RETRYABLE,
                "sensitive-business", cause);
        AtomicReference<JobContext> observedContext = new AtomicReference<>();
        AtomicReference<Throwable> observedFailure = new AtomicReference<>();
        HandlerBinding<String> binding = new HandlerBinding<>("diagnostic", CAPABILITY, value -> value,
                (parameters, execution) -> { throw failure; });
        WindJobWorker worker = worker(server, binding, (context, error) -> {
            observedContext.set(context);
            observedFailure.set(error);
        });
        try {
            worker.start();
            JobRun run = trigger(server, binding.handlerKey(), "input");
            await(() -> server.findRun(run.runId()).state() == JobRunState.FAILED);

            List<ExecutionAttempt> attempts = attempts(server, run);
            assertEquals(1, attempts.size());
            assertSame(failure, observedFailure.get());
            assertSame(cause, observedFailure.get().getCause());
            JobContext context = observedContext.get();
            assertEquals(run.jobKey(), context.jobKey());
            assertEquals(run.runId(), context.runId());
            assertEquals(work(server, run).workItemId(), context.shardRunId());
            assertEquals(attempts.getFirst().attemptId(), context.attemptId());
            assertEquals(1, context.attemptNumber());
            assertEquals(run.scheduledAt(), context.scheduledAt());
            assertFalse(attempts.getFirst().detail().contains("sensitive"));
        } finally {
            shutdown(worker);
        }
    }

    @Test
    void testDiagnosticFailureDoesNotChangeBusinessResultOrPreventReport() throws Exception {
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(30));
        AtomicInteger observed = new AtomicInteger();
        HandlerBinding<String> binding = new HandlerBinding<>("broken-diagnostic", CAPABILITY, value -> value,
                (parameters, execution) -> {
                    throw new WindJobFailureException(WindJobFailureException.Kind.UNCONFIRMED, "sensitive-business");
                });
        WindJobWorker worker = worker(server, binding, (context, error) -> {
            observed.incrementAndGet();
            throw new IllegalStateException("sensitive-diagnostic");
        });
        try {
            worker.start();
            JobRun run = trigger(server, binding.handlerKey(), "input");
            await(() -> server.findRun(run.runId()).state() == JobRunState.UNKNOWN);

            List<ExecutionAttempt> attempts = attempts(server, run);
            assertEquals(1, observed.get());
            assertEquals(1, attempts.size());
            assertEquals(ExecutionAttemptState.UNCONFIRMED, attempts.getFirst().state());
            assertTrue(work(server, run).unresolvedExecution());
            assertFalse(attempts.getFirst().detail().contains("sensitive"));
        } finally {
            shutdown(worker);
        }
    }

    private WindJobWorker worker(WindJobServer server, HandlerBinding<?> binding) {
        return new WindJobWorker(server, "billing", "failure-worker", List.of(binding), 1,
                Duration.ofMillis(10), Duration.ofSeconds(1), Duration.ofMillis(10));
    }

    private WindJobWorker worker(WindJobServer server, HandlerBinding<?> binding, BiConsumer<JobContext, Throwable> observer) {
        return new WindJobWorker(server, "billing", "failure-worker", List.of(binding), 1,
                Duration.ofMillis(10), Duration.ofSeconds(1), Duration.ofMillis(10), Duration.ofSeconds(10), observer);
    }

    private JobRun trigger(WindJobServer server, String handlerKey, String parameters) {
        JobKey key = new JobKey("billing", handlerKey);
        ExecutionPolicy policy = new ExecutionPolicy(3, RecoveryMode.AFTER_FAILURE, Duration.ZERO, Duration.ofMinutes(1), null);
        server.createJob(key, handlerKey, parameters, policy, JobDefinitionState.ENABLED);
        return server.triggerJob(key, "trigger", null);
    }

    private JobWorkItem work(WindJobServer server, JobRun run) {
        return server.queryWorkItems(run.runId(), null, 10).getFirst();
    }

    private List<ExecutionAttempt> attempts(WindJobServer server, JobRun run) {
        return server.queryAttempts(work(server, run).workItemId(), 0, 10);
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < until) {
            if (condition.getAsBoolean()) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(10);
        }
        fail("正式执行结果未在期限内收敛");
    }

    private static void shutdown(WindJobWorker worker) throws InterruptedException {
        worker.shutdown(Duration.ofSeconds(1));
        assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
    }
}
