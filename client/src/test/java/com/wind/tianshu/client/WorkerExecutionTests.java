package com.wind.tianshu.client;

import com.wind.tianshu.core.WindJob;
import com.wind.tianshu.core.WindJobContext;
import com.wind.tianshu.core.WindJobHandler;
import com.wind.tianshu.core.WindJobShard;
import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.enums.AttemptStatus;
import com.wind.tianshu.core.exception.WindJobNonRetryableException;
import com.wind.tianshu.core.protocol.ShardAttemptId;
import com.wind.tianshu.core.protocol.ShardExecutionTask;
import com.wind.tianshu.core.protocol.WorkerCompleteRequest;
import com.wind.tianshu.core.protocol.enums.AttemptDirective;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerExecutionTests {

    private final ScheduledExecutorService timers = Executors.newSingleThreadScheduledExecutor();

    @AfterEach
    void closeTimers() {
        timers.shutdownNow();
    }

    @Test
    void testInterceptorSeesAttemptTraceAndRestoresOriginalAfterFailure() {
        List<String> observed = new ArrayList<>();
        WindJobExecutionInterceptor interceptor = (context, chain) -> {
            observed.add(MDC.get("traceId"));
            chain.proceed();
        };
        WindJobHandler handler = new Handler(context -> {
            observed.add(MDC.get("traceId"));
            throw new WindJobNonRetryableException("输入不合法");
        });
        try (MDC.MDCCloseable ignored = MDC.putCloseable("traceId", "previous")) {
            WorkerCompleteRequest result = execution().execute(handler, List.of(interceptor), new ThreadLocal<>());

            assertEquals(List.of("execution", "execution"), observed);
            assertEquals("previous", MDC.get("traceId"));
            assertEquals(AttemptStatus.FAILED, result.status());
            assertFalse(result.retryable());
        }
    }

    @Test
    void testInterceptorLinkageFailureIncludesRootCauseAndRemainsNonRetryable() {
        WindJobExecutionInterceptor broken = (context, chain) -> {
            throw new LinkageError("不可加载".repeat(2000), new ClassNotFoundException("缺少依赖"));
        };
        WorkerCompleteRequest result = execution().execute(new Handler(context -> { }), List.of(broken), new ThreadLocal<>());

        assertEquals(AttemptStatus.FAILED, result.status());
        assertFalse(result.retryable());
        assertTrue(result.errorMessage().length() <= 2048);
        assertTrue(result.errorMessage().contains("LinkageError"));
        assertTrue(result.errorMessage().contains("ClassNotFoundException: 缺少依赖"));
        assertTrue(result.errorMessage().contains("WorkerExecutionTests"));
        assertTrue(result.logs().stream().anyMatch(line -> line.contains("at com.wind.tianshu.client.WorkerExecutionTests")));
    }

    @Test
    void testBrokenErrorDiagnosticsStillSealNonRetryableFailure() {
        Error failure = new Error() {
            @Override
            public String getMessage() {
                throw new IllegalStateException("消息不可用");
            }
        };
        Handler handler = new Handler(context -> {
            throw failure;
        });
        WorkerCompleteRequest result = execution().execute(handler, List.of(), new ThreadLocal<>());
        assertEquals(AttemptStatus.FAILED, result.status());
        assertFalse(result.retryable());
        assertTrue(result.errorMessage().contains(failure.getClass().getName()));
        assertFalse(result.logs().isEmpty());
    }

    @Test
    void testVirtualMachineErrorPropagatesAfterSealingFailure() {
        ShardExecution execution = execution();
        Handler handler = new Handler(context -> {
            throw new InternalError("虚拟机异常");
        });

        assertThrows(InternalError.class, () -> execution.execute(handler, List.of(), new ThreadLocal<>()));
        WorkerCompleteRequest result = execution.returnLease();
        assertEquals(AttemptStatus.FAILED, result.status());
        assertFalse(result.retryable());
        assertTrue(result.errorMessage().contains("InternalError"));
    }

    @Test
    void testLocalConfigurationRejectsBrokenCronWithoutConnecting() {
        WindJob job = new WindJob() {
            @Override
            public String getName() {
                return "broken";
            }

            @Override
            public void configure(WindJobDefinition.Builder job) {
                job.cron("0 80 24 * * *");
            }

            @Override
            public void execute(WindJobContext context) {
                throw new AssertionError("非法定义不能执行");
            }
        };
        WindJobWorker.Builder builder = WindJobWorker.builder("http://localhost", "app").handler(job);
        assertThrows(IllegalArgumentException.class, builder::build);
    }

    @Test
    void testFencedLeaseStopsExecutionWithoutReportingAnOutcome() {
        ShardExecution execution = execution();
        AtomicBoolean stopped = new AtomicBoolean();
        WindJobHandler handler = new Handler(context -> {
            execution.apply(AttemptDirective.FENCED);
            stopped.set(context.isStopRequested());
        });

        assertNull(execution.execute(handler, List.of(), new ThreadLocal<>()));
        assertTrue(stopped.get());
        assertNull(execution.returnLease());
    }

    @Test
    void testLostHeartbeatOnlyFencesTheLeaseWhoseConfirmationExpired() throws InterruptedException {
        ShardExecution expired = new ShardExecution("app", "worker", task(), timers, 100, 25);
        ShardExecution renewed = new ShardExecution("app", "worker", task(), timers, 100, 25);
        Thread.sleep(110);
        ShardExecution fresh = new ShardExecution("app", "worker", task(), timers, 100, 25);
        renewed.apply(AttemptDirective.CONTINUE);
        expired.checkLease();
        renewed.checkLease();
        fresh.checkLease();

        assertNull(expired.returnLease());
        assertEquals(AttemptStatus.WORKER_SHUTDOWN, renewed.returnLease().status());
        assertEquals(AttemptStatus.WORKER_SHUTDOWN, fresh.returnLease().status());
    }

    @Test
    void testAttemptBudgetSurvivesIncrementalUploads() {
        AttemptLogBuffer logs = new AttemptLogBuffer();
        for (int i = 0; i < 999; i++) {
            logs.append("消息");
        }
        assertEquals(999, logs.drain().size());
        logs.append("最后一行");
        logs.append("不再追加");

        assertEquals(List.of("[TRUNCATED]"), logs.drain());
        assertTrue(logs.drain().isEmpty());
    }

    @Test
    void testShardExecutionTaskJsonRoundTrip() {
        JsonMapper mapper = JsonMapper.builder().build();
        ShardExecutionTask task = task();
        assertEquals(task, mapper.readValue(mapper.writeValueAsBytes(task), ShardExecutionTask.class));
    }

    private ShardExecution execution() {
        return new ShardExecution("app", "worker", task(), timers, 30_000, 10_000);
    }

    private static ShardExecutionTask task() {
        ShardAttemptId attemptId = new ShardAttemptId("run", 1, 2);
        return new ShardExecutionTask(attemptId, "job", "handler", Instant.EPOCH, WindJobShard.of(1, 2, "east"),
                Map.of("batch", 30), "execution");
    }

    /**
     * 将测试场景中的业务动作绑定到同一处理器名。
     */
    private record Handler(Consumer<WindJobContext> action) implements WindJobHandler {

        @Override
        public String getName() {
            return "handler";
        }

        @Override
        public void execute(WindJobContext context) {
            action.accept(context);
        }
    }
}
