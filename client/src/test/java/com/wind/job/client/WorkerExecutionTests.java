package com.wind.job.client;

import com.wind.job.core.WindJob;
import com.wind.job.core.WindJobContext;
import com.wind.job.core.WindJobHandler;
import com.wind.job.core.WindJobShard;
import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.enums.AttemptStatus;
import com.wind.job.core.exception.WindJobNonRetryableException;
import com.wind.job.core.protocol.ShardAttemptId;
import com.wind.job.core.protocol.ShardExecutionTask;
import com.wind.job.core.protocol.WorkerCompleteRequest;
import com.wind.job.core.protocol.enums.AttemptDirective;
import com.wind.logging.logback.mask.MaskingMessageConverter;
import com.wind.mask.MaskRuleGroup;
import com.wind.mask.WindMasker;
import com.wind.trace.WindTracer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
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
        List<Map<String, String>> observed = new ArrayList<>();
        WindJobExecutionInterceptor interceptor = (context, chain) -> {
            assertEquals("sit", chain.namespace());
            assertEquals("app", chain.appCode());
            assertEquals(new ShardAttemptId("run", 1, 2), chain.attemptId());
            assertEquals("execution", chain.traceId());
            assertEquals("execution", WindTracer.TRACER.requireTraceId());
            assertEquals("sit", WindTracer.TRACER.getContextVariables().get("wind.job.namespace"));
            observed.add(Map.of(
                    "traceId", String.valueOf(MDC.get("traceId")),
                    "jobCode", String.valueOf(MDC.get("wind.job.jobCode")),
                    "runId", String.valueOf(MDC.get("wind.job.runId")),
                    "shardIndex", String.valueOf(MDC.get("wind.job.shardIndex"))
            ));
            chain.proceed();
        };
        WindJobHandler handler = new Handler(context -> {
            observed.add(Map.of(
                    "traceId", String.valueOf(MDC.get("traceId")),
                    "jobCode", String.valueOf(MDC.get("wind.job.jobCode")),
                    "runId", String.valueOf(MDC.get("wind.job.runId")),
                    "shardIndex", String.valueOf(MDC.get("wind.job.shardIndex"))
            ));
            throw new WindJobNonRetryableException("输入不合法");
        });
        Map<String, String> expected = Map.of(
                "traceId", "execution",
                "jobCode", "job",
                "runId", "run",
                "shardIndex", "1"
        );
        try (MDC.MDCCloseable ignoredTrace = MDC.putCloseable("traceId", "previous");
             MDC.MDCCloseable ignoredJob = MDC.putCloseable("wind.job.jobCode", "outer-job")) {
            MDC.put("wind.job.runId", null);
            MDC.remove("wind.job.shardIndex");
            try {
                WorkerCompleteRequest result = new ShardExecution("sit", "app", "worker", task(), timers, 30_000, 10_000)
                        .execute(handler, List.of(interceptor), new ThreadLocal<>());

                assertTrue(WindTracer.TRACER.currentContext().isEmpty());
                assertEquals(List.of(expected, expected), observed);
                assertEquals("previous", MDC.get("traceId"));
                assertEquals("outer-job", MDC.get("wind.job.jobCode"));
                Map<String, String> restoredMap = MDC.getCopyOfContextMap();
                assertTrue(restoredMap.containsKey("wind.job.runId"));
                assertNull(restoredMap.get("wind.job.runId"));
                assertFalse(restoredMap.containsKey("wind.job.shardIndex"));
                assertEquals(AttemptStatus.FAILED, result.status());
                assertFalse(result.retryable());
            } finally {
                MDC.remove("wind.job.runId");
            }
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
        assertTrue(result.logs().stream().anyMatch(line -> line.contains("at com.wind.job.client.WorkerExecutionTests")));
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

    @Test
    void testWindLoggingMasksSensitiveArgumentsAndCheckedExceptionsUnwrapCleanly() throws Exception {
        MaskingMessageConverter.LOG_MASK_RULE_REGISTRY.registerRule(
                MaskRuleGroup.builder().form(CardPayload.class).of(WindMasker.ASTERISK, "cardNo").last());
        ThreadLocal<AttemptLogBuffer> activeLogs = new ThreadLocal<>();
        Logger logger = LoggerFactory.getLogger(WorkerExecutionTests.class);
        try (AutoCloseable ignored = TraceLogInterceptor.attach(WindJobLogCollector.autoDetect(), activeLogs)) {
            WindJobHandler maskingAndCheckedFailure = new WindJobHandler() {
                @Override
                public String getName() {
                    return "handler";
                }

                @Override
                public void execute(WindJobContext context) throws Exception {
                    logger.info("同步持卡人账单 {}", new CardPayload("4111222233334444"));
                    throw new IOException("上游清算通道超时");
                }
            };
            WorkerCompleteRequest result = execution().execute(maskingAndCheckedFailure, List.of(), activeLogs);
            assertEquals(AttemptStatus.FAILED, result.status());
            assertTrue(result.retryable());
            assertTrue(result.errorMessage().startsWith("java.io.IOException: 上游清算通道超时"), result.errorMessage());
            assertTrue(result.logs().stream().anyMatch(line -> line.contains("同步持卡人账单") && line.contains("******")),
                    () -> "应包含脱敏星号: " + result.logs());
            assertFalse(result.logs().stream().anyMatch(line -> line.contains("4111222233334444")),
                    () -> "敏感卡号必须经 MaskingMessageConverter 脱敏: " + result.logs());
        } finally {
            MaskingMessageConverter.LOG_MASK_RULE_REGISTRY.clearRules(CardPayload.class);
        }

        // noop 采集器不应向分片尝试缓冲写入任何日志事件
        try (AutoCloseable ignored = TraceLogInterceptor.attach(WindJobLogCollector.noop(), activeLogs)) {
            WorkerCompleteRequest silent = execution().execute(new Handler(ctx -> logger.info("不应被远程采集")),
                    List.of(), activeLogs);
            assertEquals(AttemptStatus.SUCCEEDED, silent.status());
            assertTrue(silent.logs().isEmpty());
        }
    }

    private static final class CardPayload {
        private final String cardNo;

        private CardPayload(String cardNo) {
            this.cardNo = cardNo;
        }

        public String getCardNo() {
            return cardNo;
        }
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
