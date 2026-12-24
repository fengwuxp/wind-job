package com.wind.tianshu.client;

import com.wind.tianshu.core.WindJobContext;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * 在最外层绑定尝试标识与日志缓冲，并在异常或正常返回时恢复原线程的 MDC。
 */
@NullMarked
final class TraceLogInterceptor implements WindJobExecutionInterceptor {

    private static final Logger LOG = LoggerFactory.getLogger(TraceLogInterceptor.class);
    private static final String TRACE_ID = "traceId";

    private final ThreadLocal<AttemptLogBuffer> active;
    private final AttemptLogBuffer logs;
    private final String traceId;

    TraceLogInterceptor(ThreadLocal<AttemptLogBuffer> active, AttemptLogBuffer logs, String traceId) {
        this.active = active;
        this.logs = logs;
        this.traceId = traceId;
    }

    static @Nullable AutoCloseable attach(ThreadLocal<AttemptLogBuffer> active) {
        try {
            return LogbackCapture.attach(active);
        } catch (LinkageError ex) {
            LOG.debug("当前日志后端不支持 Logback 采集", ex);
        } catch (RuntimeException ex) {
            LOG.warn("日志采集初始化失败，继续执行任务", ex);
        }
        return null;
    }

    @Override
    public void intercept(WindJobContext context, Chain chain) throws Exception {
        String previous = null;
        try {
            previous = MDC.get(TRACE_ID);
            MDC.put(TRACE_ID, traceId);
            active.set(logs);
        } catch (RuntimeException | LinkageError ex) {
            LOG.debug("本次执行无法绑定日志上下文", ex);
        }
        try {
            chain.proceed();
        } finally {
            active.remove();
            restore(previous);
        }
    }

    private static void restore(@Nullable String previous) {
        try {
            if (previous == null) {
                MDC.remove(TRACE_ID);
            } else {
                MDC.put(TRACE_ID, previous);
            }
        } catch (RuntimeException | LinkageError ex) {
            LOG.debug("恢复日志上下文失败", ex);
        }
    }
}
