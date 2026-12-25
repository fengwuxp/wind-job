package com.wind.job.client;

import com.wind.job.core.WindJobContext;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.util.Map;

/**
 * 在最外层绑定尝试追踪号、作业运行分片标识与日志缓冲，并在异常或正常返回时逐键隔离恢复原线程的 MDC。
 */
@NullMarked
final class TraceLogInterceptor implements WindJobExecutionInterceptor {

    static final String TRACE_ID = "traceId";
    static final String JOB_CODE = "wind.job.jobCode";
    static final String RUN_ID = "wind.job.runId";
    static final String SHARD_INDEX = "wind.job.shardIndex";
    private static final Logger LOG = LoggerFactory.getLogger(TraceLogInterceptor.class);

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
        MdcEntry previousTrace = MdcEntry.ABSENT;
        MdcEntry previousJob = MdcEntry.ABSENT;
        MdcEntry previousRun = MdcEntry.ABSENT;
        MdcEntry previousShard = MdcEntry.ABSENT;
        boolean mdcCaptured = false;
        try {
            Map<String, @Nullable String> snapshot = MDC.getCopyOfContextMap();
            previousTrace = captureEntry(snapshot, TRACE_ID);
            previousJob = captureEntry(snapshot, JOB_CODE);
            previousRun = captureEntry(snapshot, RUN_ID);
            previousShard = captureEntry(snapshot, SHARD_INDEX);
            mdcCaptured = true;
            MDC.put(TRACE_ID, traceId);
            MDC.put(JOB_CODE, context.getJobCode());
            MDC.put(RUN_ID, context.getRunId());
            MDC.put(SHARD_INDEX, Integer.toString(context.getShard().index()));
        } catch (RuntimeException | LinkageError ex) {
            LOG.debug("本次执行无法绑定日志上下文", ex);
        }
        active.set(logs);
        try {
            chain.proceed();
        } finally {
            active.remove();
            if (mdcCaptured) {
                restoreEntry(TRACE_ID, previousTrace);
                restoreEntry(JOB_CODE, previousJob);
                restoreEntry(RUN_ID, previousRun);
                restoreEntry(SHARD_INDEX, previousShard);
            }
        }
    }

    private static MdcEntry captureEntry(@Nullable Map<String, @Nullable String> snapshot, String key) {
        if (snapshot != null) {
            if (!snapshot.containsKey(key)) {
                return MdcEntry.ABSENT;
            }
            return new MdcEntry(true, snapshot.get(key));
        }
        String value = MDC.get(key);
        return value == null ? MdcEntry.ABSENT : new MdcEntry(true, value);
    }

    private static void restoreEntry(String key, MdcEntry previous) {
        try {
            if (previous.present()) {
                MDC.put(key, previous.value());
            } else {
                MDC.remove(key);
            }
        } catch (RuntimeException | LinkageError ex) {
            LOG.debug("恢复日志上下文键 {} 失败", key, ex);
        }
    }

    private record MdcEntry(boolean present, @Nullable String value) {
        static final MdcEntry ABSENT = new MdcEntry(false, null);
    }
}
