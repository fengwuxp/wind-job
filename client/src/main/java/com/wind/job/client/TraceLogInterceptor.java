package com.wind.job.client;

import com.wind.job.core.WindJobContext;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.slf4j.spi.MDCAdapter;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;

/**
 * 在最外层绑定尝试追踪号、命名空间、应用、任务运行分片标识与日志缓冲。
 *
 * <p>与 {@code wind-tracer} / {@code wind-logging} 的协同机制：
 * <ul>
 *   <li>当类路径存在 {@code com.wind.trace.WindTracer} 时，优先通过 JDK 25 {@link ScopedValue} 绑定 {@code WindTraceContext}（自动携带 {@code __traceId__}、{@code traceId} 与 {@code wind.job.*} 变量）；</li>
 *   <li>若宿主已安装 {@code WindMDCAdapter} 或 {@code WindTraceLogbackMdcAdapter}，日志框架直接从 {@link ScopedValue} 零拷贝读取追踪上下文，跳过 {@link ThreadLocal} {@code MDC.put}/恢复；</li>
 *   <li>若宿主仅使用标准 SLF4J {@code MDC}，则自动回退逐键写入并在 {@code finally} 中精确恢复原线程的既有键值状态。</li>
 * </ul>
 */
@NullMarked
final class TraceLogInterceptor implements WindJobExecutionInterceptor {

    static final String TRACE_ID = "traceId";
    static final String WIND_TRACE_ID = "__traceId__";
    static final String NAMESPACE = "wind.job.namespace";
    static final String APP_CODE = "wind.job.appCode";
    static final String JOB_CODE = "wind.job.jobCode";
    static final String RUN_ID = "wind.job.runId";
    static final String SHARD_INDEX = "wind.job.shardIndex";
    private static final String[] MDC_KEYS = {
            TRACE_ID, WIND_TRACE_ID, NAMESPACE, APP_CODE, JOB_CODE, RUN_ID, SHARD_INDEX
    };
    private static final Logger LOG = LoggerFactory.getLogger(TraceLogInterceptor.class);
    private static final boolean WIND_TRACER_PRESENT = isClassPresent("com.wind.trace.WindTracer");

    private final ThreadLocal<AttemptLogBuffer> active;
    private final AttemptLogBuffer logs;
    private final String namespace;
    private final String appCode;
    private final String traceId;

    TraceLogInterceptor(ThreadLocal<AttemptLogBuffer> active, AttemptLogBuffer logs,
                        String namespace, String appCode, String traceId) {
        this.active = active;
        this.logs = logs;
        this.namespace = namespace;
        this.appCode = appCode;
        this.traceId = traceId;
    }

    static @Nullable AutoCloseable attach(WindJobLogCollector collector, ThreadLocal<AttemptLogBuffer> active) {
        Consumer<String> sink = line -> {
            AttemptLogBuffer buffer = active.get();
            if (buffer != null) {
                buffer.append(line);
            }
        };
        try {
            return collector.attach(sink);
        } catch (LinkageError ex) {
            LOG.debug("当前日志后端不支持默认采集器", ex);
        } catch (RuntimeException ex) {
            LOG.warn("日志采集器初始化失败，继续执行任务", ex);
        }
        return null;
    }

    static @Nullable AutoCloseable attachDefaultLogback(Consumer<String> sink) {
        try {
            return LogbackCapture.attach(sink);
        } catch (LinkageError ex) {
            LOG.debug("当前日志后端不支持 Logback 采集", ex);
            return null;
        }
    }

    @Override
    public void intercept(WindJobContext context, Chain chain) throws Exception {
        Map<String, Object> variables = buildContextVariables(context);
        boolean useWindScopedMdc = WIND_TRACER_PRESENT && isWindMdcBridgeInstalled();
        MdcEntry[] previousEntries = null;
        if (!useWindScopedMdc) {
            previousEntries = bindNativeMdc(variables);
        }
        active.set(logs);
        try {
            if (WIND_TRACER_PRESENT) {
                WindTracerSupport.executeInScope(traceId, variables, chain);
            } else {
                chain.proceed();
            }
        } finally {
            active.remove();
            if (previousEntries != null) {
                restoreNativeMdc(previousEntries);
            }
        }
    }

    private Map<String, Object> buildContextVariables(WindJobContext context) {
        Map<String, Object> variables = new LinkedHashMap<>(8);
        variables.put(TRACE_ID, traceId);
        variables.put(WIND_TRACE_ID, traceId);
        variables.put(NAMESPACE, namespace);
        variables.put(APP_CODE, appCode);
        variables.put(JOB_CODE, context.getJobCode());
        variables.put(RUN_ID, context.getRunId());
        variables.put(SHARD_INDEX, Integer.toString(context.getShard().index()));
        return variables;
    }

    static boolean isWindMdcBridgeInstalled() {
        try {
            MDCAdapter adapter = MDC.getMDCAdapter();
            if (adapter != null && adapter.getClass().getName().startsWith("com.wind.")) {
                return true;
            }
        } catch (RuntimeException | LinkageError ignored) {
            // 忽略适配器探测异常。
        }
        try {
            return LogbackCapture.hasWindMdcAdapterOnContext();
        } catch (RuntimeException | LinkageError ignored) {
            return false;
        }
    }

    private static MdcEntry @Nullable [] bindNativeMdc(Map<String, Object> variables) {
        try {
            Map<String, @Nullable String> snapshot = MDC.getCopyOfContextMap();
            MdcEntry[] previous = new MdcEntry[MDC_KEYS.length];
            for (int i = 0; i < MDC_KEYS.length; i++) {
                previous[i] = captureEntry(snapshot, MDC_KEYS[i]);
            }
            for (String key : MDC_KEYS) {
                Object val = variables.get(key);
                if (val != null) {
                    MDC.put(key, val.toString());
                }
            }
            return previous;
        } catch (RuntimeException | LinkageError ex) {
            LOG.debug("本次执行无法绑定原生 MDC 日志上下文", ex);
            return null;
        }
    }

    private static void restoreNativeMdc(MdcEntry[] previous) {
        for (int i = 0; i < MDC_KEYS.length; i++) {
            restoreEntry(MDC_KEYS[i], previous[i]);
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

    private static boolean isClassPresent(String className) {
        try {
            Class.forName(className, false, TraceLogInterceptor.class.getClassLoader());
            return true;
        } catch (ClassNotFoundException | LinkageError absent) {
            return false;
        }
    }

    private record MdcEntry(boolean present, @Nullable String value) {
        static final MdcEntry ABSENT = new MdcEntry(false, null);
    }
}
