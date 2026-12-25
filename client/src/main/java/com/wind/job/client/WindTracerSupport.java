package com.wind.job.client;

import com.wind.trace.WindTraceContext;
import com.wind.trace.WindTracer;
import org.jspecify.annotations.NullMarked;

import java.util.Map;

/**
 * {@code wind-tracer} 可选依赖桥接器。仅在确认类路径存在 {@code com.wind.trace.WindTracer} 后加载，
 * 通过 JDK 25 {@link ScopedValue} 绑定尝试 {@code traceId} 与 {@code wind.job.*} 上下文变量，并原样透传受检异常。
 */
@NullMarked
final class WindTracerSupport {

    private WindTracerSupport() {
    }

    static void executeInScope(String traceId, Map<String, Object> variables,
                               WindJobExecutionInterceptor.Chain chain) throws Exception {
        WindTraceContext traceContext = WindTraceContext.withTrace(traceId, variables);
        Throwable[] captured = new Throwable[1];
        WindTracer.TRACER.runWithContext(traceContext, () -> {
            try {
                chain.proceed();
            } catch (Throwable failure) {
                captured[0] = failure;
            }
        });
        Throwable failure = captured[0];
        if (failure == null) {
            return;
        }
        if (failure instanceof Exception exception) {
            throw exception;
        }
        if (failure instanceof Error error) {
            throw error;
        }
        throw new IllegalStateException("未知异常类型", failure);
    }
}
