package com.wind.job.client;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.classic.spi.StackTraceElementProxy;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.LoggerFactory;
import org.slf4j.spi.MDCAdapter;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * 每个 Worker 在根日志器挂接一个轻量采集器，仅当执行线程存在分片缓冲时格式化并采纳日志。
 * Logback 与 {@code wind-logging} 均为可选依赖，不替换应用已有的日志配置。
 */
@NullMarked
final class LogbackCapture extends UnsynchronizedAppenderBase<ILoggingEvent> implements AutoCloseable {

    private final Logger root;
    private final Consumer<String> lineSink;
    private final Function<ILoggingEvent, String> messageFormatter;
    private final AtomicBoolean failed = new AtomicBoolean();

    static @Nullable AutoCloseable attach(Consumer<String> lineSink) {
        if (LoggerFactory.getILoggerFactory() instanceof LoggerContext context) {
            tryRegisterWindMiddlewareTag();
            return new LogbackCapture(context, lineSink, resolveMessageFormatter());
        }
        return null;
    }

    static boolean hasWindMdcAdapterOnContext() {
        if (LoggerFactory.getILoggerFactory() instanceof LoggerContext context) {
            MDCAdapter adapter = context.getMDCAdapter();
            return adapter != null && adapter.getClass().getName().startsWith("com.wind.");
        }
        return false;
    }

    private LogbackCapture(LoggerContext context, Consumer<String> lineSink,
                           Function<ILoggingEvent, String> messageFormatter) {
        this.lineSink = lineSink;
        this.messageFormatter = messageFormatter;
        this.root = context.getLogger(Logger.ROOT_LOGGER_NAME);
        setContext(context);
        start();
        root.addAppender(this);
    }

    @Override
    protected void append(ILoggingEvent event) {
        if (failed.get()) {
            return;
        }
        try {
            lineSink.accept(messageFormatter.apply(event));
            appendThrowable(lineSink, event.getThrowableProxy());
        } catch (RuntimeException | LinkageError ex) {
            // 不向同一个日志器递归报告采集失败。
            if (failed.compareAndSet(false, true)) {
                addError("璇玑日志采集已停止", ex);
            }
        }
    }

    private static void tryRegisterWindMiddlewareTag() {
        try {
            WindLoggingSupport.registerMiddlewareMapping();
        } catch (LinkageError | RuntimeException ignored) {
            // 宿主未引入 wind-logging 时静默跳过中间件标签映射。
        }
    }

    private static Function<ILoggingEvent, String> resolveMessageFormatter() {
        try {
            return WindLoggingSupport.createMaskingFormatter();
        } catch (LinkageError | RuntimeException ignored) {
            return ILoggingEvent::getFormattedMessage;
        }
    }

    private static void appendThrowable(Consumer<String> lineSink, @Nullable IThrowableProxy rootProxy) {
        if (rootProxy == null) {
            return;
        }
        Set<IThrowableProxy> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        IThrowableProxy current = rootProxy;
        boolean first = true;
        while (current != null && visited.add(current)) {
            String prefix = first ? "" : "Caused by: ";
            first = false;
            String message = current.getMessage();
            String header = message == null
                    ? prefix + current.getClassName()
                    : prefix + current.getClassName() + ": " + message;
            lineSink.accept(header);
            StackTraceElementProxy[] frames = current.getStackTraceElementProxyArray();
            if (frames != null) {
                for (StackTraceElementProxy frame : frames) {
                    lineSink.accept("\t" + frame.getSTEAsString());
                }
            }
            current = current.getCause();
        }
    }

    @Override
    public void close() {
        root.detachAppender(this);
        stop();
    }
}
