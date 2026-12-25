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

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 每个 Worker 在根日志器挂接一个采集器，只读取当前执行线程绑定的缓冲。
 * Logback 为可选依赖，不替换应用已有的日志配置。
 */
@NullMarked
final class LogbackCapture extends UnsynchronizedAppenderBase<ILoggingEvent> implements AutoCloseable {

    private final Logger root;
    private final ThreadLocal<AttemptLogBuffer> active;
    private final AtomicBoolean failed = new AtomicBoolean();

    static @Nullable AutoCloseable attach(ThreadLocal<AttemptLogBuffer> active) {
        if (LoggerFactory.getILoggerFactory() instanceof LoggerContext context) {
            return new LogbackCapture(context, active);
        }
        return null;
    }

    private LogbackCapture(LoggerContext context, ThreadLocal<AttemptLogBuffer> active) {
        this.active = active;
        this.root = context.getLogger(Logger.ROOT_LOGGER_NAME);
        setContext(context);
        start();
        root.addAppender(this);
    }

    @Override
    protected void append(ILoggingEvent event) {
        AttemptLogBuffer logs = active.get();
        if (logs == null || failed.get()) {
            return;
        }
        try {
            logs.append(event.getFormattedMessage());
            appendThrowable(logs, event.getThrowableProxy());
        } catch (RuntimeException | LinkageError ex) {
            // 不向同一个日志器递归报告采集失败。
            if (failed.compareAndSet(false, true)) {
                addError("璇玑日志采集已停止", ex);
            }
        }
    }

    private static void appendThrowable(AttemptLogBuffer logs, @Nullable IThrowableProxy rootProxy) {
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
            logs.append(header);
            StackTraceElementProxy[] frames = current.getStackTraceElementProxyArray();
            if (frames != null) {
                for (StackTraceElementProxy frame : frames) {
                    logs.append("\t" + frame.getSTEAsString());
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
