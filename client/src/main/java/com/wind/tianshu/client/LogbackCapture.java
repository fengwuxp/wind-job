package com.wind.tianshu.client;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.LoggerFactory;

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
        } catch (RuntimeException | LinkageError ex) {
            // 不向同一个日志器递归报告采集失败。
            if (failed.compareAndSet(false, true)) {
                addError("天枢日志采集已停止", ex);
            }
        }
    }

    @Override
    public void close() {
        root.detachAppender(this);
        stop();
    }
}
