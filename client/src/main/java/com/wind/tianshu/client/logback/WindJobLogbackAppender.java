package com.wind.tianshu.client.logback;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.classic.spi.StackTraceElementProxy;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import com.wind.tianshu.client.WindJobLogs;

import java.time.Instant;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * 可选的普通 Logback 事件采集；不替换应用原有输出。
 *
 * @author wuxp
 * @since 2026-11-07
 */
public final class WindJobLogbackAppender extends UnsynchronizedAppenderBase<ILoggingEvent> implements AutoCloseable {

    private static final int MAX_TEXT_CHARACTERS = 8192;

    private final WindJobLogs logs;
    private final Level minimum;
    private final List<Attachment> attached = new ArrayList<>();
    private final ThreadLocal<Boolean> appending = new ThreadLocal<>();

    private WindJobLogbackAppender(WindJobLogs logs, Level minimum) {
        this.logs = logs;
        this.minimum = minimum;
    }

    /**
     * 仅附加自己的采集器；保留原有级别、additivity 和输出。非 additive logger 须显式列入。
     *
     * @param context 当前应用实际使用的 Logback 上下文
     * @param logs 已显式配置的采集器
     * @param minimumLevel TRACE、DEBUG、INFO、WARN 或 ERROR，不提升宿主已禁用的级别
     * @param loggerNames ROOT 或明确挂接的 logger 名称；相同事件经过多个挂接点只采集一次
     * @return 由宿主关闭的自有挂接
     */
    public static WindJobLogbackAppender install(LoggerContext context, WindJobLogs logs, String minimumLevel,
                                                  List<String> loggerNames) {
        Objects.requireNonNull(context, "日志上下文不能为空");
        Objects.requireNonNull(logs, "日志采集器不能为空");
        if (minimumLevel == null || !Set.of("TRACE", "DEBUG", "INFO", "WARN", "ERROR").contains(minimumLevel)
                || loggerNames.isEmpty() || loggerNames.stream().anyMatch(name -> name == null || name.isBlank())) {
            throw new IllegalArgumentException("采集级别或 logger 范围不合法");
        }
        WindJobLogbackAppender appender = new WindJobLogbackAppender(logs, Level.toLevel(minimumLevel));
        appender.setContext(context);
        appender.setName("tianshu-execution-logs");
        appender.start();
        for (String name : loggerNames.stream().distinct().toList()) {
            Logger logger = context.getLogger(name);
            Delegate delegate = new Delegate(appender, name);
            delegate.setContext(context);
            delegate.setName("tianshu-execution-logs-" + name);
            delegate.start();
            logger.addAppender(delegate);
            appender.attached.add(new Attachment(logger, delegate, name));
        }
        return appender;
    }

    @Override
    protected void append(ILoggingEvent event) {
        // 真实挂接使用每个 logger 的 Delegate，避免同一事件沿 logger 层级传播时重复采集。
    }

    private void appendFrom(String attachedLoggerName, ILoggingEvent event) {
        if (!logs.isCapturing() || Boolean.TRUE.equals(appending.get()) || !event.getLevel().isGreaterOrEqual(minimum)) {
            return;
        }
        if (!isNearestAttachment(attachedLoggerName, event.getLoggerName())) {
            return;
        }
        appending.set(true);
        try {
            StringBuilder text = new StringBuilder();
            boolean[] truncated = {false};
            append(text, String.valueOf(event.getFormattedMessage()), truncated);
            if (event.getThrowableProxy() != null) {
                append(text, "\n", truncated);
                appendThrowable(text, event.getThrowableProxy(), new IdentityHashMap<>(), 0, truncated);
            }
            logs.record(Instant.ofEpochMilli(event.getTimeStamp()), event.getLevel().toString(), event.getLoggerName(),
                    text.toString(), truncated[0]);
        } catch (RuntimeException unavailable) {
            logs.record(Instant.now(), "WARN", WindJobLogbackAppender.class.getName(), "日志正文无法采集", true);
        } finally {
            appending.remove();
        }
    }

    /** 幂等移除自有挂接，不关闭宿主 LoggerContext 或其他 appender。 */
    @Override
    public void close() {
        for (Attachment attachment : attached) {
            attachment.logger.detachAppender(attachment.delegate);
            attachment.delegate.stop();
        }
        stop();
    }

    private boolean isNearestAttachment(String attachedLoggerName, String eventLoggerName) {
        String nearest = null;
        for (Attachment attachment : attached) {
            String candidate = attachment.loggerName;
            boolean match = candidate.equals("ROOT") || candidate.equals(eventLoggerName)
                    || eventLoggerName.startsWith(candidate + ".");
            if (match && (nearest == null || nearest.equals("ROOT") || (!candidate.equals("ROOT") && candidate.length() > nearest.length()))) {
                nearest = candidate;
            }
        }
        return Objects.equals(nearest, attachedLoggerName);
    }

    private record Attachment(Logger logger, Delegate delegate, String loggerName) {
    }

    private static final class Delegate extends UnsynchronizedAppenderBase<ILoggingEvent> {

        private final WindJobLogbackAppender owner;
        private final String loggerName;

        private Delegate(WindJobLogbackAppender owner, String loggerName) {
            this.owner = owner;
            this.loggerName = loggerName;
        }

        @Override
        protected void append(ILoggingEvent event) {
            owner.appendFrom(loggerName, event);
        }
    }

    private static void appendThrowable(StringBuilder text, IThrowableProxy failure, IdentityHashMap<IThrowableProxy, Boolean> seen,
                                        int depth, boolean[] truncated) {
        if (failure == null) {
            return;
        }
        if (text.length() >= MAX_TEXT_CHARACTERS || depth >= 8 || seen.put(failure, true) != null) {
            truncated[0] = true;
            return;
        }
        append(text, failure.getClassName() + ": ", truncated);
        append(text, String.valueOf(failure.getMessage()), truncated);
        append(text, "\n", truncated);
        StackTraceElementProxy[] frames = failure.getStackTraceElementProxyArray();
        for (int index = 0; index < Math.min(frames.length, 32) && text.length() < MAX_TEXT_CHARACTERS; index++) {
            append(text, frames[index].toString(), truncated);
            append(text, "\n", truncated);
        }
        if (frames.length > 32) {
            truncated[0] = true;
        }
        IThrowableProxy[] suppressed = failure.getSuppressed();
        if (suppressed != null) {
            if (suppressed.length > 4) {
                truncated[0] = true;
            }
            for (int index = 0; index < Math.min(suppressed.length, 4); index++) {
                appendThrowable(text, suppressed[index], seen, depth + 1, truncated);
            }
        }
        appendThrowable(text, failure.getCause(), seen, depth + 1, truncated);
    }

    private static void append(StringBuilder text, String part, boolean[] truncated) {
        int length = Math.min(part.length(), MAX_TEXT_CHARACTERS - text.length());
        if (length < part.length()) {
            truncated[0] = true;
        }
        text.append(part, 0, length);
    }
}
