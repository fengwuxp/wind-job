package com.wind.tianshu.client;

import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.client.http.HttpJobLogUploader;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/**
 * 执行范围内的有界日志副本；上传失败不能改变业务结果。
 *
 * @author wuxp
 * @since 2026-11-07
 */
public final class WindJobLogs implements AutoCloseable {

    private static final ScopedValue<Stream> CURRENT = ScopedValue.newInstance();
    private static final int MAX_TEXT_BYTES = 8192;
    private static final Set<String> LEVELS = Set.of("TRACE", "DEBUG", "INFO", "WARN", "ERROR");

    private final String application;
    private final UnaryOperator<String> sanitizer;
    private final HttpJobLogUploader uploader;
    private final Semaphore bytes;
    private final Semaphore streamSlots;
    private final long retryNanos;
    private final Map<String, Stream> streams = new ConcurrentHashMap<>();
    private final JsonMapper mapper = JsonMapper.builder().build();
    private final ScheduledExecutorService sender;
    private final AtomicBoolean closing = new AtomicBoolean();
    private final AtomicBoolean stopped = new AtomicBoolean();

    /** 使用有限的本地默认预算；应用仍须显式提供适用于自身正文的脱敏器。 */
    public WindJobLogs(URI serverRoot, String application, String workerId, UnaryOperator<String> sanitizer) {
        this(serverRoot, application, workerId, sanitizer, 1024 * 1024, 256, Duration.ofSeconds(2), Duration.ofSeconds(15));
    }

    /**
     * @param serverRoot 日志服务根地址
     * @param application 本应用范围
     * @param workerId 原 Worker 的规范进程 UUID
     * @param sanitizer 仅在发送线程执行；异常或 null 结果均丢弃，不上传原文
     * @param queueBytes 原始正文及每条固定开销的总预算，不等待可用空间
     * @param maxStreams 包括活动和待发送的最大流数；满时本次采集保持未知
     * @param requestTimeout 单次完整 HTTP 响应超时
     * @param retryWindow 每批固定的重试窗口，重试不延长
     */
    public WindJobLogs(URI serverRoot, String application, String workerId, UnaryOperator<String> sanitizer,
                       int queueBytes, int maxStreams, Duration requestTimeout, Duration retryWindow) {
        if (queueBytes < 1 || maxStreams < 1 || retryWindow.isNegative() || retryWindow.isZero()) {
            throw new IllegalArgumentException("日志队列、流数和重试窗口必须为正数");
        }
        this.application = application;
        this.sanitizer = Objects.requireNonNull(sanitizer, "必须显式提供日志脱敏器");
        this.retryNanos = retryWindow.toNanos();
        this.bytes = new Semaphore(queueBytes);
        this.streamSlots = new Semaphore(maxStreams);
        this.uploader = new HttpJobLogUploader(serverRoot, application, workerId, requestTimeout);
        // 第二线程只执行固定关闭截止，慢上传不能阻止连接取消；日志线程不继承业务作用域。
        this.sender = Executors.newScheduledThreadPool(2, Thread.ofPlatform().daemon(true).name("tianshu-logs-", 0).factory());
        sender.scheduleWithFixedDelay(this::flush, 0, 20, TimeUnit.MILLISECONDS);
    }

    /**
     * 包住完整业务调用及其诊断；返回值可为空，业务异常原样传播。
     * scope 退出只提交结束意图，不等待上传，也不证明业务成功。
     *
     * @param context 框架已有的执行身份
     * @param action 完整同步执行范围，派生工作须在返回前结束
     * @return 原业务返回值
     * @param <T> 业务返回类型
     */
    public <T> T capture(JobContext context, Supplier<T> action) {
        Objects.requireNonNull(action, "执行动作不能为空");
        Stream stream = new Stream(this, context.attemptId());
        synchronized (this) {
            if (closing.get() || !application.equals(context.jobKey().application()) || !streamSlots.tryAcquire()) {
                stream.discarded = true;
            } else if (streams.putIfAbsent(context.attemptId(), stream) != null) {
                streamSlots.release();
                stream.discarded = true;
            }
        }
        try {
            return ScopedValue.where(CURRENT, stream).call(action::get);
        } finally {
            synchronized (stream) {
                stream.finished = true;
            }
        }
    }

    /** @return 当前线程是否处于本采集器尚未退出的范围；不返回可变流或身份 */
    public boolean isCapturing() {
        return CURRENT.isBound() && CURRENT.get().owner == this && !CURRENT.get().finished
                && !CURRENT.get().discarded && !stopped.get();
    }

    /** 记录框架捕获的原始失败；有限展开后立即舍弃 Throwable 引用，诊断失败不替换业务异常。 */
    public void failure(Throwable failure) {
        if (!isCapturing()) {
            return;
        }
        try {
            StringBuilder text = new StringBuilder();
            boolean[] truncated = {false};
            appendFailure(text, failure, new IdentityHashMap<>(), 0, truncated);
            record(Instant.now(), "ERROR", WindJobWorker.class.getName(), text.toString(),
                    truncated[0] || text.length() >= MAX_TEXT_BYTES);
        } catch (RuntimeException unavailable) {
            record(Instant.now(), "ERROR", WindJobWorker.class.getName(), "异常正文无法采集", true);
        }
    }

    /**
     * 接收日志适配已快照的文本；范围外忽略，超限推进序号并留下可观察缺口。
     * 所有参数仅保留白名单值，不接收任意 MDC、参数对象或 Throwable。
     */
    public void record(Instant time, String level, String logger, String message, boolean truncated) {
        if (!isCapturing()) {
            return;
        }
        Stream stream = CURRENT.get();
        synchronized (stream) {
            if (stream.finished || stream.discarded || stopped.get()) {
                return;
            }
            long sequence = ++stream.sequence;
            if (stream.limited || time == null || level == null || !LEVELS.contains(level) || logger == null || message == null) {
                return;
            }
            String name = logger.substring(0, Math.min(logger.length(), 256));
            String bounded = bound(message, MAX_TEXT_BYTES);
            int reserved = 256 + name.length() * 3 + bounded.getBytes(StandardCharsets.UTF_8).length;
            if (bytes.tryAcquire(reserved)) {
                stream.events.add(new Event(sequence, time, level, name, bounded,
                        truncated || bounded.length() < message.length(), reserved));
            }
        }
    }

    /** 在提交时捕获当前范围；原范围结束后执行不会复活采集，也不自动传播其他业务上下文。 */
    public static Runnable wrap(Runnable action) {
        Objects.requireNonNull(action, "异步动作不能为空");
        if (!CURRENT.isBound()) {
            return action;
        }
        Stream stream = CURRENT.get();
        return () -> ScopedValue.where(CURRENT, stream).run(action);
    }

    /** 与 Runnable 包装相同，保留返回值及原异常。 */
    public static <T> Callable<T> wrap(Callable<T> action) {
        Objects.requireNonNull(action, "异步动作不能为空");
        if (!CURRENT.isBound()) {
            return action;
        }
        Stream stream = CURRENT.get();
        return () -> ScopedValue.where(CURRENT, stream).call(action::call);
    }

    /** 首次调用固定关闭截止；重复关闭不延长，不伪造未退出业务范围的 END。 */
    public synchronized void shutdown(Duration grace) {
        if (grace.isNegative()) {
            throw new IllegalArgumentException("日志关闭宽限不能为负数");
        }
        long nanos = grace.toNanos();
        if (!closing.compareAndSet(false, true)) {
            return;
        }
        if (nanos == 0 || streams.isEmpty()) {
            stop();
        } else {
            sender.schedule(this::stop, nanos, TimeUnit.NANOSECONDS);
        }
    }

    /** @return 发送、截止线程及 HTTP 资源是否均已真实退出；共用单次等待预算，超时不等于日志完整 */
    public boolean awaitTermination(Duration timeout) throws InterruptedException {
        long budget = timeout.toNanos();
        long startedAt = System.nanoTime();
        if (!sender.awaitTermination(budget, TimeUnit.NANOSECONDS)) {
            return false;
        }
        long remaining = Math.max(0, budget - (System.nanoTime() - startedAt));
        return uploader.awaitTermination(Duration.ofNanos(remaining));
    }

    @Override
    public void close() {
        shutdown(Duration.ZERO);
    }

    private void flush() {
        for (Stream stream : streams.values()) {
            if (stopped.get()) {
                return;
            }
            try {
                flush(stream);
            } catch (RuntimeException unavailable) {
                discard(stream);
            }
        }
        if (closing.get() && streams.isEmpty()) {
            stop();
        }
    }

    private void flush(Stream stream) {
        if (stream.pending == null) {
            stream.pending = batch(stream);
        }
        Pending pending = stream.pending;
        if (stopped.get() || pending == null || System.nanoTime() < stream.nextSend) {
            return;
        }
        if (System.nanoTime() - pending.deadline >= 0) {
            discard(stream);
            return;
        }
        int status;
        try {
            status = uploader.upload(stream.attemptId, stream.batchSequence, pending.body);
        } catch (RuntimeException unavailable) {
            stream.failures = Math.min(stream.failures + 1, 5);
            stream.nextSend = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.min(1000, 50L << stream.failures));
            return;
        }
        if (status == 200) {
            stream.acknowledged = pending.lastSequence;
            stream.batchSequence++;
            stream.pending = null;
            stream.failures = 0;
            stream.nextSend = 0;
            if (pending.finished) {
                discard(stream);
            }
        } else if (status == 429) {
            if (stream.limited) {
                // 已保留的空 END 也被明确拒绝，结束本地发送并保留服务端尾部未知。
                discard(stream);
                return;
            }
            synchronized (stream) {
                stream.limited = true;
                clearEvents(stream);
            }
            stream.prepared = null;
            stream.pending = null;
            stream.nextSend = 0;
        } else {
            discard(stream);
        }
    }

    private Pending batch(Stream stream) {
        synchronized (stream) {
            if (stream.discarded || (stream.limited && !stream.finished)) {
                return null;
            }
        }
        ObjectNode body = mapper.createObjectNode();
        ArrayNode events = body.putArray("events");
        body.put("lastSequence", Long.MAX_VALUE).put("finished", false);
        while (events.size() < 128) {
            Event event = stream.prepared;
            stream.prepared = null;
            if (event == null) {
                synchronized (stream) {
                    event = stream.events.poll();
                    if (event != null) {
                        bytes.release(event.reserved);
                    }
                }
                if (event == null) {
                    break;
                }
                try {
                    String sanitized = Objects.requireNonNull(sanitizer.apply(event.message));
                    String text = bound(sanitized, MAX_TEXT_BYTES);
                    event = new Event(event.sequence, event.time, event.level, event.logger, text,
                            event.truncated || text.length() < sanitized.length(), 0);
                } catch (RuntimeException rejected) {
                    continue;
                }
            }
            events.addObject().put("sequence", event.sequence).put("time", event.time.toString()).put("level", event.level)
                    .put("logger", event.logger).put("message", event.message).put("truncated", event.truncated);
            if (mapper.writeValueAsBytes(body).length > 65536) {
                events.remove(events.size() - 1);
                stream.prepared = event;
                break;
            }
        }
        long last;
        boolean finished;
        synchronized (stream) {
            Event next = stream.prepared;
            if (next == null) {
                next = stream.events.peek();
            }
            last = stream.sequence;
            if (next != null) {
                last = next.sequence - 1;
            }
            finished = stream.finished && next == null;
        }
        if (events.isEmpty() && last == stream.acknowledged && !finished && stream.batchSequence > 1) {
            return null;
        }
        body.put("lastSequence", last).put("finished", finished);
        return new Pending(mapper.writeValueAsBytes(body), last, finished, System.nanoTime() + retryNanos);
    }

    private void discard(Stream stream) {
        synchronized (stream) {
            stream.discarded = true;
            clearEvents(stream);
        }
        stream.pending = null;
        stream.prepared = null;
        if (streams.remove(stream.attemptId, stream)) {
            streamSlots.release();
        }
    }

    private void clearEvents(Stream stream) {
        Event event;
        while ((event = stream.events.poll()) != null) {
            bytes.release(event.reserved);
        }
    }

    private void stop() {
        if (!stopped.compareAndSet(false, true)) {
            return;
        }
        uploader.close();
        sender.shutdownNow();
        for (Stream stream : streams.values()) {
            discard(stream);
        }
    }

    private static String bound(String text, int budget) {
        int end = 0;
        int used = 0;
        while (end < text.length()) {
            int point = text.codePointAt(end);
            int size = 1;
            if (point > 0xFFFF) {
                size = 4;
            } else if (point > 0x7FF) {
                size = 3;
            } else if (point > 0x7F) {
                size = 2;
            }
            if (size > budget - used) {
                break;
            }
            used += size;
            end += Character.charCount(point);
        }
        return text.substring(0, end);
    }

    private static void appendFailure(StringBuilder text, Throwable failure, IdentityHashMap<Throwable, Boolean> seen,
                                      int depth, boolean[] truncated) {
        if (failure == null || text.length() >= MAX_TEXT_BYTES) {
            return;
        }
        if (depth >= 8 || seen.put(failure, true) != null) {
            truncated[0] = true;
            append(text, "[异常链已截断]\n");
            return;
        }
        append(text, failure.getClass().getName());
        append(text, ": ");
        append(text, String.valueOf(failure.getMessage()));
        append(text, "\n");
        StackTraceElement[] frames = failure.getStackTrace();
        for (int index = 0; index < Math.min(frames.length, 32) && text.length() < MAX_TEXT_BYTES; index++) {
            append(text, " at " + frames[index] + "\n");
        }
        if (frames.length > 32) {
            truncated[0] = true;
            append(text, "[堆栈已截断]\n");
        }
        Throwable[] suppressed = failure.getSuppressed();
        if (suppressed.length > 4) {
            truncated[0] = true;
        }
        for (int index = 0; index < Math.min(suppressed.length, 4); index++) {
            appendFailure(text, suppressed[index], seen, depth + 1, truncated);
        }
        appendFailure(text, failure.getCause(), seen, depth + 1, truncated);
    }

    private static void append(StringBuilder text, String part) {
        int count = Math.min(part.length(), MAX_TEXT_BYTES - text.length());
        text.append(part, 0, count);
    }

    /**
     * 单个执行范围及有界待发送事实；关闭线程只丢弃，不确认任何批次。
     *
     * @author wuxp
     * @since 2026-11-07
     */
    private static final class Stream {
        private final WindJobLogs owner;
        private final String attemptId;
        private final ArrayDeque<Event> events = new ArrayDeque<>();
        private long sequence;
        private volatile boolean finished;
        private volatile boolean discarded;
        private boolean limited;
        private long batchSequence = 1;
        private long acknowledged;
        private long nextSend;
        private int failures;
        private volatile Event prepared;
        private volatile Pending pending;

        private Stream(WindJobLogs owner, String attemptId) {
            this.owner = owner;
            this.attemptId = attemptId;
        }
    }

    /**
     * 已快照正文，不保留日志后端或业务参数引用。
     *
     * @author wuxp
     * @since 2026-11-07
     */
    private record Event(long sequence, Instant time, String level, String logger, String message, boolean truncated, int reserved) {
    }

    /**
     * 未确认批次字节和首次冻结截止；重试期间不可改写。
     *
     * @author wuxp
     * @since 2026-11-07
     */
    private record Pending(byte[] body, long lastSequence, boolean finished, long deadline) {
    }
}
