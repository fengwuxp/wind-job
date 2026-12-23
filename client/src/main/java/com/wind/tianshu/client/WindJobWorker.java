package com.wind.tianshu.client;

import com.wind.tianshu.WindJobHandler;
import com.wind.tianshu.exception.WindJobCancelledException;
import com.wind.tianshu.exception.WindJobNonRetryableException;
import com.wind.tianshu.protocol.CompleteRequest;
import com.wind.tianshu.protocol.ExecutionOutcome;
import com.wind.tianshu.protocol.HeartbeatRequest;
import com.wind.tianshu.protocol.HeartbeatResponse;
import com.wind.tianshu.protocol.PollRequest;
import com.wind.tianshu.protocol.PollResponse;
import com.wind.tianshu.protocol.ShardAssignment;
import com.wind.tianshu.protocol.ShardRef;
import com.wind.tianshu.protocol.WorkerApi;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * 嵌入业务应用的 Worker：长轮询领取分片、调用处理器、回报结果，并周期发送心跳续租和接收取消。
 * <p>
 * 业务只需注册处理器；领取、续租、重试回报与优雅停止由 Worker 负责。
 *
 * <pre>{@code
 * WindJobWorker worker = WindJobWorker.builder("http://tianshu:8080", "order")
 *         .handler("settle", context -> settle(context.shardIndex(), context.shardTotal()))
 *         .build();
 * worker.start();
 * }</pre>
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class WindJobWorker implements AutoCloseable {

    private static final System.Logger LOGGER = System.getLogger(WindJobWorker.class.getName());

    private static final Duration RETRY_DELAY = Duration.ofSeconds(1);

    private final String app;

    private final String workerId;

    private final int capacity;

    private final Map<String, WindJobHandler> handlers;

    private final Duration heartbeatInterval;

    private final Duration pollWait;

    private final Duration shutdownTimeout;

    private final ServerConnection server;

    private final Map<String, ShardExecution> running = new ConcurrentHashMap<>();

    private final Semaphore slots;

    private final ExecutorService executor;

    private final ScheduledExecutorService heartbeats;

    private volatile boolean stopping;

    private @Nullable Thread poller;

    private WindJobWorker(Builder builder) {
        this.app = builder.app;
        this.workerId = builder.workerId == null ? defaultWorkerId(builder.app) : builder.workerId;
        this.capacity = builder.capacity;
        this.handlers = Map.copyOf(builder.handlers);
        this.heartbeatInterval = builder.heartbeatInterval;
        this.pollWait = builder.pollWait;
        this.shutdownTimeout = builder.shutdownTimeout;
        this.server = new ServerConnection(builder.servers, JsonMapper.builder().build());
        this.slots = new Semaphore(capacity);
        this.executor = Executors.newFixedThreadPool(capacity, Thread.ofPlatform().name("tianshu-job-", 0).factory());
        this.heartbeats = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().name("tianshu-heartbeat")
                .daemon(true).factory());
    }

    /**
     * @param serverUrls Server 地址，多个以逗号分隔
     * @param app        应用名称
     * @return 构建器
     */
    public static Builder builder(String serverUrls, String app) {
        return new Builder(serverUrls, app);
    }

    /**
     * 先发送一次心跳声明处理器，再开始领取。
     */
    public synchronized void start() {
        if (poller != null) {
            throw new IllegalStateException("Worker 已启动");
        }
        heartbeats.scheduleWithFixedDelay(this::heartbeat, 0, heartbeatInterval.toMillis(), TimeUnit.MILLISECONDS);
        poller = Thread.ofVirtual().name("tianshu-poller").start(this::pollLoop);
        LOGGER.log(System.Logger.Level.INFO, "天枢 Worker 已启动：" + workerId + "，处理器 " + handlers.keySet());
    }

    /**
     * @return 本进程的 Worker 标识
     */
    public String workerId() {
        return workerId;
    }

    /**
     * 优雅停止：不再领取新分片，等待进行中的执行最多 {@code shutdownTimeout}；超时后通知处理器取消，
     * 再等待一个心跳间隔。仍未结束的执行由 Server 在租约到期后按结果未知处理。
     */
    @Override
    public void close() {
        stopping = true;
        Thread current = poller;
        if (current != null) {
            current.interrupt();
        }
        executor.shutdown();
        try {
            if (!executor.awaitTermination(shutdownTimeout.toMillis(), TimeUnit.MILLISECONDS)) {
                running.values().forEach(ShardExecution::cancel);
                executor.awaitTermination(heartbeatInterval.toMillis(), TimeUnit.MILLISECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            executor.shutdownNow();
            heartbeats.shutdownNow();
        }
    }

    private void pollLoop() {
        while (!stopping) {
            int acquired = 0;
            try {
                slots.acquire();
                acquired = 1 + slots.drainPermits();
                PollResponse response = server.call(WorkerApi.POLL,
                        new PollRequest(app, workerId, handlers.keySet(), acquired, pollWait.toMillis()),
                        PollResponse.class, pollWait.plusSeconds(10));
                for (ShardAssignment assignment : response.assignments()) {
                    dispatch(assignment);
                    acquired--;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (IOException | RuntimeException e) {
                LOGGER.log(System.Logger.Level.WARNING, "领取分片失败，稍后重试：" + e.getMessage());
                sleepQuietly(RETRY_DELAY);
            } finally {
                slots.release(acquired);
            }
        }
    }

    private void dispatch(ShardAssignment assignment) {
        ShardExecution execution = new ShardExecution(assignment);
        // 先登记再执行，保证下一次心跳一定上报这次执行，Server 才不会把它当作未送达而收回。
        running.put(key(assignment.ref()), execution);
        try {
            executor.execute(() -> {
                try {
                    execute(execution);
                } finally {
                    running.remove(key(assignment.ref()));
                    slots.release();
                }
            });
        } catch (RuntimeException e) {
            // 停止过程中线程池已拒绝新任务：不执行，由 Server 收回。
            running.remove(key(assignment.ref()));
            slots.release();
        }
    }

    private void execute(ShardExecution execution) {
        ShardAssignment assignment = execution.assignment();
        WindJobHandler handler = handlers.get(assignment.handler());
        ExecutionOutcome outcome;
        boolean retryable = false;
        String error = null;
        try {
            if (handler == null) {
                throw new WindJobNonRetryableException("本进程未注册处理器：" + assignment.handler());
            }
            handler.execute(execution);
            outcome = execution.isCancelled() ? ExecutionOutcome.CANCELLED : ExecutionOutcome.SUCCEEDED;
        } catch (WindJobCancelledException e) {
            outcome = ExecutionOutcome.CANCELLED;
        } catch (WindJobNonRetryableException e) {
            outcome = ExecutionOutcome.FAILED;
            error = describe(e);
        } catch (Exception e) {
            outcome = ExecutionOutcome.FAILED;
            retryable = true;
            error = describe(e);
            LOGGER.log(System.Logger.Level.WARNING, "分片执行失败：" + assignment.jobName() + "#"
                    + assignment.shardIndex() + "，运行 " + assignment.runId(), e);
        }
        report(new CompleteRequest(workerId, assignment.ref(), outcome, retryable, error));
    }

    /**
     * 回报结果，失败时重试；重试期间该执行仍在心跳中上报，租约不会到期。
     */
    private void report(CompleteRequest request) {
        Instant giveUpAt = Instant.now().plus(heartbeatInterval.multipliedBy(3));
        while (true) {
            try {
                int status = server.status(WorkerApi.COMPLETE, request, Duration.ofSeconds(10));
                if (status == 409) {
                    LOGGER.log(System.Logger.Level.INFO, "回报已过期，Server 已将分片交给其他执行：" + request.shard());
                }
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (IOException | RuntimeException e) {
                if (Instant.now().isAfter(giveUpAt)) {
                    LOGGER.log(System.Logger.Level.ERROR, "回报失败，放弃重试，Server 将按结果未知处理：" + request.shard(), e);
                    return;
                }
                sleepQuietly(RETRY_DELAY);
            }
        }
    }

    private void heartbeat() {
        List<ShardRef> refs = running.values().stream().map(execution -> execution.assignment().ref()).toList();
        try {
            HeartbeatResponse response = server.call(WorkerApi.HEARTBEAT,
                    new HeartbeatRequest(app, workerId, handlers.keySet(), capacity, refs), HeartbeatResponse.class,
                    Duration.ofSeconds(10));
            for (ShardRef ref : response.cancel()) {
                ShardExecution execution = running.get(key(ref));
                if (execution != null && execution.attempt() == ref.attemptNo()) {
                    execution.cancel();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException e) {
            LOGGER.log(System.Logger.Level.WARNING, "心跳失败：" + e.getMessage());
        }
    }

    private static String describe(Exception e) {
        return e.getClass().getName() + ": " + e.getMessage();
    }

    private static String key(ShardRef ref) {
        return ref.runId() + "#" + ref.shardIndex();
    }

    private static void sleepQuietly(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String defaultWorkerId(String app) {
        String host;
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            host = "unknown";
        }
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String id = app + "@" + host.replaceAll("[^A-Za-z0-9.-]", "-") + ":" + ProcessHandle.current().pid() + ":"
                + suffix;
        return id.length() <= 160 ? id : id.substring(id.length() - 160);
    }

    /**
     * {@link WindJobWorker} 构建器。
     */
    public static final class Builder {

        private final List<URI> servers;

        private final String app;

        private final Map<String, WindJobHandler> handlers = new LinkedHashMap<>();

        private int capacity = 4;

        private @Nullable String workerId;

        private Duration heartbeatInterval = Duration.ofSeconds(10);

        private Duration pollWait = Duration.ofSeconds(30);

        private Duration shutdownTimeout = Duration.ofSeconds(30);

        private Builder(String serverUrls, String app) {
            this.servers = Arrays.stream(serverUrls.split(","))
                    .map(String::trim)
                    .filter(url -> !url.isEmpty())
                    .map(URI::create)
                    .toList();
            this.app = Objects.requireNonNull(app, "app");
        }

        /**
         * 注册处理器。名称需与任务配置中的 {@code handler} 一致，只能包含字母、数字、点、下划线和连字符。
         *
         * @param name    处理器名称
         * @param handler 处理器
         * @return 构建器
         */
        public Builder handler(String name, WindJobHandler handler) {
            if (handlers.putIfAbsent(name, Objects.requireNonNull(handler, "handler")) != null) {
                throw new IllegalArgumentException("处理器名称重复：" + name);
            }
            return this;
        }

        /**
         * @param capacity 最大并发执行数，默认 4
         * @return 构建器
         */
        public Builder capacity(int capacity) {
            if (capacity < 1) {
                throw new IllegalArgumentException("capacity 必须大于 0");
            }
            this.capacity = capacity;
            return this;
        }

        /**
         * @param workerId Worker 标识，默认由应用名、主机名、进程号与随机后缀组成
         * @return 构建器
         */
        public Builder workerId(String workerId) {
            this.workerId = workerId;
            return this;
        }

        /**
         * @param heartbeatInterval 心跳间隔，必须与 Server 配置一致，默认 10s
         * @return 构建器
         */
        public Builder heartbeatInterval(Duration heartbeatInterval) {
            this.heartbeatInterval = heartbeatInterval;
            return this;
        }

        /**
         * @param pollWait 长轮询等待时长，默认 30s
         * @return 构建器
         */
        public Builder pollWait(Duration pollWait) {
            this.pollWait = pollWait;
            return this;
        }

        /**
         * @param shutdownTimeout 停止时等待进行中执行的时长，默认 30s
         * @return 构建器
         */
        public Builder shutdownTimeout(Duration shutdownTimeout) {
            this.shutdownTimeout = shutdownTimeout;
            return this;
        }

        public WindJobWorker build() {
            if (handlers.isEmpty()) {
                throw new IllegalStateException("至少注册一个处理器");
            }
            return new WindJobWorker(this);
        }
    }
}
