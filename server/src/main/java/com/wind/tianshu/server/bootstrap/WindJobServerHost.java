package com.wind.tianshu.server.bootstrap;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.http.WindJobHttpHandler;
import com.wind.tianshu.server.http.WindJobManagementHttpHandler;
import com.wind.tianshu.server.http.WindJobLogHttpHandler;
import com.wind.tianshu.server.logging.AttemptLogArchive;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * 单活动 Server 的监听、扫描、健康采样及资源生命周期宿主；只恢复已有文件存储。
 * Worker 与管理协议默认不鉴权，宿主面向可信内网。健康状态不代表业务任务已执行或旧 Handler 已退出。
 * HTTP 固定线程池与队列有界，饱和时 JDK 关闭新连接；调用者按原请求身份处理结果未确认。
 * 直接 Java 装配需在首次 HttpServer 初始化前设置进程级请求/响应超时与连接上限；独立 main 已配置默认值。
 *
 * @author wuxp
 * @since 2026-11-02
 */
@NullMarked
public final class WindJobServerHost implements AutoCloseable {

    private static final Duration SCAN_INTERVAL = Duration.ofSeconds(1);

    private static final Duration LEASE_DURATION = Duration.ofSeconds(30);

    private static final long HEALTH_MAX_AGE_NANOS = Duration.ofSeconds(3).toNanos();

    private static final int PAGE_SIZE = 128;

    private final EmbeddedSchedulerStore store;

    private final WindJobServer scheduler;

    private final HttpServer listener;

    private final ThreadPoolExecutor httpExecutor;

    private final ScheduledExecutorService healthExecutor;

    private final Duration shutdownTimeout;

    private final @Nullable WindJobLogHttpHandler logs;

    private volatile boolean accepting;

    private volatile boolean storageAvailable;

    private volatile long lastHealthyAt;

    private boolean listenerStarted;

    private boolean listenerStopped;

    private boolean closed;

    private WindJobServerHost(EmbeddedSchedulerStore store, HttpServer listener, WindJobServerOptions options) {
        this.store = store;
        this.listener = listener;
        this.shutdownTimeout = options.shutdownTimeout();
        this.scheduler = new WindJobServer(store, Clock.systemDefaultZone(), LEASE_DURATION);
        this.httpExecutor = new ThreadPoolExecutor(options.httpThreads(), options.httpThreads(), 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(options.httpThreads() * 4), Thread.ofPlatform().name("tianshu-http-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
        this.healthExecutor = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().name("tianshu-health").factory());
        var logOptions = options.logs();
        this.logs = logOptions == null ? null : new WindJobLogHttpHandler(new AttemptLogArchive(logOptions.directory(),
                logOptions.retention(), logOptions.maxAttemptBytes(), logOptions.maxTotalBytes(), store,
                Clock.systemDefaultZone(), JsonMapper.builder().build()));
    }

    /**
     * 恢复存储后绑定 HTTP 并启动计划/恢复扫描；启动失败回收已获得的本地资源，不清空数据。
     *
     * @param options 已校验的宿主配置
     * @return 已监听且持有数据目录的宿主
     * @throws SchedulerException 存储、端口或启动资源不可用
     */
    public static WindJobServerHost start(WindJobServerOptions options) {
        EmbeddedSchedulerStore store = EmbeddedSchedulerStore.open(options.dataDirectory(), JsonMapper.builder().build(),
                new SpringCronScheduleCalculator());
        HttpServer listener;
        try {
            listener = HttpServer.create(new InetSocketAddress(options.bindAddress(), options.port()), 128);
        } catch (IOException | RuntimeException | Error failure) {
            closeStoreOnFailure(store, failure);
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "Server 监听启动失败", failure);
        }
        WindJobServerHost host;
        try {
            host = new WindJobServerHost(store, listener, options);
        } catch (RuntimeException | Error failure) {
            listener.stop(0);
            closeStoreOnFailure(store, failure);
            throw failure;
        }
        try {
            host.startServices();
            return host;
        } catch (RuntimeException | Error failure) {
            try {
                host.close();
            } catch (RuntimeException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    private void startServices() {
        WindJobHttpHandler worker = new WindJobHttpHandler(scheduler);
        listener.setExecutor(httpExecutor);
        listener.createContext("/worker/v2/", exchange -> {
            if (!accepting) {
                respond(exchange, 503, "{\"version\":2,\"error\":\"UNAVAILABLE\"}");
                return;
            }
            worker.handle(exchange);
        });
        WindJobManagementHttpHandler management = new WindJobManagementHttpHandler(scheduler, scheduler::queryScanObservations);
        listener.createContext("/management/v1/", exchange -> {
            if (!accepting) {
                respond(exchange, 503, "{\"version\":1,\"error\":\"UNAVAILABLE\"}");
                return;
            }
            if (logs != null && WindJobLogHttpHandler.isManagementLogPath(exchange.getRequestURI().getRawPath())) {
                logs.handle(exchange);
            } else {
                management.handle(exchange);
            }
        });
        if (logs != null) {
            listener.createContext("/logs/v1/", exchange -> {
                if (!accepting) {
                    respond(exchange, 503, "{\"version\":1,\"error\":\"UNAVAILABLE\"}");
                    return;
                }
                logs.handle(exchange);
            });
        }
        listener.createContext("/health/live", exchange -> health(exchange, "/health/live", false));
        listener.createContext("/health/ready", exchange -> health(exchange, "/health/ready", true));
        listener.createContext("/", exchange -> respond(exchange, 404, "{\"status\":\"NOT_FOUND\"}"));
        // 初次真正读取成功后再对外接单，后续健康采样不在 HTTP 探针线程上执行。
        store.queryOpenRuns(null, 1);
        lastHealthyAt = System.nanoTime();
        storageAvailable = true;
        scheduler.startScheduling(SCAN_INTERVAL, PAGE_SIZE);
        scheduler.startReconciliation(SCAN_INTERVAL, PAGE_SIZE);
        healthExecutor.scheduleWithFixedDelay(this::sampleHealth, 1, 1, TimeUnit.SECONDS);
        accepting = true;
        listener.start();
        listenerStarted = true;
    }

    /**
     * @return 实际绑定地址；使用端口 0 时返回系统分配的端口，关闭后不代表仍可访问
     */
    public InetSocketAddress address() {
        return listener.getAddress();
    }

    private void sampleHealth() {
        if (!accepting) {
            return;
        }
        try {
            store.queryOpenRuns(null, 1);
            lastHealthyAt = System.nanoTime();
            storageAvailable = true;
        } catch (RuntimeException failure) {
            storageAvailable = false;
        }
    }

    private void health(HttpExchange exchange, String path, boolean readiness) throws IOException {
        if (!path.equals(exchange.getRequestURI().getRawPath())) {
            respond(exchange, 404, "{\"status\":\"NOT_FOUND\"}");
            return;
        }
        if (!"GET".equals(exchange.getRequestMethod())) {
            exchange.getResponseHeaders().set("Allow", "GET");
            respond(exchange, 405, "{\"status\":\"METHOD_NOT_ALLOWED\"}");
            return;
        }
        boolean healthy = true;
        if (readiness) {
            long age = System.nanoTime() - lastHealthyAt;
            healthy = accepting && storageAvailable && age >= 0 && age <= HEALTH_MAX_AGE_NANOS;
        }
        if (healthy) {
            respond(exchange, 200, "{\"status\":\"UP\"}");
        } else {
            respond(exchange, 503, "{\"status\":\"DOWN\"}");
        }
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        try (exchange) {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
    }

    /**
     * 先停接单和扫描，再等待本地 HTTP/健康/扫描任务退出，最后关闭存储；不取消远端业务任务。
     * 等待超时或宿主等待捕获到中断时报告 UNAVAILABLE，仍在使用的存储保持占用，可再次 close 收敛。
     * JDK HttpServer.stop 内部可能消耗中断，本方法不承诺观察到关闭期间的所有中断。
     * 预算约束线程等待，不承诺强制中断原生磁盘 I/O；存储最终关闭可能等待设备。
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        accepting = false;
        storageAvailable = false;
        long startedAt = System.nanoTime();
        long budget = shutdownTimeout.toNanos();
        scheduler.shutdownScheduling();
        scheduler.shutdownReconciliation();
        healthExecutor.shutdown();
        if (logs != null) {
            logs.shutdown();
        }
        if (!listenerStopped) {
            int delay = 0;
            if (listenerStarted) {
                delay = (int) Math.min(Integer.MAX_VALUE, remaining(startedAt, budget).toSeconds());
            }
            listener.stop(delay);
            listenerStopped = true;
        }
        httpExecutor.shutdown();
        try {
            boolean httpStopped = httpExecutor.awaitTermination(remaining(startedAt, budget).toNanos(), TimeUnit.NANOSECONDS);
            boolean healthStopped = healthExecutor.awaitTermination(remaining(startedAt, budget).toNanos(), TimeUnit.NANOSECONDS);
            boolean schedulingStopped = scheduler.awaitSchedulingTermination(remaining(startedAt, budget));
            boolean reconciliationStopped = scheduler.awaitReconciliationTermination(remaining(startedAt, budget));
            boolean logsStopped = logs == null || logs.awaitTermination(remaining(startedAt, budget));
            if (!httpStopped || !healthStopped || !schedulingStopped || !reconciliationStopped || !logsStopped) {
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "Server 本地任务尚未退出，存储仍保持占用");
            }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "Server 关闭等待被中断，存储仍保持占用", failure);
        }
        if (logs != null) {
            logs.close();
        }
        store.close();
        closed = true;
    }

    private static Duration remaining(long startedAt, long budget) {
        long elapsed = System.nanoTime() - startedAt;
        return Duration.ofNanos(Math.max(0L, budget - elapsed));
    }

    private static void closeStoreOnFailure(EmbeddedSchedulerStore store, Throwable failure) {
        try {
            store.close();
        } catch (RuntimeException closeFailure) {
            failure.addSuppressed(closeFailure);
        }
    }
}
