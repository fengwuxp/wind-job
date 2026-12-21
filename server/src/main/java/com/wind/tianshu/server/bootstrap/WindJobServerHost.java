package com.wind.tianshu.server.bootstrap;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.server.WindJobRuntime;
import com.wind.tianshu.server.bootstrap.WindJobServerOptions.LogOptions;
import com.wind.tianshu.server.http.WindJobHttpHandler;
import com.wind.tianshu.server.http.WindJobManagementHttpHandler;
import com.wind.tianshu.server.http.WindJobLogHttpHandler;
import com.wind.tianshu.server.logging.AttemptLogArchive;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.ShardedJobStore;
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
 * Server 的独立监听、扫描、健康采样及资源生命周期宿主；支持借入存储或恢复自有内嵌文件存储。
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

    private final Runnable releaseStore;

    private final WindJobRuntime scheduler;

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

    private WindJobServerHost(ShardedJobStore store, HttpServer listener, int httpThreads, Duration shutdownTimeout,
                              @Nullable LogOptions logOptions, Runnable releaseStore) {
        this.releaseStore = releaseStore;
        this.listener = listener;
        this.shutdownTimeout = shutdownTimeout;
        this.scheduler = new WindJobRuntime(store, Clock.systemDefaultZone(), LEASE_DURATION);
        this.httpExecutor = new ThreadPoolExecutor(httpThreads, httpThreads, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(httpThreads * 4), Thread.ofPlatform().name("tianshu-http-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
        this.healthExecutor = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().name("tianshu-health").factory());
        try {
            this.logs = createLogs(store, logOptions);
        } catch (RuntimeException | Error failure) {
            // 日志初始化尚未启动请求或扫描；回收已创建的执行器，存储和监听由启动边界回收。
            httpExecutor.shutdown();
            healthExecutor.shutdown();
            scheduler.shutdownScheduling();
            scheduler.shutdownReconciliation();
            throw failure;
        }
    }

    private static @Nullable WindJobLogHttpHandler createLogs(ShardedJobStore store, @Nullable LogOptions options) {
        if (options == null) {
            return null;
        }
        AttemptLogArchive archive = new AttemptLogArchive(options.directory(), options.retention(), options.maxAttemptBytes(),
                options.maxTotalBytes(), store, Clock.systemDefaultZone(), JsonMapper.builder().build());
        try {
            return new WindJobLogHttpHandler(archive);
        } catch (RuntimeException | Error failure) {
            try {
                archive.close();
            } catch (RuntimeException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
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
        return start(store, new InetSocketAddress(options.bindAddress(), options.port()), options.httpThreads(),
                options.shutdownTimeout(), options.logs(), store::close);
    }

    /** 兼容原 Java 宿主入口。借入的存储仍由调用方关闭。 */
    public static WindJobServerHost start(SchedulerStore borrowedStore, InetSocketAddress address, int httpThreads,
                                         Duration shutdownTimeout) {
        return start((ShardedJobStore) borrowedStore, address, httpThreads, shutdownTimeout);
    }

    /**
     * 使用调用方提供的存储启动独立监听、扫描和健康采样，不打开本地数据库或日志目录。
     * 存储及其连接池由调用方持有；启动失败或关闭宿主均不关闭存储。
     * 调用方须在宿主真实退出后才释放存储；此入口本身不保证存储具备跨节点原子性。
     *
     * @param borrowedStore 已初始化且可用的共享存储适配
     * @param address 本实例监听地址，端口 0 由系统分配
     * @param httpThreads HTTP 固定线程数，1 至 256
     * @param shutdownTimeout 等待宿主任务退出的正数预算，不强制终止设备调用
     * @return 已启动的宿主，调用方负责关闭
     * @throws SchedulerException 存储、监听或启动失败
     */
    public static WindJobServerHost start(ShardedJobStore borrowedStore, InetSocketAddress address, int httpThreads,
                                         Duration shutdownTimeout) {
        if (httpThreads < 1 || httpThreads > 256) {
            throw new IllegalArgumentException("HTTP 线程数必须在 1 至 256 之间");
        }
        if (shutdownTimeout.isNegative() || shutdownTimeout.isZero()) {
            throw new IllegalArgumentException("关闭等待预算必须为正数");
        }
        shutdownTimeout.toNanos();
        return start(borrowedStore, address, httpThreads, shutdownTimeout, null, () -> { });
    }

    // 包内组合根可移交自有存储；只有宿主本地任务实际退出后才调用释放动作。
    static WindJobServerHost start(ShardedJobStore store, InetSocketAddress address, int httpThreads,
                                           Duration shutdownTimeout, @Nullable LogOptions logOptions,
                                           Runnable releaseStore) {
        HttpServer listener;
        try {
            listener = HttpServer.create(address, 128);
        } catch (IOException | RuntimeException | Error failure) {
            releaseStoreOnFailure(releaseStore, failure);
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "Server 监听启动失败", failure);
        }
        WindJobServerHost host;
        try {
            host = new WindJobServerHost(store, listener, httpThreads, shutdownTimeout, logOptions, releaseStore);
        } catch (RuntimeException | Error failure) {
            listener.stop(0);
            releaseStoreOnFailure(releaseStore, failure);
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
        scheduler.checkStorage();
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
            scheduler.checkStorage();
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
     * 先停接单和扫描，再等待本地 HTTP/健康/扫描任务退出，最后释放自有存储；借入存储保持由调用方持有。
     * 不取消远端业务任务；关闭超时后调用方不得提前释放仍在使用的借入存储。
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
        releaseStore.run();
        closed = true;
    }

    private static Duration remaining(long startedAt, long budget) {
        long elapsed = System.nanoTime() - startedAt;
        return Duration.ofNanos(Math.max(0L, budget - elapsed));
    }

    private static void releaseStoreOnFailure(Runnable releaseStore, Throwable failure) {
        try {
            releaseStore.run();
        } catch (RuntimeException closeFailure) {
            failure.addSuppressed(closeFailure);
        }
    }
}
