package com.wind.tianshu.spring.boot;

import ch.qos.logback.classic.LoggerContext;
import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobLogs;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.client.logback.WindJobLogbackAppender;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.JobContext;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.SmartLifecycle;
import org.springframework.util.ClassUtils;

import java.net.URI;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;
import java.util.function.UnaryOperator;

/**
 * 单个 Spring 上下文中的 Worker 资源所有者，启动时声明处理器，不创建服务端任务。
 * 一次停止后不能再次启动；重新接入须创建新上下文，以获得新的进程身份。
 * 停止宽限不强制中断业务。超过宽限仍保留通信资源，由唯一非守护收尾任务等待真实退出后关闭。
 * Spring 自身阶段超时后可能销毁其他业务 Bean，本类不能保证这些依赖在超时后仍可使用。
 *
 * @author wuxp
 * @since 2026-11-02
 */
@Slf4j
@NullMarked
public final class WindTianshuWorkerLifecycle implements SmartLifecycle, DisposableBean {

    private final WindTianshuProperties properties;

    private final String application;

    private final URI endpoint;

    private final List<HandlerBinding<?>> bindings;

    private final @Nullable BiConsumer<JobContext, Throwable> failureObserver;

    private final @Nullable UnaryOperator<String> logSanitizer;

    private final Object monitor = new Object();

    private final CountDownLatch startupFinished = new CountDownLatch(1);

    private final CompletableFuture<Void> terminated = new CompletableFuture<>();

    private boolean startAttempted;

    private boolean stopping;

    private volatile boolean running;

    private @Nullable HttpSchedulerClient client;

    private @Nullable WindJobWorker worker;

    private @Nullable WindJobLogs logs;

    private Runnable detachLogs = () -> { };

    /**
     * 在创建线程或 HTTP 资源之前校验实际生效配置；通常由自动装配调用。
     *
     * @param properties 已绑定的属性，不支持运行中修改
     * @param application 配置或 spring.application.name 提供的应用声明
     * @param bindings 本地绑定，标识不能重复
     */
    public WindTianshuWorkerLifecycle(WindTianshuProperties properties, @Nullable String application,
                                      List<HandlerBinding<?>> bindings) {
        this(properties, application, bindings, null);
    }

    /**
     * 使用应用提供的本地诊断出口；缺省保留 Worker 只记录执行身份与异常类型的行为。
     *
     * @param properties 已绑定的属性，不支持运行中修改
     * @param application 配置或 spring.application.name 提供的应用声明
     * @param bindings 本地绑定，标识不能重复
     * @param failureObserver 可选诊断回调，接收执行身份及原始异常；宿主负责脱敏、访问和保留策略。
     *                        回调同步且可能并发，必须快速有界；RuntimeException 不改变业务结果
     */
    public WindTianshuWorkerLifecycle(WindTianshuProperties properties, @Nullable String application,
                                      List<HandlerBinding<?>> bindings, @Nullable BiConsumer<JobContext, Throwable> failureObserver) {
        this(properties, application, bindings, failureObserver, null);
    }

    /**
     * 可选采集日志；原诊断回调与日志上传分别保持，日志失败不改变业务回报。
     *
     * @param properties 本上下文配置；开启 logs 时要求应用实际使用 Logback
     * @param application 应用声明
     * @param bindings 本地处理器绑定
     * @param failureObserver 可选本地诊断回调，语义与旧构造器相同
     * @param logSanitizer 开启采集时必须显式提供，发送线程执行；失败不回退原文
     */
    public WindTianshuWorkerLifecycle(WindTianshuProperties properties, @Nullable String application,
                                      List<HandlerBinding<?>> bindings, @Nullable BiConsumer<JobContext, Throwable> failureObserver,
                                      @Nullable UnaryOperator<String> logSanitizer) {
        this.properties = properties;
        this.application = application(application);
        this.endpoint = endpoint(properties.serverUri());
        this.failureObserver = failureObserver;
        this.logSanitizer = logSanitizer;
        if (properties.logs().enabled()) {
            if (logSanitizer == null) {
                throw new IllegalArgumentException("开启日志采集必须提供 windTianshuLogSanitizer 脱敏器");
            }
            if (!ClassUtils.isPresent("ch.qos.logback.classic.LoggerContext", getClass().getClassLoader())) {
                throw new IllegalArgumentException("开启日志采集需要应用使用 Logback");
            }
            LogbackSupport.validateProvider();
        }
        if (properties.capacity() < 1 || properties.capacity() > 128) {
            throw new IllegalArgumentException("Worker 容量必须在 1 至 128 之间");
        }
        duration(properties.requestTimeout(), false);
        duration(properties.pollInterval(), false);
        duration(properties.renewInterval(), false);
        duration(properties.safetyMargin(), true);
        duration(properties.statusInterval(), false);
        duration(properties.shutdownGrace(), false);
        if (bindings.isEmpty()) {
            throw new IllegalArgumentException("Worker 至少需要一个本地处理器绑定");
        }
        Set<String> names = new HashSet<>();
        for (HandlerBinding<?> binding : bindings) {
            if (!names.add(binding.handlerKey())) {
                throw new IllegalArgumentException("处理器绑定标识重复");
            }
        }
        this.bindings = List.copyOf(bindings);
    }

    /**
     * 声明全部处理器后开始领取；首次声明失败时停止自有资源并使上下文启动失败。
     * 已运行时重复启动无副作用，停止后须新建上下文。
     */
    @Override
    public void start() {
        WindJobWorker created;
        synchronized (monitor) {
            if (running && !stopping) {
                return;
            }
            if (startAttempted || stopping) {
                throw new IllegalStateException("Worker 生命周期只允许启动一次");
            }
            startAttempted = true;
            try {
                HttpSchedulerClient transport = new HttpSchedulerClient(endpoint, application, properties.requestTimeout());
                client = transport;
                if (logSanitizer != null && properties.logs().enabled()) {
                    logs = new WindJobLogs(endpoint.resolve("/"), application, transport.workerId(), logSanitizer);
                    detachLogs = LogbackSupport.install(logs, properties.logs());
                }
                if (failureObserver == null) {
                    created = new WindJobWorker(transport, application, transport.workerId(), bindings, properties.capacity(),
                            properties.pollInterval(), properties.renewInterval(), properties.safetyMargin(), properties.statusInterval(), logs);
                } else {
                    created = new WindJobWorker(transport, application, transport.workerId(), bindings, properties.capacity(),
                            properties.pollInterval(), properties.renewInterval(), properties.safetyMargin(), properties.statusInterval(), failureObserver, logs);
                }
            } catch (RuntimeException | Error failure) {
                startupFinished.countDown();
                beginStop();
                try {
                    awaitStopped();
                } catch (RuntimeException closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
                throw failure;
            }
            worker = created;
            running = true;
        }
        try {
            created.start();
        } catch (RuntimeException | Error failure) {
            // 先释放启动完成信号，收尾任务才能安全关闭仍可能用于声明的客户端。
            startupFinished.countDown();
            beginStop();
            try {
                awaitStopped();
            } catch (RuntimeException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        } finally {
            startupFinished.countDown();
        }
    }

    /**
     * 启动声明和排空中仍为 true；仅在 Worker、日志发送真实退出且 HTTP 客户端关闭后为 false。
     */
    @Override
    public boolean isRunning() {
        return running;
    }

    /**
     * 本生命周期不参与 Spring 的暂停后复用；新上下文才建立新的执行实例。
     */
    @Override
    public boolean isPauseable() {
        return false;
    }

    /**
     * 停止领取并异步等待真实退出。callback 仅在 Worker、日志及自有通信资源关闭后执行。
     * 宽限后只诊断未退出，不提前调用 callback；Spring 阶段等待另由宿主配置。
     */
    @Override
    public void stop(Runnable callback) {
        terminated.thenRun(callback);
        beginStop();
    }

    /**
     * 在本地宽限内等待，超时或中断报告 UNAVAILABLE；后台收尾继续持有资源，可再次等待。
     */
    @Override
    public void stop() {
        beginStop();
        awaitStopped();
    }

    /**
     * 启动失败或上下文销毁也走相同收尾，不通过独立客户端 Bean 提前关闭在途通信。
     */
    @Override
    public void destroy() {
        stop();
    }

    private void beginStop() {
        synchronized (monitor) {
            if (stopping) {
                return;
            }
            stopping = true;
            WindJobWorker active = worker;
            HttpSchedulerClient transport = client;
            if (active == null && transport == null && logs == null) {
                startupFinished.countDown();
                running = false;
                terminated.complete(null);
                return;
            }
            if (active != null) {
                active.shutdown(properties.shutdownGrace());
            }
            ExecutorService cleanup = Executors.newSingleThreadExecutor(Thread.ofPlatform().name("tianshu-worker-stop").factory());
            cleanup.execute(() -> finishStop(active, transport, cleanup));
        }
    }

    private void finishStop(@Nullable WindJobWorker active, @Nullable HttpSchedulerClient transport, ExecutorService cleanup) {
        long startedAt = System.nanoTime();
        boolean interrupted = false;
        boolean warned = false;
        boolean logsClosing = false;
        try {
            while (true) {
                try {
                    boolean startupDone = startupFinished.await(1, TimeUnit.SECONDS);
                    boolean workerDone = startupDone && (active == null || active.awaitTermination(Duration.ofSeconds(1)));
                    if (workerDone) {
                        if (!logsClosing) {
                            detachLogs.run();
                            if (logs != null) {
                                logs.shutdown(properties.shutdownGrace());
                            }
                            logsClosing = true;
                        }
                        if (logs == null || logs.awaitTermination(Duration.ofSeconds(1))) {
                            if (transport != null) {
                                transport.close();
                            }
                            running = false;
                            terminated.complete(null);
                            return;
                        }
                    }
                } catch (InterruptedException interruption) {
                    // 中断收尾线程不能证明业务已经退出；继续保留资源，结束时恢复中断标志。
                    interrupted = true;
                }
                if (!warned && System.nanoTime() - startedAt >= properties.shutdownGrace().toNanos()) {
                    warned = true;
                    log.warn("天枢 Worker 关闭宽限已过，业务、日志或通信仍未退出，application={}", application);
                }
            }
        } catch (RuntimeException | Error failure) {
            terminated.completeExceptionally(failure);
            log.error("天枢 Worker 收尾失败，不能确认资源已退出，application={}", application, failure);
        } finally {
            cleanup.shutdown();
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void awaitStopped() {
        try {
            terminated.get(properties.shutdownGrace().toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "Worker 关闭等待被中断，资源仍待收尾", failure);
        } catch (TimeoutException failure) {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "Worker 仍未退出，资源仍由收尾任务持有", failure);
        } catch (ExecutionException failure) {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "Worker 收尾失败", failure.getCause());
        }
    }

    private static String application(@Nullable String value) {
        if (value == null || value.isEmpty() || value.length() > 256) {
            throw new IllegalArgumentException("必须配置有效的天枢应用标识或 spring.application.name");
        }
        for (int index = 0; index < value.length(); index++) {
            char character = value.charAt(index);
            if (character < 33 || character > 126) {
                throw new IllegalArgumentException("应用标识必须使用可见 ASCII 字符且不能包含空格");
            }
        }
        return value;
    }

    private static URI endpoint(@Nullable URI server) {
        if (server == null) {
            throw new IllegalArgumentException("必须配置 wind.tianshu.server-uri");
        }
        boolean http = "http".equals(server.getScheme()) || "https".equals(server.getScheme());
        String path = server.getRawPath();
        boolean rootPath = path == null || path.isEmpty() || path.equals("/");
        if (!http || server.getHost() == null || server.getPort() > 65535 || !rootPath
                || server.getUserInfo() != null || server.getRawQuery() != null || server.getRawFragment() != null) {
            throw new IllegalArgumentException("Server 地址必须是无凭据、查询和片段的 HTTP 根地址");
        }
        return server.resolve("/worker/v2/");
    }

    private static void duration(Duration value, boolean allowZero) {
        if (value.isNegative() || (!allowZero && value.isZero())) {
            throw new IllegalArgumentException("Worker 时间配置必须为正数，安全余量可为零");
        }
        value.toNanos();
    }

    /** 只在明确启用后加载此类，缺少可选 Logback 不影响原 Worker 路径。 */
    private static final class LogbackSupport {

        private static void validateProvider() {
            if (!(LoggerFactory.getILoggerFactory() instanceof LoggerContext)) {
                throw new IllegalArgumentException("开启日志采集需要应用实际使用 Logback provider");
            }
        }

        private static Runnable install(WindJobLogs logs, WindTianshuProperties.Logs properties) {
            var context = (LoggerContext) LoggerFactory.getILoggerFactory();
            WindJobLogbackAppender appender = WindJobLogbackAppender.install(context, logs,
                    properties.minimumLevel(), properties.loggerNames());
            return appender::close;
        }
    }
}
