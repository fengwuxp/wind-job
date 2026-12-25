package com.wind.job.client;

import com.wind.job.core.WindJob;
import com.wind.job.core.WindJobHandler;
import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.definition.WindJobTrigger;
import com.wind.job.core.exception.WindJobException;
import com.wind.job.core.protocol.JobRegistration;
import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.core.protocol.WindTransportAuthenticator;
import com.wind.job.core.protocol.WorkerRegisterRequest;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.support.CronExpression;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 嵌入业务应用进程的单个 Worker 生命周期协调门面。
 *
 * <p>内部四组件正交职责边界：
 * <ul>
 *   <li>{@link WindWorkerTransport}：专注协议通信、多副本故障切换与 K8s L4 长连接周期轮换（零 Netty 依赖）；</li>
 *   <li>{@code WorkerHeartbeatSession}：负责首次注册与后台指数退避自愈、单调递增心跳续租、增量日志限流打包与失联本地自围栏；</li>
 *   <li>{@code WorkerPollLoop}：基于 {@code capacity} 并发信号量按空闲槽位串行长轮询，并将授予的分片派发至业务执行器；</li>
 *   <li>{@code ShardExecution}：维护单次领取代次的执行状态、两段式协作停止与线程中断保护、以及 {@link Throwable} 兜底堆栈归档。</li>
 * </ul>
 *
 * <p>同一处理器实例可被并发调用，业务必须自行保证外部副作用幂等；实例调用 {@link #close()} 后不可复用。
 */
@NullMarked
public final class WindJobWorker implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(WindJobWorker.class);

    private final WorkerRegisterRequest registration;
    private final WindWorkerTransport transport;
    private final WorkerHeartbeatSession session;
    private final WorkerPollLoop polls;
    private final Duration shutdownAwaitTimeout;
    private final WindJobLogCollector logCollector;
    private final ThreadLocal<AttemptLogBuffer> activeLogs = new ThreadLocal<>();
    private final ExecutorService executor;
    private final boolean ownsExecutor;

    private @Nullable AutoCloseable capture;
    private boolean started;
    private boolean stopping;

    private WindJobWorker(Builder builder) {
        this.registration = builder.registration();
        this.shutdownAwaitTimeout = builder.shutdownAwaitTimeout;
        this.logCollector = builder.logCollector;
        this.transport = builder.resolveTransport();
        this.session = new WorkerHeartbeatSession(transport, registration, builder.heartbeatInterval);
        this.ownsExecutor = builder.executor == null;
        this.executor = builder.resolveExecutor();
        this.polls = new WorkerPollLoop(transport, registration, session, builder.pollWait, executor,
                builder.handlers, builder.interceptors, activeLogs);
    }

    /**
     * 为一个应用构造 Worker（默认命名空间为 {@code default}，可通过 {@link Builder#namespace(String)} 指定）。
     *
     * @param serverUrls 逗号分隔的调度服务地址
     * @param appCode    应用编码，最多 256 字符
     * @return 当前进程独占的构建器
     */
    public static Builder builder(String serverUrls, String appCode) {
        return new Builder(serverUrls, appCode);
    }

    /**
     * 首次注册遇通信失败或服务端暂不可用时转入后台重试，注册成功后才领取分片。重复启动无副作用。
     *
     * @throws WindJobException      注册被明确拒绝或首次请求被中断
     * @throws IllegalStateException 已关闭
     */
    public synchronized void start() {
        if (stopping) {
            throw new IllegalStateException("已关闭的 Worker 不可重新启动");
        }
        if (started) {
            return;
        }
        session.start();
        capture = TraceLogInterceptor.attach(logCollector, activeLogs);
        polls.start();
        started = true;
    }

    /**
     * 获取当前 Worker 所属的命名空间标识。
     *
     * @return 命名空间标识
     */
    public String getNamespace() {
        return registration.namespace();
    }

    /**
     * 获取当前 Worker 进程在命名空间与应用内的唯一节点标识。
     *
     * @return 节点标识
     */
    public String getWorkerId() {
        return registration.workerId();
    }

    /**
     * 判断当前 Worker 是否已启动、未进入停机且持有有效的服务端注册会话。
     *
     * @return 会话已就绪可参与分片领取时返回 {@code true}
     */
    public synchronized boolean isRegistered() {
        return started && !stopping && session.isRegistered();
    }

    /**
     * 停止拉取并等待本地任务排空，超时后归还租约并中断仍在运行的业务线程。
     * 只关闭 Worker 自建的执行器，调用方注入的线程池始终由调用方管理。
     */
    @Override
    public synchronized void close() {
        if (stopping) {
            return;
        }
        stopping = true;
        polls.stop(shutdownAwaitTimeout);
        session.close();
        if (ownsExecutor) {
            executor.shutdownNow();
        }
        transport.close();
        if (capture != null) {
            try {
                capture.close();
            } catch (Exception | LinkageError ex) {
                LOG.debug("移除日志采集器失败", ex);
            }
        }
    }

    /**
     * 汇集进程配置，构建时冻结处理器及代码定义。构建器限单线程使用。
     */
    public static final class Builder {

        private final String serverUrls;
        private final String appCode;
        private final Map<String, WindJobHandler> handlers = new LinkedHashMap<>();
        private final List<WindJobExecutionInterceptor> interceptors = new ArrayList<>();

        private String namespace = ProtocolPreconditions.DEFAULT_NAMESPACE;
        private @Nullable String workerId;
        private int capacity = 4;
        private boolean virtualThreads = true;
        private @Nullable ExecutorService executor;
        private Duration rotationInterval = ServerConnection.DEFAULT_ROTATION;
        private Set<String> activeProfiles = Set.of();
        private Duration pollWait = Duration.ofSeconds(30);
        private @Nullable Duration heartbeatInterval;
        private Duration shutdownAwaitTimeout = Duration.ofSeconds(30);
        private WindTransportAuthenticator authenticator = new WindTransportAuthenticator.Noop();
        private WindJobLogCollector logCollector = WindJobLogCollector.autoDetect();
        private @Nullable WindWorkerTransport transport;

        private Builder(String serverUrls, String appCode) {
            this.serverUrls = serverUrls;
            this.appCode = identifier(appCode, "appCode", 256);
        }

        /**
         * 指定当前 Worker 注册与领取分片所属的命名空间（缺省为 {@code default}）。
         *
         * @param namespace 命名空间标识（1..64 个 {@code [A-Za-z0-9._-]} 字符，禁止 {@code .} 与 {@code ..}）
         * @return 当前构建器
         * @throws IllegalArgumentException 命名空间格式非法
         */
        public Builder namespace(String namespace) {
            this.namespace = ProtocolPreconditions.requireNamespace(namespace);
            return this;
        }

        /**
         * 按处理器声明的名称注册。仅实现 WindJob 时才同步定义。
         *
         * @param handler 支持并发调用的业务处理器
         * @return 当前构建器
         * @throws IllegalArgumentException 名称重复、空白或超过 256 字符
         */
        public Builder handler(WindJobHandler handler) {
            String name = identifier(handler.getName(), "handlerName", 256);
            if (handlers.putIfAbsent(name, handler) != null) {
                throw new IllegalArgumentException("处理器名称重复 " + name);
            }
            return this;
        }

        /**
         * 注册业务拦截器，排在框架追踪与日志拦截器之后。
         *
         * @param interceptor 可并发执行的拦截器
         * @return 当前构建器
         */
        public Builder interceptor(WindJobExecutionInterceptor interceptor) {
            interceptors.add(interceptor);
            return this;
        }

        /**
         * 替换或关闭分片尝试增量日志采集器（默认 {@link WindJobLogCollector#autoDetect()}，可通过 {@link WindJobLogCollector#noop()} 关闭）。
         *
         * @param logCollector 日志采集扩展实现
         * @return 当前构建器
         */
        public Builder logCollector(WindJobLogCollector logCollector) {
            this.logCollector = logCollector;
            return this;
        }

        /**
         * 设置启动环境。与代码任务忽略列表有交集时仅跳过定义同步。
         *
         * @param activeProfiles 生效的环境名集合
         * @return 当前构建器
         */
        public Builder activeProfiles(Set<String> activeProfiles) {
            this.activeProfiles = Set.copyOf(activeProfiles);
            return this;
        }

        /**
         * 设置并发上限，默认 4。
         *
         * @param capacity 最大在途分片数
         * @return 当前构建器
         * @throws IllegalArgumentException 容量不是正数
         */
        public Builder capacity(int capacity) {
            if (capacity < 1) {
                throw new IllegalArgumentException("capacity 必须大于 0");
            }
            this.capacity = capacity;
            return this;
        }

        /**
         * 选择自建业务执行器的线程类型。默认每个分片使用独立虚拟线程，关闭后使用固定平台线程池。
         *
         * @param virtualThreads 是否使用虚拟线程，外部执行器优先
         * @return 当前构建器
         */
        public Builder virtualThreads(boolean virtualThreads) {
            this.virtualThreads = virtualThreads;
            return this;
        }

        /**
         * 指定外部业务执行器。仍按 capacity 限制在途分片，Worker 关闭时不会关闭该执行器。
         *
         * @param executor 由调用方维护的可用线程池，拒绝派发时应抛出异常
         * @return 当前构建器
         */
        public Builder executor(ExecutorService executor) {
            this.executor = executor;
            return this;
        }

        /**
         * 设置默认 HTTP 传输的连接池轮换周期，默认三分钟。已提交请求可正常结束。
         *
         * @param interval 正时长
         * @return 当前构建器
         * @throws IllegalArgumentException 周期不是正数
         */
        public Builder connectionRotationInterval(Duration interval) {
            if (interval.isNegative() || interval.isZero()) {
                throw new IllegalArgumentException("连接轮换周期必须为正");
            }
            this.rotationInterval = interval;
            return this;
        }

        /**
         * 指定进程身份。未设置时使用随机 UUID。
         *
         * @param workerId 命名空间与应用内唯一的进程标识，重启后应更换
         * @return 当前构建器
         * @throws IllegalArgumentException 标识空白或超过 448 字符
         */
        public Builder workerId(String workerId) {
            this.workerId = identifier(workerId, "workerId", ProtocolPreconditions.MAX_WORKER_ID_LENGTH);
            return this;
        }

        /**
         * 允许比服务端建议值更频繁地续租。
         *
         * @param interval 心跳间隔上限，至少一毫秒
         * @return 当前构建器
         * @throws IllegalArgumentException 间隔小于一毫秒
         */
        public Builder heartbeatInterval(Duration interval) {
            if (interval.toMillis() < 1) {
                throw new IllegalArgumentException("心跳间隔至少为一毫秒");
            }
            this.heartbeatInterval = interval;
            return this;
        }

        /**
         * 设置一次长轮询的等待时间。
         *
         * @param wait 非负时长，默认 30 秒
         * @return 当前构建器
         * @throws IllegalArgumentException 等待时间为负
         */
        public Builder pollWait(Duration wait) {
            if (wait.isNegative()) {
                throw new IllegalArgumentException("轮询时间不能为负");
            }
            this.pollWait = wait;
            return this;
        }

        /**
         * 设置停机排空上限。
         *
         * @param timeout 非负时长，零表示立即归还
         * @return 当前构建器
         * @throws IllegalArgumentException 时长为负
         */
        public Builder shutdownAwaitTimeout(Duration timeout) {
            if (timeout.isNegative()) {
                throw new IllegalArgumentException("排空时间不能为负");
            }
            this.shutdownAwaitTimeout = timeout;
            return this;
        }

        /**
         * 向默认 HTTP 传输注入凭证。
         *
         * @param authenticator 凭证提供方
         * @return 当前构建器
         */
        public Builder authenticator(WindTransportAuthenticator authenticator) {
            this.authenticator = authenticator;
            return this;
        }

        /**
         * 替换默认 HTTP 传输。自定义传输自行处理凭证，由当前 Worker 独占并负责关闭。
         *
         * @param transport 并发安全的传输端口
         * @return 当前构建器
         */
        public Builder transport(WindWorkerTransport transport) {
            this.transport = transport;
            return this;
        }

        /**
         * 冻结当前配置并分配执行资源，调用 start 后才对外注册。
         *
         * @return 未启动的 Worker
         * @throws IllegalArgumentException 缺少处理器、代码定义非法或出现重复任务
         */
        public WindJobWorker build() {
            return new WindJobWorker(this);
        }

        private WindWorkerTransport resolveTransport() {
            if (transport != null) {
                return transport;
            }
            return new HttpWorkerTransport(serverUrls, authenticator, rotationInterval);
        }

        private ExecutorService resolveExecutor() {
            if (executor != null) {
                return executor;
            }
            if (virtualThreads) {
                return Executors.newVirtualThreadPerTaskExecutor();
            }
            return Executors.newFixedThreadPool(capacity,
                    Thread.ofPlatform().name("wind-job-exec-", 0).daemon(true).factory());
        }

        private WorkerRegisterRequest registration() {
            if (executor != null && executor.isShutdown()) {
                throw new IllegalArgumentException("外部执行器已关闭");
            }
            Map<String, JobRegistration> jobs = new LinkedHashMap<>();
            for (WindJobHandler handler : handlers.values()) {
                if (handler instanceof WindJob job && Collections.disjoint(job.getIgnoreProfiles(), activeProfiles)) {
                    WindJobDefinition definition = job.toJobDefinition();
                    validate(definition);
                    JobRegistration entry = new JobRegistration(definition, job.isOverwrite());
                    if (jobs.putIfAbsent(entry.definition().jobCode(), entry) != null) {
                        throw new IllegalArgumentException("代码任务编码重复 " + entry.definition().jobCode());
                    }
                }
            }
            String processId = workerId;
            if (processId == null) {
                processId = UUID.randomUUID().toString();
            }
            return new WorkerRegisterRequest(namespace, appCode, processId, handlers.keySet(), capacity,
                    List.copyOf(jobs.values()));
        }

        /**
         * 在访问调度中心前校验处理器存在性及内置 Cron 表达式语法（固定周期、手动模式与分片上限已由值对象构造器守护）。
         *
         * @param definition 当前环境需要同步的代码定义
         * @throws IllegalArgumentException 处理器未注册或 Cron 表达式不合法
         */
        private void validate(WindJobDefinition definition) {
            if (!handlers.containsKey(definition.handlerName())) {
                throw new IllegalArgumentException("代码任务未声明对应处理器 " + definition.handlerName());
            }
            WindJobTrigger trigger = definition.trigger();
            if (WindJobTrigger.TYPE_CRON.equals(trigger.type())) {
                CronExpression.parse(trigger.expression());
            }
        }

        private static String identifier(String value, String field, int limit) {
            if (value.isBlank() || value.codePointCount(0, value.length()) > limit) {
                throw new IllegalArgumentException(field + " 不能为空白或超过 " + limit + " 字符");
            }
            return value;
        }
    }
}
