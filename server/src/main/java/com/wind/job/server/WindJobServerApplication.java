package com.wind.job.server;

import com.wind.job.core.protocol.WindTransportAuthenticator;
import com.wind.job.server.clock.DbCalibratedClock;
import com.wind.job.server.clock.WindAuthoritativeClock;
import com.wind.job.server.http.NettyHttpServerTransport;
import com.wind.job.server.observability.AsyncAlertDispatcher;
import com.wind.job.server.observability.HttpWebhookAlertNotifier;
import com.wind.job.server.observability.ServerMetrics;
import com.wind.job.server.service.Scheduler;
import com.wind.job.server.spi.WindJobAlertNotifier;
import com.wind.job.server.spi.WindJobTriggerStrategy;
import com.wind.job.server.spi.WindShardAllocationStrategy;
import com.wind.job.server.store.H2SqlDialect;
import com.wind.job.server.store.JdbcSqlDialect;
import com.wind.job.server.store.Store;
import com.wind.job.server.store.StoreSchema;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.URI;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 单个无状态璇玑（Wind Job）Server 副本的生命周期与资源宿主入口。
 *
 * <p>架构职责与启停不变量：
 * <ul>
 *   <li><b>无主对等多副本</b>：生产默认单副本搭配内嵌 H2 文件库，高可用部署下多个对等副本共享同一 MySQL 8 库，依靠数据库校准时钟（{@link DbCalibratedClock}）与乐观条件更新协同触发、分配和回收，无需注册中心或选主；</li>
 *   <li><b>启动就绪顺序</b>：先幂等初始化表结构、完成首次权威校时、启动事务提交后异步告警派发器（{@link AsyncAlertDispatcher}）与后台调度循环，最后绑定开启 Netty 4.2 + 受限 JDK 25 虚拟线程 HTTP 监听；</li>
 *   <li><b>优雅停机排空</b>：{@link #close()} 先停止新一轮后台调度循环，随后关闭 HTTP 接入（以 {@code 200 {"tasks":[]}} 结清挂起长轮询并等待在途事务完成），排空异步告警队列后最后释放 HikariCP 连接池。</li>
 * </ul>
 */
@NullMarked
public final class WindJobServerApplication implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(WindJobServerApplication.class);
    private static final long CALIBRATION_SECONDS = 30;
    private static final long HISTORY_CHECK_MILLIS = 10_000;

    private final HikariDataSource dataSource;
    private final NettyHttpServerTransport http;
    private final ScheduledExecutorService loops;
    private final AsyncAlertDispatcher alerts;

    private WindJobServerApplication(HikariDataSource dataSource, NettyHttpServerTransport http,
                                     ScheduledExecutorService loops, AsyncAlertDispatcher alerts) {
        this.dataSource = dataSource;
        this.http = http;
        this.loops = loops;
        this.alerts = alerts;
    }

    /**
     * 以数据库时钟、启动参数声明的默认鉴权与默认告警策略启动。
     *
     * @param options 监听与数据库参数
     * @return 已启动的副本，调用方负责关闭
     * @throws IOException HTTP 监听失败
     */
    public static WindJobServerApplication start(ServerOptions options) throws IOException {
        return start(options, null, options.authenticator());
    }

    /**
     * 使用外部时间基准和启动参数声明的默认鉴权策略运行，适用于可控时钟测试。
     *
     * @param options 监听与数据库参数
     * @param clock   测试时间源
     * @return 已启动的副本
     * @throws IOException HTTP 监听失败
     */
    public static WindJobServerApplication start(ServerOptions options, WindAuthoritativeClock clock) throws IOException {
        return start(options, clock, options.authenticator());
    }

    /**
     * 指定传输鉴权，保留内置触发、分配和启动参数声明的告警策略。
     *
     * @param options       监听与数据库参数
     * @param clock         为空时自动校准数据库时钟
     * @param authenticator 端点共用的鉴权规则
     * @return 已启动的副本
     * @throws IOException HTTP 监听失败
     */
    public static WindJobServerApplication start(ServerOptions options, @Nullable WindAuthoritativeClock clock,
                                                 WindTransportAuthenticator authenticator) throws IOException {
        return start(options, clock, authenticator, WindJobTriggerStrategy.withDefaults(),
                WindShardAllocationStrategy.fairLoad());
    }

    /**
     * 指定传输鉴权、触发策略与分片分配策略，按启动参数装配默认告警策略。
     *
     * @param options       监听与数据库参数
     * @param clock         外部时间源，为空时使用数据库校准时钟
     * @param authenticator 请求凭证检查
     * @param strategy      触发策略，所有副本需支持相同类型
     * @param allocation    分配策略
     * @return 正在服务的副本
     * @throws IOException HTTP 监听失败
     */
    public static WindJobServerApplication start(ServerOptions options, @Nullable WindAuthoritativeClock clock,
                                                 WindTransportAuthenticator authenticator, WindJobTriggerStrategy strategy,
                                                 WindShardAllocationStrategy allocation) throws IOException {
        return start(options, clock, authenticator, strategy, allocation, null);
    }

    /**
     * 先初始化存储、调度时钟与异步告警队列，再开放请求。启动失败会释放已创建的资源。
     *
     * @param options       监听与数据库参数
     * @param clock         外部时间源，为空时使用数据库校准时钟
     * @param authenticator 请求凭证检查
     * @param strategy      触发策略，所有副本需支持相同类型
     * @param allocation    分配策略
     * @param alertNotifier 自定义异常终态告警通知器，为空时根据 {@link ServerOptions#alertWebhookUrl()} 装配
     * @return 正在服务的副本
     * @throws IOException HTTP 监听失败
     */
    public static WindJobServerApplication start(ServerOptions options, @Nullable WindAuthoritativeClock clock,
                                                 WindTransportAuthenticator authenticator, WindJobTriggerStrategy strategy,
                                                 WindShardAllocationStrategy allocation,
                                                 @Nullable WindJobAlertNotifier alertNotifier) throws IOException {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(options.jdbcUrl());
        config.setUsername(options.jdbcUser());
        config.setPassword(options.jdbcPassword());
        config.setConnectionTimeout(5_000L);
        config.setValidationTimeout(2_000L);
        config.setKeepaliveTime(60_000L);
        if (options.maxDbPoolSize() != null) {
            config.setMaximumPoolSize(options.maxDbPoolSize());
        }
        HikariDataSource dataSource = new HikariDataSource(config);
        ScheduledExecutorService loops = Executors.newScheduledThreadPool(4,
                Thread.ofPlatform().name("wind-job-loop-", 0).daemon(true).factory());
        AsyncAlertDispatcher alerts = null;
        NettyHttpServerTransport http = null;
        try {
            JdbcSqlDialect dialect = StoreSchema.initialize(dataSource);
            if (dialect instanceof H2SqlDialect && options.jdbcUrl().startsWith("jdbc:h2:file:")) {
                LOG.warn("当前使用本地 H2 文件库，仅限单 Server 副本部署；多副本高可用必须共享同一 MySQL 8 库");
            }
            DbCalibratedClock calibrated = null;
            if (clock == null) {
                calibrated = new DbCalibratedClock(dataSource, dialect);
                clock = calibrated;
            }
            ServerMetrics metrics = new ServerMetrics(clock);
            if (calibrated != null) {
                loops.scheduleWithFixedDelay(
                        guard("校时", ServerMetrics.LoopName.CLOCK_CALIBRATION, metrics, calibrated::recalibrate),
                        CALIBRATION_SECONDS, CALIBRATION_SECONDS, TimeUnit.SECONDS);
            }
            JsonMapper mapper = JsonMapper.builder().build();
            WindJobAlertNotifier resolvedNotifier = alertNotifier;
            if (resolvedNotifier == null) {
                resolvedNotifier = resolveAlertNotifier(options, mapper);
            }
            alerts = new AsyncAlertDispatcher(resolvedNotifier, metrics);
            Store store = Store.create(dataSource, mapper);
            Scheduler scheduler = Scheduler.create(store, clock, options.settings(), strategy, allocation, metrics, alerts);
            int maxRequests = Math.max(256, dataSource.getMaximumPoolSize() * ServerOptions.REQUESTS_PER_CONNECTION);
            http = new NettyHttpServerTransport(options, scheduler, mapper, authenticator, dataSource,
                    maxRequests, options.allowedOrigin(), clock);
            long period = options.settings().pollCheckInterval().toMillis();
            loops.scheduleWithFixedDelay(
                    guard("触发", ServerMetrics.LoopName.TRIGGER_SCAN, metrics, scheduler.triggers()::fireDue),
                    period, period, TimeUnit.MILLISECONDS);
            loops.scheduleWithFixedDelay(
                    guard("回收", ServerMetrics.LoopName.LEASE_REAPER, metrics, scheduler.reaper()::reap),
                    period, period, TimeUnit.MILLISECONDS);
            loops.scheduleWithFixedDelay(
                    guard("就绪探测", ServerMetrics.LoopName.READINESS_PROBE, metrics, scheduler.broker()::probeClusterReadiness),
                    period, period, TimeUnit.MILLISECONDS);
            if (options.settings().historyRetention() != null) {
                long retentionMillis = options.settings().historyRetention().toMillis();
                long purgePeriod = Math.max(period, Math.min(retentionMillis, HISTORY_CHECK_MILLIS));
                loops.scheduleWithFixedDelay(
                        guard("历史清理", ServerMetrics.LoopName.HISTORY_PURGE, metrics, scheduler.reaper()::purgeHistory),
                        purgePeriod, purgePeriod, TimeUnit.MILLISECONDS);
            }
            http.start();
            LOG.info("璇玑服务已启动，端口 {}", http.getPort());
            return new WindJobServerApplication(dataSource, http, loops, alerts);
        } catch (IOException | RuntimeException e) {
            loops.shutdown();
            if (http != null) {
                http.close();
            }
            loops.close();
            if (alerts != null) {
                alerts.close();
            }
            dataSource.close();
            throw e;
        }
    }

    public int getPort() {
        return http.getPort();
    }

    /**
     * 停止新一轮调度，等待 HTTP 写回、在途调度事务与异步告警排空完成后释放数据库连接池。
     */
    @Override
    public void close() {
        loops.shutdown();
        http.close();
        loops.close();
        alerts.close();
        dataSource.close();
    }

    /**
     * 从环境变量启动独立服务，进程退出时释放本副本的资源。
     *
     * @param args 不使用命令行参数
     * @throws IOException 端口不可用
     */
    public static void main(String[] args) throws IOException {
        WindJobServerApplication server = start(ServerOptions.fromEnvironment(System.getenv()));
        Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().unstarted(server::close));
    }

    private static WindJobAlertNotifier resolveAlertNotifier(ServerOptions options, JsonMapper mapper) {
        URI webhookUrl = options.alertWebhookUrl();
        if (webhookUrl == null) {
            return WindJobAlertNotifier.noop();
        }
        return new HttpWebhookAlertNotifier(webhookUrl, options.alertWebhookSecret(), mapper);
    }

    private static Runnable guard(String name, ServerMetrics.LoopName metricLoop, ServerMetrics metrics, Runnable loop) {
        return () -> {
            try {
                loop.run();
            } catch (RuntimeException e) {
                metrics.recordLoopFailure(metricLoop);
                // 单轮失败不能让定时执行器永久停止后续调度。
                LOG.error("{}循环执行失败", name, e);
            }
        };
    }
}
