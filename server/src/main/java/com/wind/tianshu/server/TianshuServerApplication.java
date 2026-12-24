package com.wind.tianshu.server;

import com.wind.tianshu.core.protocol.WindTransportAuthenticator;
import com.wind.tianshu.server.clock.DbCalibratedClock;
import com.wind.tianshu.server.clock.WindAuthoritativeClock;
import com.wind.tianshu.server.http.NettyHttpServerTransport;
import com.wind.tianshu.server.service.Scheduler;
import com.wind.tianshu.server.spi.WindJobTriggerStrategy;
import com.wind.tianshu.server.spi.WindShardAllocationStrategy;
import com.wind.tianshu.server.store.JdbcSqlDialect;
import com.wind.tianshu.server.store.Store;
import com.wind.tianshu.server.store.StoreSchema;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 一个 Server 副本的资源边界。生产默认使用数据库校准时钟，共享数据库时各副本独立触发与回收。
 */
@NullMarked
public final class TianshuServerApplication implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(TianshuServerApplication.class);
    private static final long CALIBRATION_SECONDS = 30;
    private static final long HISTORY_CHECK_MILLIS = 10_000;

    private final HikariDataSource dataSource;
    private final NettyHttpServerTransport http;
    private final ScheduledExecutorService loops;

    private TianshuServerApplication(HikariDataSource dataSource, NettyHttpServerTransport http, ScheduledExecutorService loops) {
        this.dataSource = dataSource;
        this.http = http;
        this.loops = loops;
    }

    /**
     * 以数据库时钟和启动参数声明的默认鉴权策略启动。
     *
     * @param options 监听与数据库参数
     * @return 已启动的副本，调用方负责关闭
     * @throws IOException HTTP 监听失败
     */
    public static TianshuServerApplication start(ServerOptions options) throws IOException {
        return start(options, null, options.authenticator());
    }

    /**
     * 使用外部时间基准和启动参数声明的默认鉴权策略运行，适用于可控时钟测试。
     *
     * @param options 监听与数据库参数
     * @param clock 测试时间源
     * @return 已启动的副本
     * @throws IOException HTTP 监听失败
     */
    public static TianshuServerApplication start(ServerOptions options, WindAuthoritativeClock clock) throws IOException {
        return start(options, clock, options.authenticator());
    }

    /**
     * 指定传输鉴权，保留内置触发和分配策略。
     *
     * @param options 监听与数据库参数
     * @param clock 为空时自动校准数据库时钟
     * @param authenticator 两组端点共用的鉴权规则
     * @return 已启动的副本
     * @throws IOException HTTP 监听失败
     */
    public static TianshuServerApplication start(ServerOptions options, @Nullable WindAuthoritativeClock clock,
                                                 WindTransportAuthenticator authenticator) throws IOException {
        return start(options, clock, authenticator, WindJobTriggerStrategy.withDefaults(),
                WindShardAllocationStrategy.fairLoad());
    }

    /**
     * 先初始化存储和调度时钟，再开放请求。启动失败会释放已创建的资源。
     *
     * @param options 监听与数据库参数
     * @param clock 外部时间源，为空时使用数据库校准时钟
     * @param authenticator 请求凭证检查
     * @param strategy 触发策略，所有副本需支持相同类型
     * @param allocation 分配策略
     * @return 正在服务的副本
     * @throws IOException HTTP 监听失败
     */
    public static TianshuServerApplication start(ServerOptions options, @Nullable WindAuthoritativeClock clock,
                                                 WindTransportAuthenticator authenticator, WindJobTriggerStrategy strategy,
                                                 WindShardAllocationStrategy allocation) throws IOException {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(options.jdbcUrl());
        config.setUsername(options.jdbcUser());
        config.setPassword(options.jdbcPassword());
        if (options.maxDbPoolSize() != null) {
            config.setMaximumPoolSize(options.maxDbPoolSize());
        }
        HikariDataSource dataSource = new HikariDataSource(config);
        ScheduledExecutorService loops = Executors.newScheduledThreadPool(4,
                Thread.ofPlatform().name("tianshu-loop-", 0).daemon(true).factory());
        NettyHttpServerTransport http = null;
        try {
            JdbcSqlDialect dialect = StoreSchema.initialize(dataSource);
            if (clock == null) {
                DbCalibratedClock calibrated = new DbCalibratedClock(dataSource, dialect);
                loops.scheduleWithFixedDelay(guard("校时", calibrated::recalibrate),
                        CALIBRATION_SECONDS, CALIBRATION_SECONDS, TimeUnit.SECONDS);
                clock = calibrated;
            }
            JsonMapper mapper = JsonMapper.builder().build();
            Store store = Store.create(dataSource, mapper);
            Scheduler scheduler = Scheduler.create(store, clock, options.settings(), strategy, allocation);
            int maxRequests = Math.max(256, dataSource.getMaximumPoolSize() * ServerOptions.REQUESTS_PER_CONNECTION);
            http = new NettyHttpServerTransport(options, scheduler, mapper, authenticator, dataSource,
                    maxRequests, options.allowedOrigin());
            long period = options.settings().pollCheckInterval().toMillis();
            loops.scheduleWithFixedDelay(guard("触发", scheduler.triggers()::fireDue), period, period, TimeUnit.MILLISECONDS);
            loops.scheduleWithFixedDelay(guard("回收", scheduler.reaper()::reap), period, period, TimeUnit.MILLISECONDS);
            loops.scheduleWithFixedDelay(guard("就绪探测", scheduler.broker()::probeClusterReadiness),
                    period, period, TimeUnit.MILLISECONDS);
            if (options.settings().historyRetention() != null) {
                long retentionMillis = options.settings().historyRetention().toMillis();
                long purgePeriod = Math.max(period, Math.min(retentionMillis, HISTORY_CHECK_MILLIS));
                loops.scheduleWithFixedDelay(guard("历史清理", scheduler.reaper()::purgeHistory),
                        purgePeriod, purgePeriod, TimeUnit.MILLISECONDS);
            }
            http.start();
            LOG.info("天枢服务已启动，端口 {}", http.getPort());
            return new TianshuServerApplication(dataSource, http, loops);
        } catch (IOException | RuntimeException e) {
            loops.shutdown();
            if (http != null) {
                http.close();
            }
            loops.close();
            dataSource.close();
            throw e;
        }
    }

    public int getPort() {
        return http.getPort();
    }

    /**
     * 停止新一轮调度，等待 HTTP 写回和在途调度事务完成后释放数据库连接池。
     */
    @Override
    public void close() {
        loops.shutdown();
        http.close();
        loops.close();
        dataSource.close();
    }

    /**
     * 从环境变量启动独立服务，进程退出时释放本副本的资源。
     *
     * @param args 不使用命令行参数
     * @throws IOException 端口不可用
     */
    public static void main(String[] args) throws IOException {
        TianshuServerApplication server = start(ServerOptions.fromEnvironment(System.getenv()));
        Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().unstarted(server::close));
    }

    private static Runnable guard(String name, Runnable loop) {
        return () -> {
            try {
                loop.run();
            } catch (RuntimeException e) {
                // 单轮失败不能让定时执行器永久停止后续调度。
                LOG.error("{}循环执行失败", name, e);
            }
        };
    }
}
