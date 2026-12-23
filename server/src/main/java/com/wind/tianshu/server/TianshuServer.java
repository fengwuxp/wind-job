package com.wind.tianshu.server;

import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.server.http.HttpEndpoints;
import com.wind.tianshu.server.service.JobService;
import com.wind.tianshu.server.service.LeaseReaper;
import com.wind.tianshu.server.service.RunService;
import com.wind.tianshu.server.service.ScheduleTrigger;
import com.wind.tianshu.server.service.WorkerService;
import com.wind.tianshu.server.store.Store;
import com.wind.tianshu.server.store.StoreSchema;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.jspecify.annotations.NullMarked;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Clock;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 天枢调度服务：HTTP 接口加触发与回收两个周期循环。
 * <p>
 * Server 本身无状态，多个副本共享同一数据库即可高可用；H2 文件库只能由一个 Server 打开。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class TianshuServer implements AutoCloseable {

    private static final System.Logger LOGGER = System.getLogger(TianshuServer.class.getName());

    private final HikariDataSource dataSource;

    private final HttpServer http;

    private final ExecutorService httpExecutor;

    private final ScheduledExecutorService loops;

    private TianshuServer(HikariDataSource dataSource, HttpServer http, ExecutorService httpExecutor,
                          ScheduledExecutorService loops) {
        this.dataSource = dataSource;
        this.http = http;
        this.httpExecutor = httpExecutor;
        this.loops = loops;
    }

    /**
     * 初始化表结构并启动服务。
     *
     * @param options 启动参数
     * @param clock   时钟
     * @return 已启动的服务
     * @throws IOException 端口无法监听
     */
    public static TianshuServer start(ServerOptions options, Clock clock) throws IOException {
        HikariDataSource dataSource = dataSource(options);
        try {
            StoreSchema.initialize(dataSource);
            JsonMapper mapper = JsonMapper.builder().build();
            Store store = Store.create(dataSource, mapper);
            JobService jobs = new JobService(store, clock);
            RunService runs = new RunService(store, clock);
            WorkerService workers = new WorkerService(store, clock, options.settings());
            ScheduleTrigger trigger = new ScheduleTrigger(store, clock, options.settings());
            LeaseReaper reaper = new LeaseReaper(store, clock, options.settings());

            ExecutorService httpExecutor = Executors.newVirtualThreadPerTaskExecutor();
            HttpServer http = HttpServer.create(new InetSocketAddress(options.port()), 0);
            http.setExecutor(httpExecutor);
            HttpEndpoints.register(http, mapper, jobs, runs, workers, store, dataSource);

            ScheduledExecutorService loops = Executors.newScheduledThreadPool(2, Thread.ofPlatform()
                    .name("tianshu-loop-", 0).daemon(true).factory());
            long period = options.settings().pollCheckInterval().toMillis();
            loops.scheduleWithFixedDelay(guard("触发", trigger::fireDue), period, period, TimeUnit.MILLISECONDS);
            loops.scheduleWithFixedDelay(guard("回收", reaper::reap), period, period, TimeUnit.MILLISECONDS);
            http.start();
            LOGGER.log(System.Logger.Level.INFO, "天枢 Server 已启动，端口 " + http.getAddress().getPort());
            return new TianshuServer(dataSource, http, httpExecutor, loops);
        } catch (IOException | RuntimeException e) {
            dataSource.close();
            throw e;
        }
    }

    /**
     * @return 实际监听的端口
     */
    public int port() {
        return http.getAddress().getPort();
    }

    /**
     * 停止接收请求与周期循环，关闭数据库连接。进行中的分片由 Worker 继续执行并回报给其他副本。
     */
    @Override
    public void close() {
        loops.shutdownNow();
        http.stop(0);
        httpExecutor.shutdownNow();
        dataSource.close();
    }

    public static void main(String[] args) throws IOException {
        TianshuServer server = start(ServerOptions.fromEnvironment(System.getenv()), Clock.systemUTC());
        Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().unstarted(server::close));
    }

    private static HikariDataSource dataSource(ServerOptions options) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(options.jdbcUrl());
        config.setUsername(options.jdbcUser());
        config.setPassword(options.jdbcPassword());
        config.setPoolName("tianshu");
        return new HikariDataSource(config);
    }

    private static Runnable guard(String name, Runnable loop) {
        return () -> {
            try {
                loop.run();
            } catch (RuntimeException e) {
                // 单轮失败不影响下一轮；数据库恢复后循环自动继续。
                LOGGER.log(System.Logger.Level.WARNING, name + "循环执行失败", e);
            }
        };
    }
}
