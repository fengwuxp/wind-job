package com.wind.tianshu.server.bootstrap;

import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import org.jspecify.annotations.NullMarked;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Path;

/**
 * 单活动 Server 进程入口。init 初始化新库，serve 恢复已有库；upgrade 显式升级关闭的旧库副本。
 * 提供 Worker 与最小管理 HTTP，不启用认证或自动任务导入，进程外访问范围由部署环境保证。
 *
 * @author wuxp
 * @since 2026-11-02
 */
@NullMarked
public final class WindJobServerApplication {

    private static final System.Logger LOGGER = System.getLogger(WindJobServerApplication.class.getName());

    private WindJobServerApplication() {
    }

    /**
     * @param args 空、serve、init，或 upgrade 源目录 新目标目录；升级不启动扫描或监听
     * @throws Exception 配置、存储或监听启动失败；JVM 非零退出且不启动服务
     */
    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("upgrade")) {
            if (args.length != 3) {
                throw new IllegalArgumentException("upgrade 必须提供源目录和新的目标目录");
            }
            EmbeddedSchedulerStore.upgradeCopy(Path.of(args[1]), Path.of(args[2]), JsonMapper.builder().build());
            System.out.println("TIANSHU_DATABASE_UPGRADED");
            return;
        }
        if (args.length > 1) {
            throw new IllegalArgumentException("只接受 init 或 serve 命令");
        }
        String command = args.length == 0 ? "serve" : args[0];
        if (!command.equals("init") && !command.equals("serve")) {
            throw new IllegalArgumentException("只接受 init 或 serve 命令");
        }
        WindJobServerOptions options = WindJobServerOptions.fromEnvironment(System.getenv());
        if (command.equals("init")) {
            try (var store = EmbeddedSchedulerStore.create(options.dataDirectory(), JsonMapper.builder().build(), new SpringCronScheduleCalculator())) {
                store.queryOpenRuns(null, 1);
            }
            System.out.println("TIANSHU_DATABASE_INITIALIZED");
            return;
        }
        configureHttpDefaults();
        WindJobServerHost host = WindJobServerHost.start(options);
        try {
            Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().name("tianshu-shutdown").unstarted(() -> {
                try {
                    host.close();
                } catch (RuntimeException failure) {
                    LOGGER.log(System.Logger.Level.ERROR, "Server 关闭未完成，不能确认本地资源已退出", failure);
                }
            }));
            System.out.println("TIANSHU_SERVER_STARTED " + host.address().getPort());
            System.out.flush();
        } catch (RuntimeException | Error failure) {
            try {
                host.close();
            } catch (RuntimeException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    private static void configureHttpDefaults() {
        // 本机 JDK 25 ServerImpl 实际将这两个值按秒转为毫秒；必须在 HttpServer 首次初始化前设置。
        setDefault("sun.net.httpserver.maxReqTime", "30");
        setDefault("sun.net.httpserver.maxRspTime", "30");
        setDefault("sun.net.httpserver.idleInterval", "30");
        setDefault("jdk.httpserver.maxConnections", "256");
    }

    private static void setDefault(String property, String value) {
        if (System.getProperty(property) == null) {
            System.setProperty(property, value);
        }
    }
}
