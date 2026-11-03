package com.wind.tianshu.server.bootstrap;

import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import org.jspecify.annotations.NullMarked;
import tools.jackson.databind.json.JsonMapper;

/**
 * 单活动 Server 进程入口。init 只初始化新库；serve（默认）只恢复已有库并监听 Worker HTTP。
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
     * @param args 空、serve 或 init；额外参数拒绝
     * @throws Exception 配置、存储或监听启动失败；JVM 非零退出且不启动服务
     */
    public static void main(String[] args) throws Exception {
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
