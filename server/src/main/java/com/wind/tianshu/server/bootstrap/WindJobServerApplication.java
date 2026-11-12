package com.wind.tianshu.server.bootstrap;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.jdbc.JdbcSchedulerStore;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import org.jspecify.annotations.NullMarked;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import tools.jackson.databind.json.JsonMapper;

import javax.sql.DataSource;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Server 进程入口。默认使用单活动内嵌库；shared 模式使用 JDBC 配置或显式 DataSource provider 接入共享关系库。
 * init 初始化新库，serve 恢复已有库；upgrade 显式升级关闭的旧库副本。
 * 提供 Worker 与最小管理 HTTP，不启用认证或自动任务导入，进程外访问范围由部署环境保证。
 *
 * @author wuxp
 * @since 2026-11-02
 */
@NullMarked
public final class WindJobServerApplication {

    private static final String STORAGE_MODE = "TIANSHU_STORAGE_MODE";

    private static final String SHARED_MODE = "shared";

    private static final String DATASOURCE_PROVIDER = "TIANSHU_DATASOURCE_PROVIDER";

    private WindJobServerApplication() {
    }

    /**
     * @param args 空、serve、init，或 upgrade 源目录 新目标目录；升级不启动扫描或监听
     * @throws Exception 保留既有入口声明；普通启动异常仅输出受控摘要，并以非零退出码结束进程
     */
    public static void main(String[] args) throws Exception {
        try {
            run(args);
        } catch (Exception failure) {
            reportFailure("TIANSHU_SERVER_START_FAILED", failure);
            System.exit(1);
        }
    }

    private static void run(String[] args) throws Exception {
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
        Map<String, String> environment = System.getenv();
        WindJobServerOptions options = WindJobServerOptions.fromEnvironment(environment);
        String storageMode = environment.getOrDefault(STORAGE_MODE, "embedded");
        if (!storageMode.equals("embedded") && !storageMode.equals(SHARED_MODE)) {
            throw new IllegalArgumentException(STORAGE_MODE + " 只支持 embedded 或 shared");
        }
        validateStorageConfiguration(environment, storageMode);
        if (command.equals("init")) {
            if (storageMode.equals(SHARED_MODE)) {
                initializeShared(environment);
                System.out.println("TIANSHU_SHARED_DATABASE_INITIALIZED");
            } else {
                try (var store = EmbeddedSchedulerStore.create(options.dataDirectory(), JsonMapper.builder().build(), new SpringCronScheduleCalculator())) {
                    store.queryOpenRuns(null, 1);
                }
                System.out.println("TIANSHU_DATABASE_INITIALIZED");
            }
            return;
        }
        configureHttpDefaults();
        WindJobServerHost host;
        if (storageMode.equals(SHARED_MODE)) {
            host = startShared(environment, options);
        } else {
            host = WindJobServerHost.start(options);
        }
        try {
            Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().name("tianshu-shutdown").unstarted(() -> {
                try {
                    host.close();
                } catch (RuntimeException failure) {
                    reportFailure("TIANSHU_SERVER_CLOSE_FAILED", failure);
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

    private static void initializeShared(Map<String, String> environment) throws Exception {
        WindJobDataSourceProvider provider = loadProvider(environment);
        DataSource dataSource = Objects.requireNonNull(provider.open(environment), "DataSource provider 返回了 null");
        try {
            try (Connection connection = dataSource.getConnection()) {
                validateSharedInitialization(connection);
                ScriptUtils.executeSqlScript(connection,
                        new ClassPathResource("com/wind/tianshu/jdbc/shared-schema.sql"));
            }
            try (JdbcSchedulerStore ignored = JdbcSchedulerStore.open(dataSource, JsonMapper.builder().build(),
                    new SpringCronScheduleCalculator())) {
                // open 只确认完整格式标记，确保 init 成功后 serve 可以读取。
            }
        } catch (Exception | Error failure) {
            closeProvider(provider, dataSource, failure);
            throw failure;
        }
        provider.close(dataSource);
    }

    private static WindJobServerHost startShared(Map<String, String> environment, WindJobServerOptions options) throws Exception {
        if (options.logs() != null) {
            throw new IllegalArgumentException("shared 模式尚未装配日志归档，不能启用本地日志副本");
        }
        WindJobDataSourceProvider provider = loadProvider(environment);
        DataSource dataSource = Objects.requireNonNull(provider.open(environment), "DataSource provider 返回了 null");
        JdbcSchedulerStore store;
        try {
            store = JdbcSchedulerStore.open(dataSource, JsonMapper.builder().build(), new SpringCronScheduleCalculator());
        } catch (RuntimeException | Error failure) {
            closeProvider(provider, dataSource, failure);
            throw failure;
        }
        // 所有权移交给 Host：启动失败、正常关闭和超时均沿已有生命周期，不在外层再次无条件清理。
        return WindJobServerHost.start(store, new InetSocketAddress(options.bindAddress(), options.port()),
                options.httpThreads(), options.shutdownTimeout(), null, () -> {
                    store.close();
                    try {
                        provider.close(dataSource);
                    } catch (Exception failure) {
                        throw new SchedulerException(SchedulerError.UNAVAILABLE, "共享数据源关闭未完成", failure);
                    }
                });
    }

    private static void validateSharedInitialization(Connection connection) throws SQLException {
        if (!connection.getAutoCommit()) {
            throw new IllegalArgumentException("共享初始化需要新的 autoCommit 连接，不能接管已有事务");
        }
        String product = connection.getMetaData().getDatabaseProductName();
        boolean h2 = "H2".equals(product);
        if (!h2 && !"MySQL".equals(product)) {
            throw new IllegalArgumentException("共享初始化仅支持 MySQL 或 H2 MySQL 模式");
        }
        if (h2) {
            try (var statement = connection.createStatement();
                 var rows = statement.executeQuery("SELECT SETTING_VALUE FROM INFORMATION_SCHEMA.SETTINGS WHERE SETTING_NAME='MODE'")) {
                if (!rows.next() || !"MySQL".equals(rows.getString(1))) {
                    throw new IllegalArgumentException("共享初始化需要 H2 MySQL 模式");
                }
            }
        }
        // 部分 DDL 也可能已提交；不补造完成标记或在旧库上继续拼接初始化。
        try (var tables = connection.getMetaData().getTables(connection.getCatalog(),
                h2 ? connection.getSchema() : null, "%", new String[]{"TABLE"})) {
            while (tables.next()) {
                if (tables.getString("TABLE_NAME").toLowerCase(Locale.ROOT).startsWith("t_tianshu_")) {
                    throw new IllegalArgumentException("目标已有天枢表，不能重复初始化或自动修补");
                }
            }
        }
    }

    private static WindJobDataSourceProvider loadProvider(Map<String, String> environment) {
        String className = environment.get(DATASOURCE_PROVIDER);
        if (className == null) {
            return new JdbcDataSourceProvider();
        }
        if (className.isBlank()) {
            throw new IllegalArgumentException(DATASOURCE_PROVIDER + " 不能配置为空");
        }
        try {
            Object provider = Class.forName(className).getDeclaredConstructor().newInstance();
            if (!(provider instanceof WindJobDataSourceProvider dataSourceProvider)) {
                throw new IllegalArgumentException("DataSource provider 未实现 " + WindJobDataSourceProvider.class.getName());
            }
            return dataSourceProvider;
        } catch (ReflectiveOperationException failure) {
            throw new IllegalArgumentException("无法创建 DataSource provider: " + className, failure);
        }
    }

    private static void validateStorageConfiguration(Map<String, String> environment, String storageMode) {
        boolean providerConfigured = environment.containsKey(DATASOURCE_PROVIDER);
        boolean jdbcConfigured = environment.keySet().stream().anyMatch(key -> key.startsWith("TIANSHU_JDBC_"));
        if (!storageMode.equals(SHARED_MODE)) {
            if (providerConfigured || jdbcConfigured) {
                throw new IllegalArgumentException("embedded 模式不能配置外部数据源");
            }
            return;
        }
        if (providerConfigured && jdbcConfigured) {
            throw new IllegalArgumentException("DataSource provider 与 JDBC 配置不能同时使用");
        }
    }

    private static void reportFailure(String event, Exception failure) {
        String summary = event + " " + failure.getClass().getSimpleName();
        if (failure instanceof SchedulerException schedulerFailure) {
            summary += " " + schedulerFailure.getError();
        }
        // 原始异常仍由内部调用链保留；进程输出不能包含第三方异常中的连接参数或凭据。
        System.err.println(summary);
    }

    private static void closeProvider(WindJobDataSourceProvider provider, DataSource dataSource, Throwable original) {
        try {
            provider.close(dataSource);
        } catch (Exception closeFailure) {
            original.addSuppressed(closeFailure);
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
