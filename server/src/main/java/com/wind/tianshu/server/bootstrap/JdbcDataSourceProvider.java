package com.wind.tianshu.server.bootstrap;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.jspecify.annotations.NullMarked;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.SimpleDriverDataSource;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 通过独立 JDBC 配置创建调度专用连接池，部署方只需提供 JDBC 驱动及连接参数。
 * 账号、口令独立传给驱动；连接获取预算不替代驱动的连接和网络读取超时。
 *
 * @author wuxp
 * @since 2026-11-12
 */
@NullMarked
final class JdbcDataSourceProvider implements WindJobDataSourceProvider {

    @Override
    public DataSource open(Map<String, String> environment) throws Exception {
        String url = requiredText(environment, "TIANSHU_JDBC_URL");
        String username = requiredText(environment, "TIANSHU_JDBC_USERNAME");
        String password = environment.get("TIANSHU_JDBC_PASSWORD");
        if (password == null) {
            throw new IllegalArgumentException("必须配置 TIANSHU_JDBC_PASSWORD，可显式为空");
        }
        int maxPoolSize = boundedInteger(environment, "TIANSHU_JDBC_MAX_POOL_SIZE", 8, 1, 256);
        int connectionTimeout = boundedInteger(environment, "TIANSHU_JDBC_CONNECTION_TIMEOUT_MS", 5000, 250, 60000);
        DataSource source;
        if (environment.containsKey("TIANSHU_JDBC_DRIVER_CLASS")) {
            String driverClass = requiredText(environment, "TIANSHU_JDBC_DRIVER_CLASS");
            Driver driver = Class.forName(driverClass).asSubclass(Driver.class).getDeclaredConstructor().newInstance();
            source = new SimpleDriverDataSource(driver, url, username, password);
        } else {
            source = new DriverManagerDataSource(url, username, password);
        }
        HikariConfig configuration = new HikariConfig();
        configuration.setDataSource(source);
        configuration.setMaximumPoolSize(maxPoolSize);
        configuration.setConnectionTimeout(connectionTimeout);
        configuration.setValidationTimeout(Math.min(5000, connectionTimeout));
        configuration.setPoolName("tianshu-jdbc");
        return new PooledDataSource(new HikariDataSource(configuration));
    }

    @Override
    public void close(DataSource dataSource) {
        // 此 provider 只接收自身 open 返回的池；生命周期由 Server 宿主移交和释放。
        ((PooledDataSource) dataSource).pool.close();
    }

    /**
     * 将失败事务的 abort 转成池逐出；正常关闭仍交给连接池，不把失败连接再次回收。
     * 逐出取消复用资格，物理关闭由池执行；这不是远端事务或业务退出的确认。
     *
     * @author wuxp
     * @since 2026-11-12
     */
    private static final class PooledDataSource extends DelegatingDataSource {
        private final HikariDataSource pool;

        private PooledDataSource(HikariDataSource pool) {
            super(pool);
            this.pool = pool;
        }

        @Override
        public Connection getConnection() throws SQLException {
            return guard(pool.getConnection());
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return guard(pool.getConnection(username, password));
        }

        private Connection guard(Connection connection) {
            AtomicBoolean aborted = new AtomicBoolean();
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, arguments) -> {
                        if (method.getDeclaringClass() == Object.class) {
                            return switch (method.getName()) {
                                case "equals" -> proxy == arguments[0];
                                case "hashCode" -> System.identityHashCode(proxy);
                                default -> "Tianshu pooled connection";
                            };
                        }
                        if (method.getName().equals("abort")) {
                            if (aborted.compareAndSet(false, true)) {
                                pool.evictConnection(connection);
                            }
                            return null;
                        }
                        if (aborted.get()) {
                            if (method.getName().equals("close")) {
                                return null;
                            }
                            if (method.getName().equals("isClosed")) {
                                return true;
                            }
                            throw new SQLException("调度连接已逐出，不能继续使用");
                        }
                        try {
                            return method.invoke(connection, arguments);
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
        }
    }

    private static String requiredText(Map<String, String> environment, String key) {
        String value = environment.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("必须配置非空的 " + key);
        }
        return value;
    }

    private static int boundedInteger(Map<String, String> environment, String key, int fallback, int minimum, int maximum) {
        String value = environment.get(key);
        if (value == null) {
            return fallback;
        }
        int parsed;
        try {
            parsed = Integer.parseInt(value);
        } catch (NumberFormatException failure) {
            throw new IllegalArgumentException(key + " 必须为整数", failure);
        }
        if (parsed < minimum || parsed > maximum) {
            throw new IllegalArgumentException(key + " 必须在 " + minimum + " 至 " + maximum + " 之间");
        }
        return parsed;
    }
}
