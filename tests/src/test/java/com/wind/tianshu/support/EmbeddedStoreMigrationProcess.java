package com.wind.tianshu.support;

import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import tools.jackson.databind.json.JsonMapper;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * 子JVM在公共JDBC同步/关闭边界注入失败；DDL、回填和文件仍由真实H2处理。
 *
 * @author wuxp
 * @since 2026-11-06
 */
public final class EmbeddedStoreMigrationProcess {

    private EmbeddedStoreMigrationProcess() {
    }

    /** @param args 原目录、目标目录及sync-after或close-after故障方式。 */
    public static void main(String[] args) throws Exception {
        installFailure(args[2]);
        try {
            EmbeddedSchedulerStore.upgradeCopy(Path.of(args[0]), Path.of(args[1]), JsonMapper.builder().build());
            throw new IllegalStateException("升级不得在确认失败后报告成功");
        } catch (SchedulerException expected) {
            System.out.println("TIANSHU_MIGRATION_REJECTED");
        }
    }

    private static void installFailure(String mode) throws SQLException {
        Driver h2 = new org.h2.Driver();
        var drivers = DriverManager.getDrivers();
        while (drivers.hasMoreElements()) {
            var driver = drivers.nextElement();
            if (driver instanceof org.h2.Driver) {
                DriverManager.deregisterDriver(driver);
            }
        }
        DriverManager.registerDriver(new Driver() {
            @Override
            public Connection connect(String url, Properties info) throws SQLException {
                if (!acceptsURL(url)) {
                    return null;
                }
                Connection connection = h2.connect(url, info);
                return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                    Object result = invoke(connection, method, args);
                    if (method.getName().equals("close") && mode.equals("close-after")) {
                        throw new SQLException("模拟关闭成功但确认失败");
                    }
                    if (result instanceof Statement statement && method.getName().equals("createStatement")) {
                        return Proxy.newProxyInstance(Statement.class.getClassLoader(), new Class<?>[]{Statement.class}, (statementProxy, call, parameters) -> {
                            Object value = invoke(statement, call, parameters);
                            if (mode.equals("sync-after") && call.getName().equals("execute") && parameters != null
                                    && "CHECKPOINT SYNC".equals(parameters[0])) {
                                throw new SQLException("模拟设备同步成功但确认失败");
                            }
                            return value;
                        });
                    }
                    return result;
                });
            }

            @Override
            public boolean acceptsURL(String url) throws SQLException {
                return h2.acceptsURL(url);
            }

            @Override
            public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) throws SQLException {
                return h2.getPropertyInfo(url, info);
            }

            @Override
            public int getMajorVersion() {
                return h2.getMajorVersion();
            }

            @Override
            public int getMinorVersion() {
                return h2.getMinorVersion();
            }

            @Override
            public boolean jdbcCompliant() {
                return h2.jdbcCompliant();
            }

            @Override
            public Logger getParentLogger() {
                return Logger.getLogger("migration-test");
            }
        });
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException error) {
            throw error.getCause();
        }
    }
}
