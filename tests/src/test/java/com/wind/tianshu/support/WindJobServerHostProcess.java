package com.wind.tianshu.support;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.server.bootstrap.WindJobServerHost;
import com.wind.tianshu.server.bootstrap.WindJobServerOptions;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

/**
 * 宿主健康失败的隔离子JVM；只代理外部JDBC调用失败，不访问宿主或Store私有状态。
 * 其余文件、事务、HTTP及后台检查均使用正式实现。
 *
 * @author wuxp
 * @since 2026-11-02
 */
public final class WindJobServerHostProcess {

    private WindJobServerHostProcess() {
    }

    /**
     * @param args 已有测试数据目录
     * @throws Exception 进程握手或实际宿主失败
     */
    public static void main(String[] args) throws Exception {
        AtomicBoolean unavailable = new AtomicBoolean();
        BlockingCall blocking = new BlockingCall();
        installDriver(unavailable, blocking);
        if (args.length == 2 && "close-block".equals(args[1])) {
            closeWhileStorageBlocked(Path.of(args[0]), blocking);
            return;
        }
        var options = new WindJobServerOptions(Path.of(args[0]), "127.0.0.1", 0, 4, Duration.ofSeconds(3));
        try (WindJobServerHost host = WindJobServerHost.start(options);
             var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            System.out.println("TIANSHU_SERVER_STARTED " + host.address().getPort());
            System.out.flush();
            if (!"FAIL".equals(input.readLine())) {
                throw new IllegalStateException("未收到故障注入指令");
            }
            unavailable.set(true);
            System.out.println("HOST_TEST FAILURE_ARMED");
            System.out.flush();
            if (!"STOP".equals(input.readLine())) {
                throw new IllegalStateException("未收到退出指令");
            }
        }
    }

    /** 外部JDBC调用尚在途时关闭不能释放Store；故障解除后重复关闭可以完成。 */
    private static void closeWhileStorageBlocked(Path data, BlockingCall blocking) throws Exception {
        var options = new WindJobServerOptions(data, "127.0.0.1", 0, 4, Duration.ofMillis(200));
        try (WindJobServerHost host = WindJobServerHost.start(options);
             var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            System.out.println("TIANSHU_SERVER_STARTED " + host.address().getPort());
            System.out.flush();
            blocking.armed.set(true);
            if (!blocking.entered.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("后台存储调用未进入阻塞边界");
            }
            try {
                host.close();
                throw new IllegalStateException("在途存储未退出时关闭不能成功");
            } catch (SchedulerException expected) {
                if (expected.getError() != SchedulerError.UNAVAILABLE) {
                    throw expected;
                }
            }
            System.out.println("HOST_TEST CLOSE_RETAINED");
            System.out.flush();
            if (!"RELEASE".equals(input.readLine())) {
                throw new IllegalStateException("未收到存储放行指令");
            }
            blocking.release.countDown();
            long closeDeadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (true) {
                try {
                    host.close();
                    break;
                } catch (SchedulerException pending) {
                    if (pending.getError() != SchedulerError.UNAVAILABLE || System.nanoTime() >= closeDeadline) {
                        throw pending;
                    }
                }
            }
            System.out.println("HOST_TEST CLOSE_RECOVERED");
            System.out.flush();
            if (!"STOP".equals(input.readLine())) {
                throw new IllegalStateException("未收到退出指令");
            }
        } finally {
            blocking.release.countDown();
        }
    }

    private static final class BlockingCall {
        private final AtomicBoolean armed = new AtomicBoolean();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
    }

    /** 测试Driver只在子JVM注册，连接和SQL仍委托真实H2，不污染其它测试运行。 */
    private static void installDriver(AtomicBoolean unavailable, BlockingCall blocking) throws SQLException {
        Driver h2 = new org.h2.Driver();
        var current = DriverManager.getDrivers();
        while (current.hasMoreElements()) {
            Driver driver = current.nextElement();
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
                Connection actual = h2.connect(url, info);
                return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                        (proxy, method, args) -> {
                            boolean statement = "createStatement".equals(method.getName()) || "prepareStatement".equals(method.getName());
                            if (unavailable.get() && statement) {
                                throw new SQLException("secret-database-error");
                            }
                            if (statement && blocking.armed.compareAndSet(true, false)) {
                                blocking.entered.countDown();
                                if (!blocking.release.await(10, TimeUnit.SECONDS)) {
                                    throw new SQLException("测试存储阻塞未被放行");
                                }
                            }
                            return invoke(actual, method, args);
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
                return Logger.getLogger("server-host-test");
            }
        });
    }

    private static Object invoke(Object target, Method method, Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }
}
