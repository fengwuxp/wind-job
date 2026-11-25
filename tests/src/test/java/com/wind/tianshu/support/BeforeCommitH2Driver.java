package com.wind.tianshu.support;

import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

/**
 * 在真实 H2 事务提交前暂停一次，供共享 Server 进程故障用例核对事务暂存事实。
 * 每个用例独占数据库及门闩目录，并在目标操作尚无回执时写入 armed 文件；
 * 只有同一连接已经写入目标回执的非自动提交事务才会命中。生产发行不包含该类型。
 *
 * @author wuxp
 * @since 2026-11-24
 */
public final class BeforeCommitH2Driver implements Driver {

    private final Driver delegate = new org.h2.Driver();

    private final AtomicBoolean captured = new AtomicBoolean();

    private final Path gateDirectory;

    private final String operation;

    /**
     * 从测试环境读取独占目录和目标操作，供 Server 既有 driverClass 配置创建。
     * 环境缺失或操作不属于本轮故障场景时拒绝创建，避免测试静默绕过提交门闩。
     */
    public BeforeCommitH2Driver() {
        String directory = System.getenv("TIANSHU_TEST_COMMIT_GATE_DIR");
        if (directory == null || directory.isBlank()) {
            throw new IllegalArgumentException("缺少提交前测试门闩目录");
        }
        gateDirectory = Path.of(directory);
        operation = System.getenv("TIANSHU_TEST_COMMIT_OPERATION");
        if (!"shard_trigger".equals(operation) && !"claim".equals(operation)) {
            throw new IllegalArgumentException("提交前测试门闩仅支持 shard_trigger 或 claim");
        }
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        Connection connection = delegate.connect(url, info);
        if (connection == null) {
            return null;
        }
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, arguments) -> {
                    if ("commit".equals(method.getName()) && method.getParameterCount() == 0) {
                        pauseBeforeCommit(connection);
                    }
                    try {
                        return method.invoke(connection, arguments);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
    }

    private void pauseBeforeCommit(Connection connection) throws SQLException {
        if (captured.get() || !Files.isRegularFile(gateDirectory.resolve("armed")) || connection.getAutoCommit()) {
            return;
        }
        long receiptCount = receiptCount(connection);
        if (receiptCount == 0 || !captured.compareAndSet(false, true)) {
            return;
        }
        Properties staged = new Properties();
        staged.setProperty("operation", operation);
        staged.setProperty("sessionId", Long.toString(queryLong(connection, "SELECT SESSION_ID()")));
        staged.setProperty("runCount", Long.toString(queryLong(connection, "SELECT COUNT(*) FROM t_tianshu_run")));
        staged.setProperty("workCount", Long.toString(queryLong(connection, "SELECT COUNT(*) FROM t_tianshu_work")));
        staged.setProperty("attemptCount", Long.toString(queryLong(connection, "SELECT COUNT(*) FROM t_tianshu_attempt")));
        staged.setProperty("receiptCount", Long.toString(receiptCount));
        staged.setProperty("claimedCount", Long.toString(queryLong(connection, "SELECT COUNT(*) FROM t_tianshu_work WHERE state='CLAIMED'")));
        staged.setProperty("grantedCount", Long.toString(queryLong(connection, "SELECT COUNT(*) FROM t_tianshu_attempt WHERE state='GRANTED'")));
        staged.setProperty("linkedAttemptCount", Long.toString(queryLong(connection,
                "SELECT COUNT(*) FROM t_tianshu_work w JOIN t_tianshu_attempt a ON w.current_attempt=a.attempt_id AND w.work_id=a.work_id "
                        + "WHERE w.state='CLAIMED' AND a.state='GRANTED'")));
        try {
            Path temporary = Files.createTempFile(gateDirectory, "staged-", ".properties.tmp");
            try (OutputStream output = Files.newOutputStream(temporary)) {
                staged.store(output, "事务内事实；真实 commit 尚未执行");
            }
            Files.move(temporary, gateDirectory.resolve("staged.properties"), StandardCopyOption.ATOMIC_MOVE);
            awaitRelease();
        } catch (IOException failure) {
            throw new SQLException("提交前测试门闩无法记录事务内事实", failure);
        }
    }

    private long receiptCount(Connection connection) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT COUNT(*) FROM t_tianshu_request WHERE operation=?")) {
            statement.setString(1, operation);
            try (var result = statement.executeQuery()) {
                result.next();
                return result.getLong(1);
            }
        }
    }

    private long queryLong(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
            result.next();
            return result.getLong(1);
        }
    }

    private void awaitRelease() throws SQLException {
        long startedAt = System.nanoTime();
        while (true) {
            if (System.nanoTime() - startedAt >= TimeUnit.SECONDS.toNanos(30)) {
                throw new SQLException("提交前测试门闩等待超时，真实事务未提交");
            }
            if (Files.isRegularFile(gateDirectory.resolve("release"))) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new SQLException("提交前测试门闩等待被中断，真实事务未提交", failure);
            }
        }
    }

    @Override
    public boolean acceptsURL(String url) throws SQLException {
        return delegate.acceptsURL(url);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) throws SQLException {
        return delegate.getPropertyInfo(url, info);
    }

    @Override
    public int getMajorVersion() {
        return delegate.getMajorVersion();
    }

    @Override
    public int getMinorVersion() {
        return delegate.getMinorVersion();
    }

    @Override
    public boolean jdbcCompliant() {
        return delegate.jdbcCompliant();
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        return delegate.getParentLogger();
    }
}
