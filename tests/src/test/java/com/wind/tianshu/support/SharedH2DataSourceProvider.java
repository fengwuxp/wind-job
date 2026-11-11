package com.wind.tianshu.support;

import com.wind.tianshu.server.bootstrap.WindJobDataSourceProvider;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

/**
 * 共享 Server 进程验收的数据源提供者，只连接真实 H2，生命周期事件写入本用例的临时目录。
 * 提供者持有一个真实连接，关闭该连接后才记录 CLOSED；生产发行不包含该类型。
 *
 * @author wuxp
 * @since 2026-11-11
 */
public final class SharedH2DataSourceProvider implements WindJobDataSourceProvider {

    private Path events;

    private Connection ownedConnection;

    @Override
    public DataSource open(Map<String, String> environment) throws Exception {
        events = Path.of(environment.get("TIANSHU_TEST_PROVIDER_EVENTS"));
        boolean autoCommit = Boolean.parseBoolean(environment.getOrDefault("TIANSHU_TEST_AUTO_COMMIT", "true"));
        var source = new DriverManagerDataSource(environment.get("TIANSHU_TEST_JDBC_URL"), "sa", "") {
            @Override
            public Connection getConnection() throws SQLException {
                Connection connection = super.getConnection();
                connection.setAutoCommit(autoCommit);
                return connection;
            }
        };
        ownedConnection = source.getConnection();
        Files.writeString(events, "OPEN\n", StandardOpenOption.CREATE_NEW);
        return source;
    }

    @Override
    public void close(DataSource dataSource) throws Exception {
        ownedConnection.close();
        if (!ownedConnection.isClosed()) {
            throw new IllegalStateException("测试提供者持有的连接未关闭");
        }
        Files.writeString(events, "CLOSED\n", StandardOpenOption.APPEND);
    }
}
