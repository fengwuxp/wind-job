package com.wind.tianshu.jdbc;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.jdbc.datasource.init.ScriptUtils;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.function.Supplier;

/** 单进程文件所有权、独立事务与同步确认；所有访问都必须经过同一个原子边界。 */
@NullMarked
final class EmbeddedDatabase implements JdbcStoreDatabase {

    private final Connection connection;
    private final FileChannel lockChannel;
    private final FileLock lock;
    final JdbcTemplate jdbc;
    private boolean closed;
    private boolean failed;
    private int depth;
    private Instant sampledAt = Instant.EPOCH;

    private EmbeddedDatabase(Connection connection, FileChannel lockChannel, FileLock lock) {
        this.connection = connection;
        this.lockChannel = lockChannel;
        this.lock = lock;
        this.jdbc = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
    }

    static EmbeddedDatabase open(Path directory, boolean create) {
        FileChannel channel = null;
        FileLock fileLock = null;
        Connection connection = null;
        try {
            validatePath(directory.toAbsolutePath());
            if (create) {
                Files.createDirectories(directory);
            }
            Path root = directory.toRealPath();
            validatePath(root);
            if (Files.exists(root.resolve(EmbeddedStoreMigration.IN_PROGRESS), LinkOption.NOFOLLOW_LINKS)) {
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "升级副本尚未完成，不能恢复服务");
            }
            Path database = root.resolve("scheduler.mv.db");
            Path lockPath = root.resolve("scheduler.lock");
            if (Files.isSymbolicLink(database) || Files.isSymbolicLink(lockPath)) {
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "存储文件不能使用符号链接");
            }
            if (!create && !Files.isRegularFile(database, LinkOption.NOFOLLOW_LINKS)) {
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "恢复所需数据库不存在");
            }
            channel = FileChannel.open(lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            fileLock = channel.tryLock();
            if (fileLock == null) {
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "数据目录已被占用");
            }
            if (create) {
                try (var entries = Files.list(root)) {
                    if (entries.anyMatch(path -> !path.equals(lockPath))) {
                        throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "初始化需要空数据目录");
                    }
                }
            }
            String url = "jdbc:h2:file:" + root.resolve("scheduler")
                    + ";MODE=MySQL;WRITE_DELAY=0;FILE_LOCK=FS;AUTO_SERVER=FALSE;DB_CLOSE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=5000";
            if (!create) {
                url += ";IFEXISTS=TRUE";
            }
            connection = DriverManager.getConnection(url, "sa", "");
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            if (create) {
                ScriptUtils.executeSqlScript(connection, new ClassPathResource("com/wind/tianshu/jdbc/embedded-schema.sql"));
            }
            try (var statement = connection.createStatement();
                 var rows = statement.executeQuery("SELECT schema_version FROM t_tianshu_schema WHERE id = 1")) {
                if (!rows.next() || rows.getInt(1) != 3) {
                    throw new SQLException("存储版本不受支持");
                }
            }
            try (var statement = connection.createStatement()) {
                statement.execute("CHECKPOINT SYNC");
            }
            return new EmbeddedDatabase(connection, channel, fileLock);
        } catch (IOException | SQLException | RuntimeException error) {
            closeOnFailure(connection, fileLock, channel, error);
            if (error instanceof SchedulerException scheduler) {
                throw scheduler;
            }
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "内嵌存储打开失败", error);
        }
    }

    private static void validatePath(Path path) {
        String value = path.toString();
        if (value.indexOf(';') >= 0 || value.indexOf('\\') >= 0) {
            throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "数据目录包含不能无损表示的 JDBC 路径字符");
        }
    }

    @Override
    public synchronized <T> T atomic(Supplier<T> action) {
        if (closed || failed) {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "内嵌存储已关闭或需重新打开");
        }
        if (depth != 0) {
            return action.get();
        }
        boolean committed = false;
        try {
            connection.setAutoCommit(false);
            // 门内唯一连接无其它写者；取时在取得进程所有权和串行门之后。
            sampledAt = jdbc.queryForObject("SELECT CURRENT_TIMESTAMP(6)", OffsetDateTime.class).toInstant();
            depth++;
            T result = action.get();
            connection.commit();
            committed = true;
            connection.setAutoCommit(true);
            try (var statement = connection.createStatement()) {
                statement.execute("CHECKPOINT SYNC");
            }
            return result;
        } catch (SQLException | DataAccessException error) {
            failed = true;
            tryRollback(error);
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "内嵌存储结果未确认，重新打开后以原请求核对", error);
        } catch (RuntimeException | Error error) {
            if (committed) {
                failed = true;
            }
            if (!tryRollback(error)) {
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "事务回滚结果未确认，重新打开后以原请求核对", error);
            }
            throw error;
        } finally {
            depth = 0;
        }
    }

    @Override
    public Instant now() {
        return sampledAt;
    }

    @Override
    public JdbcTemplate jdbc() {
        return jdbc;
    }

    private boolean tryRollback(Throwable original) {
        try {
            connection.rollback();
            connection.setAutoCommit(true);
            return true;
        } catch (SQLException failure) {
            failed = true;
            original.addSuppressed(failure);
            return false;
        }
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        SQLException failure = null;
        try {
            connection.close();
        } catch (SQLException error) {
            failure = error;
        }
        try {
            lock.release();
        } catch (IOException error) {
            if (failure == null) {
                failure = new SQLException("目录锁释放失败", error);
            } else {
                failure.addSuppressed(error);
            }
        }
        try {
            lockChannel.close();
        } catch (IOException error) {
            if (failure == null) {
                failure = new SQLException("目录资源关闭失败", error);
            } else {
                failure.addSuppressed(error);
            }
        }
        if (failure != null) {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "内嵌存储关闭失败", failure);
        }
    }

    private static void closeOnFailure(@Nullable Connection connection, @Nullable FileLock lock,
                                       @Nullable FileChannel channel, Throwable original) {
        for (AutoCloseable resource : new AutoCloseable[]{connection, lock, channel}) {
            if (resource != null) {
                try {
                    resource.close();
                } catch (Exception error) {
                    original.addSuppressed(error);
                }
            }
        }
    }
}
