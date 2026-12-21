package com.wind.tianshu.jdbc;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.JobRun;
import org.jspecify.annotations.NullMarked;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** schema 1/2 到 3 的显式离线副本升级；DDL 可能独立提交，失败副本以标记隔离。 */
@NullMarked
final class EmbeddedStoreMigration {

    static final String IN_PROGRESS = "upgrade.in-progress";

    private EmbeddedStoreMigration() {
    }

    static void upgradeCopy(Path source, Path target, JsonMapper mapper) {
        try {
            Path sourceRoot = source.toRealPath();
            Path normalizedTarget = target.toAbsolutePath().normalize();
            Path targetRoot = normalizedTarget.getParent().toRealPath().resolve(normalizedTarget.getFileName());
            requireRequest(!targetRoot.startsWith(sourceRoot), "升级目标不能位于源目录内");
            requireRequest(!Files.exists(targetRoot, LinkOption.NOFOLLOW_LINKS), "升级目标必须不存在");
            validatePath(targetRoot);
            Path sourceDatabase = sourceRoot.resolve("scheduler.mv.db");
            Path sourceLock = sourceRoot.resolve("scheduler.lock");
            requireSource(Files.isRegularFile(sourceDatabase, LinkOption.NOFOLLOW_LINKS), "源数据库不存在或不是普通文件");
            requireSource(!Files.isSymbolicLink(sourceLock), "源目录锁不能使用符号链接");
            requireSource(!Files.exists(sourceRoot.resolve(IN_PROGRESS), LinkOption.NOFOLLOW_LINKS), "源目录是未完成的升级副本");
            try (var ownership = FileChannel.open(sourceLock, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                 var sourceOwnership = lock(ownership, false);
                 var sourceFile = FileChannel.open(sourceDatabase, StandardOpenOption.READ);
                 var sourceReadLock = lock(sourceFile, true)) {
                Files.createDirectory(targetRoot);
                Path marker = targetRoot.resolve(IN_PROGRESS);
                try (var progress = FileChannel.open(marker, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                    progress.force(true);
                }
                try (var targetOwnershipFile = FileChannel.open(targetRoot.resolve("scheduler.lock"), StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                     var targetOwnership = lock(targetOwnershipFile, false)) {
                    Path targetDatabase = targetRoot.resolve("scheduler.mv.db");
                    Files.copy(sourceDatabase, targetDatabase);
                    upgrade(targetRoot, mapper);
                    // JDBC 同步和正常关闭都成功后，再强制文件同步并移除隔离标记。
                    try (var file = FileChannel.open(targetDatabase, StandardOpenOption.WRITE)) {
                        file.force(true);
                    }
                }
            }
            // 文件锁及连接正常释放后才撤销隔离；任何此前失败都保留目标供人工核对。
            Files.delete(targetRoot.resolve(IN_PROGRESS));
        } catch (SchedulerException error) {
            throw error;
        } catch (IOException | SQLException | RuntimeException error) {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "副本升级未确认，保留源库和隔离目标，请核对后使用新的目标目录", error);
        }
    }

    private static FileLock lock(FileChannel channel, boolean shared) throws IOException {
        FileLock result = channel.tryLock(0, Long.MAX_VALUE, shared);
        if (result == null) {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "升级所需文件仍被占用");
        }
        return result;
    }

    private static void upgrade(Path directory, JsonMapper mapper) throws SQLException {
        String url = "jdbc:h2:file:" + directory.resolve("scheduler")
                + ";MODE=MySQL;WRITE_DELAY=0;FILE_LOCK=FS;AUTO_SERVER=FALSE;DB_CLOSE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;IFEXISTS=TRUE";
        try (Connection connection = DriverManager.getConnection(url, "sa", "")) {
            int version;
            try (var statement = connection.createStatement();
                 var rows = statement.executeQuery("SELECT schema_version FROM t_tianshu_schema WHERE id=1")) {
                requireRequest(rows.next() && (rows.getInt(1) == 1 || rows.getInt(1) == 2), "只支持 schema 1/2 到 3 的升级");
                version = rows.getInt(1);
            }
            if (version == 1) {
                execute(connection, "ALTER TABLE t_tianshu_run ADD COLUMN accepted_second BIGINT");
                execute(connection, "ALTER TABLE t_tianshu_run ADD COLUMN accepted_nano INT CHECK (accepted_nano BETWEEN 0 AND 999999999)");
                validateRunTimes(connection, mapper, true);
                execute(connection, "ALTER TABLE t_tianshu_run ALTER COLUMN accepted_second SET NOT NULL");
                execute(connection, "ALTER TABLE t_tianshu_run ALTER COLUMN accepted_nano SET NOT NULL");
                execute(connection, "CREATE INDEX idx_run_recent ON t_tianshu_run(application,job_name,accepted_second DESC,accepted_nano DESC,run_id DESC)");
                execute(connection, "CREATE INDEX idx_run_recent_state ON t_tianshu_run(application,job_name,state,accepted_second DESC,accepted_nano DESC,run_id DESC)");
                execute(connection, "UPDATE t_tianshu_schema SET schema_version=2 WHERE id=1");
            } else {
                validateSchemaTwo(connection);
                validateRunTimes(connection, mapper, false);
            }
            execute(connection, "UPDATE t_tianshu_schema SET schema_version=3 WHERE id=1");
            execute(connection, "CHECKPOINT SYNC");
        }
    }

    private static void validateSchemaTwo(Connection connection) throws SQLException {
        try (var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT accepted_second,accepted_nano FROM t_tianshu_run WHERE 1=0")) {
            ResultSetMetaData columns = rows.getMetaData();
            requireSource(columns.getColumnType(1) == Types.BIGINT && columns.getColumnType(2) == Types.INTEGER,
                    "schema 2 受理时间列类型不正确");
            requireSource(columns.isNullable(1) == ResultSetMetaData.columnNoNulls && columns.isNullable(2) == ResultSetMetaData.columnNoNulls,
                    "schema 2 受理时间列缺少非空约束");
        }
        validateIndex(connection, "IDX_RUN_RECENT", List.of("APPLICATION:A", "JOB_NAME:A", "ACCEPTED_SECOND:D", "ACCEPTED_NANO:D", "RUN_ID:D"));
        validateIndex(connection, "IDX_RUN_RECENT_STATE", List.of("APPLICATION:A", "JOB_NAME:A", "STATE:A", "ACCEPTED_SECOND:D", "ACCEPTED_NANO:D", "RUN_ID:D"));
    }

    private static void validateIndex(Connection connection, String name, List<String> expectedColumns) throws SQLException {
        List<String> columns = new ArrayList<>();
        try (var rows = connection.getMetaData().getIndexInfo(null, "PUBLIC", "T_TIANSHU_RUN", false, false)) {
            while (rows.next()) {
                if (name.equals(rows.getString("INDEX_NAME"))) {
                    columns.add(rows.getString("COLUMN_NAME") + ":" + rows.getString("ASC_OR_DESC"));
                }
            }
        }
        requireSource(columns.equals(expectedColumns), "schema 2 受理时间索引缺失或定义不正确");
    }

    private static void validateRunTimes(Connection connection, JsonMapper mapper, boolean backfill) throws SQLException {
        byte[] after = new byte[0];
        while (true) {
            List<AcceptedTime> batch = new ArrayList<>();
            try (var statement = connection.prepareStatement("SELECT run_id,application,job_name,snapshot,accepted_second,accepted_nano FROM t_tianshu_run WHERE run_id>? ORDER BY run_id LIMIT 128")) {
                statement.setBytes(1, after);
                try (var rows = statement.executeQuery()) {
                    while (rows.next()) {
                        byte[] runId = rows.getBytes("run_id");
                        JobRun run = mapper.readValue(rows.getString("snapshot"), JobRun.class);
                        requireSource(run != null && run.runId() != null && run.jobKey() != null && run.acceptedAt() != null,
                                "运行快照缺少升级所需身份或受理时间");
                        requireSource(run.jobKey().application() != null && run.jobKey().name() != null, "运行快照缺少任务身份");
                        boolean sameRun = Arrays.equals(runId, JdbcValueCodec.identity(run.runId()));
                        boolean sameApplication = Arrays.equals(rows.getBytes("application"), JdbcValueCodec.identity(run.jobKey().application()));
                        boolean sameJob = Arrays.equals(rows.getBytes("job_name"), JdbcValueCodec.identity(run.jobKey().name()));
                        requireSource(sameRun && sameApplication && sameJob, "运行快照身份与关系事实不一致");
                        if (!backfill) {
                            boolean sameSecond = rows.getLong("accepted_second") == run.acceptedAt().getEpochSecond();
                            boolean sameNano = rows.getInt("accepted_nano") == run.acceptedAt().getNano();
                            requireSource(sameSecond && sameNano, "运行快照受理时间与关系事实不一致");
                        }
                        batch.add(new AcceptedTime(runId, run.acceptedAt()));
                    }
                }
            }
            if (batch.isEmpty()) {
                return;
            }
            if (backfill) {
                try (var update = connection.prepareStatement("UPDATE t_tianshu_run SET accepted_second=?,accepted_nano=? WHERE run_id=?")) {
                    for (AcceptedTime value : batch) {
                        update.setLong(1, value.time().getEpochSecond());
                        update.setInt(2, value.time().getNano());
                        update.setBytes(3, value.runId());
                        requireSource(update.executeUpdate() == 1, "受理时间回填目标不存在");
                    }
                }
            }
            after = batch.getLast().runId();
        }
    }

    private static void execute(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static void validatePath(Path path) {
        String value = path.toString();
        requireRequest(value.indexOf(';') < 0 && value.indexOf('\\') < 0, "升级目标包含不能无损表示的JDBC路径字符");
    }

    private static void requireRequest(boolean condition, String message) {
        if (!condition) {
            throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, message);
        }
    }

    private static void requireSource(boolean condition, String message) {
        if (!condition) {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, message);
        }
    }

    private record AcceptedTime(byte[] runId, Instant time) {
    }
}
