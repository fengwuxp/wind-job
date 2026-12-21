package com.wind.tianshu;

import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.query.JobRunQuery;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.support.LegacyEmbeddedDatabase;
import com.wind.tianshu.support.EmbeddedStoreMigrationProcess;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.util.concurrent.TimeUnit;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 固定schema1文件向新目录升级；源数据库字节、历史及回执独立核验，不将DDL宣称为可整体回滚。
 *
 * @author wuxp
 * @since 2026-11-06
 */
class EmbeddedStoreMigrationTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final JobKey KEY = new JobKey("billing", "daily");
    private static final Instant TIME = Instant.parse("2026-11-06T01:02:03.123456789Z");

    @TempDir
    Path directory;

    /** 新目录恢复升级后精确时间、原Run/工作/尝试和触发回执保持，源库始终不被打开写入。 */
    @Test
    void testUpgradeCopyPreservesFactsReceiptAndSourceBytes() throws Exception {
        Path source = directory.resolve("source");
        Path target = directory.resolve("target");
        LegacyEmbeddedDatabase.RunSnapshot originalRun;
        try (var old = new LegacyEmbeddedDatabase(source)) {
            originalRun = old.addRun(KEY, "original", TIME, JobRunState.UNKNOWN);
        }
        byte[] original = Files.readAllBytes(source.resolve("scheduler.mv.db"));
        EmbeddedSchedulerStore.upgradeCopy(source, target, MAPPER);
        assertArrayEquals(original, Files.readAllBytes(source.resolve("scheduler.mv.db")));
        try (var store = open(target)) {
            assertEquals(originalRun.definition(), store.findJob(KEY));
            assertEquals(originalRun.run(), store.findRun("original"));
            assertEquals(originalRun.work(), store.findWorkItem(originalRun.work().workItemId()));
            assertEquals(originalRun.attempt(), store.findAttempt(originalRun.attempt().attemptId()));
            assertEquals(originalRun.run(), store.acceptShardRun(KEY, 999, originalRun.run().triggerId(), Instant.MAX, null));
            assertEquals(List.of(originalRun.run()), store.queryRecentRuns(new JobRunQuery(KEY, JobRunState.UNKNOWN, TIME, TIME.plusNanos(1), null, null, 10)));
        }
        try (var reopened = open(target)) {
            assertEquals(originalRun.run(), reopened.findRun("original"));
            assertEquals(1, reopened.queryRuns(KEY, null, 10).size());
        }
        assertArrayEquals(original, Files.readAllBytes(source.resolve("scheduler.mv.db")));
    }

    /** 恢复入口拒绝旧schema而不自动升级，显式复制也不覆盖已有目标或嵌套进源目录。 */
    @Test
    void testOldOpenAndExistingOrNestedTargetsAreRejected() throws Exception {
        Path source = legacy("source");
        assertThrows(SchedulerException.class, () -> open(source));
        Path target = directory.resolve("existing");
        Files.createDirectory(target);
        Files.writeString(target.resolve("keep.txt"), "do-not-overwrite");
        assertEquals(SchedulerError.REQUEST_CONFLICT,
                assertThrows(SchedulerException.class, () -> EmbeddedSchedulerStore.upgradeCopy(source, target, MAPPER)).getError());
        assertEquals("do-not-overwrite", Files.readString(target.resolve("keep.txt")));
        assertThrows(SchedulerException.class, () -> EmbeddedSchedulerStore.upgradeCopy(source, source.resolve("nested"), MAPPER));
        assertFalse(Files.exists(source.resolve("nested")));
    }

    /** 源目录仍被运行实例持有时不复制；锁拒绝不能产生可使用的目标目录。 */
    @Test
    void testSourceOwnershipLockPreventsCopy() throws Exception {
        Path source = legacy("source");
        Path target = directory.resolve("locked-target");
        byte[] original = Files.readAllBytes(source.resolve("scheduler.mv.db"));
        try (var channel = FileChannel.open(source.resolve("scheduler.lock"), StandardOpenOption.WRITE);
             var lock = channel.lock()) {
            assertThrows(SchedulerException.class, () -> EmbeddedSchedulerStore.upgradeCopy(source, target, MAPPER));
            assertFalse(Files.exists(target));
        }
        assertArrayEquals(original, Files.readAllBytes(source.resolve("scheduler.mv.db")));
    }

    /** 源数据库文件仍被其它H2连接持有时，不因目录锁空闲而复制活动文件。 */
    @Test
    void testActiveDatabaseFilePreventsCopy() throws Exception {
        Path source = directory.resolve("source");
        Path target = directory.resolve("active-target");
        try (var old = new LegacyEmbeddedDatabase(source)) {
            old.addRun(KEY, "original", TIME, JobRunState.FAILED);
            assertThrows(SchedulerException.class, () -> EmbeddedSchedulerStore.upgradeCopy(source, target, MAPPER));
            assertFalse(Files.exists(target));
        }
    }

    /** 回填遇到坏快照时留下隔离副本且原库字节不变；失败副本不能通过普通open投入服务。 */
    @Test
    void testInvalidSnapshotLeavesUnusableCopyAndUnchangedSource() throws Exception {
        Path source = directory.resolve("source");
        Path target = directory.resolve("failed-copy");
        try (var old = new LegacyEmbeddedDatabase(source)) {
            old.addRun(KEY, "a-valid", TIME, JobRunState.FAILED);
            old.addRun(KEY, "z-invalid", TIME.plusNanos(1), JobRunState.SUCCEEDED);
            old.jdbc().update("UPDATE t_tianshu_run SET snapshot='{}' WHERE run_id=?", LegacyEmbeddedDatabase.identity("z-invalid"));
        }
        byte[] original = Files.readAllBytes(source.resolve("scheduler.mv.db"));
        assertThrows(SchedulerException.class, () -> EmbeddedSchedulerStore.upgradeCopy(source, target, MAPPER));
        assertTrue(Files.exists(target.resolve("scheduler.mv.db")));
        assertThrows(SchedulerException.class, () -> open(target));
        assertArrayEquals(original, Files.readAllBytes(source.resolve("scheduler.mv.db")));
        assertThrows(SchedulerException.class, () -> EmbeddedSchedulerStore.upgradeCopy(source, target, MAPPER));
    }

    /** 未知版本和快照/关系身份不一致不被猜测升级；失败目标不能覆盖或服务。 */
    @Test
    void testUnsupportedVersionAndMismatchedSnapshotAreRejected() throws Exception {
        for (boolean wrongVersion : List.of(true, false)) {
            Path source = directory.resolve("source-" + wrongVersion);
            Path target = directory.resolve("target-" + wrongVersion);
            try (var old = new LegacyEmbeddedDatabase(source)) {
                var originalRun = old.addRun(KEY, "original", TIME, JobRunState.FAILED);
                if (wrongVersion) {
                    old.jdbc().update("UPDATE t_tianshu_schema SET schema_version=99");
                } else {
                    ObjectNode changed = (ObjectNode) MAPPER.valueToTree(originalRun.run());
                    changed.put("runId", "different");
                    old.jdbc().update("UPDATE t_tianshu_run SET snapshot=?", MAPPER.writeValueAsString(changed));
                }
            }
            byte[] original = Files.readAllBytes(source.resolve("scheduler.mv.db"));
            assertThrows(SchedulerException.class, () -> EmbeddedSchedulerStore.upgradeCopy(source, target, MAPPER));
            assertThrows(SchedulerException.class, () -> open(target));
            assertArrayEquals(original, Files.readAllBytes(source.resolve("scheduler.mv.db")));
        }
    }

    /** 版本已标记为3后同步或关闭确认失败，真实子JVM仍必须保留隔离标记，原库字节不变。 */
    @Test
    void testPostVersionSynchronizationAndCloseFailureKeepCopyIsolated() throws Exception {
        for (String mode : List.of("sync-after", "close-after")) {
            Path source = legacy("source-" + mode);
            Path target = directory.resolve("target-" + mode);
            byte[] original = Files.readAllBytes(source.resolve("scheduler.mv.db"));
            Process child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", System.getProperty("java.class.path"), EmbeddedStoreMigrationProcess.class.getName(),
                    source.toString(), target.toString(), mode).redirectErrorStream(true).start();
            try {
                assertTrue(child.waitFor(20, TimeUnit.SECONDS), "故障进程应退出而不持有目录锁");
                String output = new String(child.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                assertEquals(0, child.exitValue(), output);
                assertTrue(output.contains("TIANSHU_MIGRATION_REJECTED"), output);
            } finally {
                if (child.isAlive()) {
                    child.destroyForcibly();
                    assertTrue(child.waitFor(5, TimeUnit.SECONDS));
                }
            }
            assertThrows(SchedulerException.class, () -> open(target));
            assertArrayEquals(original, Files.readAllBytes(source.resolve("scheduler.mv.db")));
            try (var connection = DriverManager.getConnection("jdbc:h2:file:" + target.resolve("scheduler") + ";IFEXISTS=TRUE", "sa", "");
                 var statement = connection.createStatement();
                 var rows = statement.executeQuery("SELECT schema_version FROM t_tianshu_schema WHERE id=1")) {
                assertTrue(rows.next());
                assertEquals(3, rows.getInt(1), "必须实际越过版本标记后才证明末端失败隔离");
            }
            assertThrows(SchedulerException.class, () -> open(target));
        }
    }

    private Path legacy(String name) throws Exception {
        Path source = directory.resolve(name);
        try (var old = new LegacyEmbeddedDatabase(source)) {
            old.addRun(KEY, "original", TIME, JobRunState.FAILED);
        }
        return source;
    }

    private static EmbeddedSchedulerStore open(Path path) {
        return EmbeddedSchedulerStore.open(path, MAPPER, new SpringCronScheduleCalculator());
    }
}
