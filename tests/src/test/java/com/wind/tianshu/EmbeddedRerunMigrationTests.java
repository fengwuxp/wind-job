package com.wind.tianshu;

import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.query.JobRunQuery;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.support.LegacyEmbeddedDatabase;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.DriverManager;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 历史重跑引入 schema 3 后的真实文件兼容：保留 schema 2 的旧快照与回执，损坏副本不能投入服务。
 *
 * @author wuxp
 * @since 2026-11-06
 */
class EmbeddedRerunMigrationTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final JobKey KEY = new JobKey("billing", "daily");
    private static final Instant TIME = Instant.parse("2026-11-06T01:02:03.123456789Z");

    @TempDir
    Path directory;

    /** 缺 sourceRunId 的旧 JSON 原样保留；升级后的原回执、全部历史及纳秒查询仍可恢复。 */
    @Test
    void testSchemaTwoCopyPreservesSourceDigestHistoryAndReceipts() throws Exception {
        Path source = directory.resolve("schema-two");
        Path target = directory.resolve("schema-three");
        LegacyEmbeddedDatabase.RunSnapshot originalRun;
        Map<String, List<String>> originalJson;
        try (var old = new LegacyEmbeddedDatabase(source, 2)) {
            originalRun = old.addRun(KEY, "original", TIME, JobRunState.FAILED);
            originalJson = snapshots(old.jdbc());
            assertFalse(MAPPER.readTree(originalJson.get("run").getFirst()).has("sourceRunId"));
        }
        byte[] sourceDigest = sha256(source);

        EmbeddedSchedulerStore.upgradeCopy(source, target, MAPPER);

        assertArrayEquals(sourceDigest, sha256(source));
        assertEquals(3, version(target));
        try (var store = open(target)) {
            assertEquals(originalRun.definition(), store.findJob(KEY));
            assertEquals(originalRun.run(), store.findRun("original"));
            assertNull(store.findRun("original").sourceRunId());
            assertNull(store.findRunRerun("original"));
            assertEquals(originalRun.work(), store.findWorkItem(originalRun.work().workItemId()));
            assertEquals(originalRun.attempt(), store.findAttempt(originalRun.attempt().attemptId()));
            assertEquals(originalRun.run(), store.acceptShardRun(KEY, 999, originalRun.run().triggerId(), Instant.MAX, null));
            assertEquals(List.of(originalRun.run()), store.queryRecentRuns(new JobRunQuery(KEY, JobRunState.FAILED, TIME, TIME.plusNanos(1), null, null, 10)));
        }
        try (var reopened = open(target)) {
            assertEquals(originalRun.run(), reopened.findRun("original"));
            assertEquals(1, reopened.queryRuns(KEY, null, 10).size());
        }
        try (var connection = DriverManager.getConnection(url(target), "sa", "")) {
            assertEquals(originalJson, snapshots(new JdbcTemplate(new SingleConnectionDataSource(connection, true))));
        }
        assertArrayEquals(sourceDigest, sha256(source));
    }

    /** 普通恢复不能自动升级 schema 2；显式初始化产生 3，且 3 不会再次被误当旧库升级。 */
    @Test
    void testOpenRequiresExplicitUpgradeAndCreateUsesSchemaThree() throws Exception {
        Path source = directory.resolve("schema-two");
        try (var old = new LegacyEmbeddedDatabase(source, 2)) {
            old.addRun(KEY, "original", TIME, JobRunState.FAILED);
        }
        assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class, () -> open(source)).getError());
        assertEquals(2, version(source));

        Path fresh = directory.resolve("fresh");
        try (var store = EmbeddedSchedulerStore.create(fresh, MAPPER, new SpringCronScheduleCalculator())) {
            assertNull(store.findRun("absent"));
        }
        assertEquals(3, version(fresh));
        byte[] freshDigest = sha256(fresh);
        Path rejectedTarget = directory.resolve("already-current");
        assertEquals(SchedulerError.REQUEST_CONFLICT,
                assertThrows(SchedulerException.class, () -> EmbeddedSchedulerStore.upgradeCopy(fresh, rejectedTarget, MAPPER)).getError());
        assertArrayEquals(freshDigest, sha256(fresh));
        assertThrows(SchedulerException.class, () -> open(rejectedTarget));
        try (var store = open(fresh)) {
            assertNull(store.findRun("absent"));
        }
    }

    /** 不能只相信版本号：缺时间列、缺索引、索引错列或允许空时间的 schema 2 均保持隔离。 */
    @Test
    void testIncompleteSchemaTwoIsRejectedBeforeVersionAdvance() throws Exception {
        for (String defect : List.of("missing-columns", "missing-index", "wrong-index", "nullable-time")) {
            Path source = directory.resolve("source-" + defect);
            Path target = directory.resolve("target-" + defect);
            int schemaVersion = defect.equals("missing-columns") ? 1 : 2;
            try (var old = new LegacyEmbeddedDatabase(source, schemaVersion)) {
                old.addRun(KEY, "original", TIME, JobRunState.FAILED);
                switch (defect) {
                    case "missing-columns" -> old.jdbc().update("UPDATE t_tianshu_schema SET schema_version=2");
                    case "missing-index" -> old.jdbc().execute("DROP INDEX idx_run_recent");
                    case "wrong-index" -> {
                        old.jdbc().execute("DROP INDEX idx_run_recent_state");
                        old.jdbc().execute("CREATE INDEX idx_run_recent_state ON t_tianshu_run(application,job_name,state,run_id)");
                    }
                    case "nullable-time" -> old.jdbc().execute("ALTER TABLE t_tianshu_run ALTER COLUMN accepted_nano DROP NOT NULL");
                    default -> throw new IllegalArgumentException(defect);
                }
            }
            assertRejectedCopy(source, target);
        }
    }

    /** schema 2 的身份与受理时间索引必须对应原快照，不能将矛盾或不可读历史标记为升级成功。 */
    @Test
    void testSchemaTwoSnapshotMismatchIsRejected() throws Exception {
        for (String defect : List.of("identity", "time", "invalid-json")) {
            Path source = directory.resolve("source-" + defect);
            Path target = directory.resolve("target-" + defect);
            try (var old = new LegacyEmbeddedDatabase(source, 2)) {
                old.addRun(KEY, "original", TIME, JobRunState.FAILED);
                switch (defect) {
                    case "identity" -> {
                        String json = old.jdbc().queryForObject("SELECT snapshot FROM t_tianshu_run", String.class);
                        ObjectNode snapshot = (ObjectNode) MAPPER.readTree(json);
                        snapshot.put("runId", "different");
                        old.jdbc().update("UPDATE t_tianshu_run SET snapshot=?", MAPPER.writeValueAsString(snapshot));
                    }
                    case "time" -> old.jdbc().update("UPDATE t_tianshu_run SET accepted_nano=accepted_nano+1");
                    case "invalid-json" -> old.jdbc().update("UPDATE t_tianshu_run SET snapshot='{}'");
                    default -> throw new IllegalArgumentException(defect);
                }
            }
            assertRejectedCopy(source, target);
        }
    }

    private static void assertRejectedCopy(Path source, Path target) throws Exception {
        byte[] sourceDigest = sha256(source);
        assertEquals(SchedulerError.UNAVAILABLE,
                assertThrows(SchedulerException.class, () -> EmbeddedSchedulerStore.upgradeCopy(source, target, MAPPER)).getError());
        assertTrue(Files.exists(target.resolve("upgrade.in-progress")));
        assertThrows(SchedulerException.class, () -> open(target));
        assertEquals(2, version(target), "未验证完整的旧库不能写入 schema 3 完成标记");
        assertArrayEquals(sourceDigest, sha256(source));
    }

    private static Map<String, List<String>> snapshots(JdbcTemplate jdbc) {
        Map<String, List<String>> result = new LinkedHashMap<>();
        for (String table : List.of("job", "run", "work", "attempt")) {
            result.put(table, jdbc.queryForList("SELECT snapshot FROM t_tianshu_" + table, String.class));
        }
        result.put("receipts", jdbc.queryForList("SELECT receipt FROM t_tianshu_request ORDER BY operation,request_key", String.class));
        return result;
    }

    private static byte[] sha256(Path path) throws Exception {
        return MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path.resolve("scheduler.mv.db")));
    }

    private static int version(Path path) throws Exception {
        try (var connection = DriverManager.getConnection(url(path), "sa", "");
             var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT schema_version FROM t_tianshu_schema WHERE id=1")) {
            assertTrue(rows.next());
            return rows.getInt(1);
        }
    }

    private static String url(Path path) {
        return "jdbc:h2:file:" + path.resolve("scheduler") + ";IFEXISTS=TRUE;DB_CLOSE_ON_EXIT=FALSE";
    }

    private static EmbeddedSchedulerStore open(Path path) {
        return EmbeddedSchedulerStore.open(path, MAPPER, new SpringCronScheduleCalculator());
    }
}
