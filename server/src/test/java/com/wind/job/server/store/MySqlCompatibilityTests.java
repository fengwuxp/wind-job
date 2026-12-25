package com.wind.job.server.store;

import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.enums.AttemptStatus;
import com.wind.job.core.enums.JobRunStatus;
import com.wind.job.core.protocol.AttemptLogBatch;
import com.wind.job.core.protocol.JobRegistration;
import com.wind.job.core.protocol.ShardExecutionTask;
import com.wind.job.core.protocol.WorkerCompleteRequest;
import com.wind.job.core.protocol.WorkerHeartbeatRequest;
import com.wind.job.core.protocol.WorkerPollRequest;
import com.wind.job.core.protocol.WorkerRegisterRequest;
import com.wind.job.server.clock.DbCalibratedClock;
import com.wind.job.server.domain.JobKey;
import com.wind.job.server.observability.AsyncAlertDispatcher;
import com.wind.job.server.observability.ServerMetrics;
import com.wind.job.server.service.Scheduler;
import com.wind.job.server.service.SchedulerSettings;
import com.wind.job.server.spi.JobAlertEvent;
import com.wind.job.server.spi.WindJobTriggerStrategy;
import com.wind.job.server.spi.WindShardAllocationStrategy;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.h2.jdbcx.JdbcDataSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 核验 H2 与 MySQL 8 建表结构及 InnoDB 的索引长度。默认在 H2 执行调度用例，真实 MySQL 需单独配置。
 */
class MySqlCompatibilityTests {

    private static final int INNODB_MAX_KEY_BYTES = 3072;
    private static final Set<String> UNICODE_IDENTIFIERS = Set.of("app_code", "app_name", "owner_name",
            "job_code", "job_name", "handler_name", "worker_id", "target_worker_id", "lease_owner", "operator_name");
    private static final Pattern TABLE_BLOCK = Pattern.compile(
            "CREATE\\s+TABLE\\s+IF\\s+NOT\\s+EXISTS\\s+(\\w+)\\s*\\((.*?)\\)\\s*(?:ENGINE=[^;]+)?;",
            Pattern.DOTALL | Pattern.CASE_INSENSITIVE);
    private static final Pattern STANDALONE_INDEX = Pattern.compile(
            "CREATE\\s+INDEX\\s+IF\\s+NOT\\s+EXISTS\\s+(\\w+)\\s+ON\\s+(\\w+)\\s*\\(([^)]+)\\)",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern INLINE_KEY = Pattern.compile(
            "^(?:PRIMARY\\s+KEY|CONSTRAINT\\s+(\\w+)\\s+UNIQUE|INDEX\\s+(\\w+))\\s*\\(([^)]+)\\)$",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern COLUMN_DEF = Pattern.compile(
            "^(\\w+)\\s+(VARCHAR\\((\\d+)\\)|BIGINT|INT|BOOLEAN|CLOB|MEDIUMTEXT)(?=$|\\s)(.*)$",
            Pattern.CASE_INSENSITIVE);

    /**
     * 核对两套脚本的列类型、可空性与键定义。H2 标识列按 UTF-16 代码单元预留双倍宽度。
     *
     * @throws IOException 建表脚本读取失败
     */
    @Test
    void testH2AndMySqlSchemasMatchAndFitInnoDbUtf8mb4KeyLimit() throws IOException {
        Map<String, TableSpec> h2Tables = parseSchema(readResource(new H2SqlDialect().schemaResource()));
        Map<String, TableSpec> mysqlTables = parseSchema(readResource(new MySqlDialect().schemaResource()));

        assertEquals(h2Tables.keySet(), mysqlTables.keySet(), "H2 与 MySQL 表集合必须完全一致");
        assertEquals(7, mysqlTables.size());

        for (Map.Entry<String, TableSpec> entry : mysqlTables.entrySet()) {
            String tableName = entry.getKey();
            TableSpec mysql = entry.getValue();
            TableSpec h2 = h2Tables.get(tableName);
            assertEquals(h2.columns.keySet(), mysql.columns.keySet(), "表列集合不一致: " + tableName);
            assertEquals(h2.keys, mysql.keys, "表主键/唯一键/索引定义不一致: " + tableName);
            mysql.columns.forEach((name, column) ->
                    assertEquals(column.h2Equivalent(name), h2.columns.get(name), tableName + "." + name));

            for (Map.Entry<String, List<String>> keyEntry : mysql.keys.entrySet()) {
                long totalBytes = 0;
                for (String colName : keyEntry.getValue()) {
                    ColumnSpec column = mysql.columns.get(colName);
                    assertNotNull(column, () -> tableName + " 索引引用了不存在的列 " + colName);
                    totalBytes += column.innoDbUtf8mb4KeyBytes();
                }
                assertTrue(totalBytes <= INNODB_MAX_KEY_BYTES,
                        tableName + "." + keyEntry.getKey() + " 索引字节数 " + totalBytes + " 超过 InnoDB 3072 上限");
            }
        }
    }

    /**
     * 在 H2 的 MySQL 兼容模式下验证领取、心跳日志合并、状态过滤与历史清理。
     */
    @Test
    void testFullLifecycleQueriesExecuteCleanlyUnderMySqlCompatibilityMode() {
        JdbcDataSource dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:" + UUID.randomUUID()
                + ";MODE=MySQL;DATABASE_TO_LOWER=TRUE;CASE_INSENSITIVE_IDENTIFIERS=TRUE;DB_CLOSE_DELAY=-1");
        new ResourceDatabasePopulator(new ClassPathResource(new H2SqlDialect().schemaResource())).execute(dataSource);
        Store store = Store.create(dataSource, JsonMapper.builder().build());
        verifyLifecycleAndRetention(store, Instant.parse("2026-12-24T06:00:00Z"));
    }

    /**
     * {@code WIND_JOB_TEST_MYSQL_URL} 必须指向本次测试独占的全新空库。
     * 实际提交建表、调度和全库清理事务，测试结束后保留表结构，不复用该库。
     */
    @Test
    @EnabledIfEnvironmentVariable(named = "WIND_JOB_TEST_MYSQL_URL", matches = ".+")
    void testLiveMySql8SchemaClockAndLifecycle() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(System.getenv("WIND_JOB_TEST_MYSQL_URL"));
        config.setUsername(System.getenv("WIND_JOB_TEST_MYSQL_USER"));
        config.setPassword(System.getenv("WIND_JOB_TEST_MYSQL_PASSWORD"));
        try (HikariDataSource dataSource = new HikariDataSource(config)) {
            JdbcTemplate jdbc = new JdbcTemplate(dataSource);
            assertEquals(0L, jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.tables"
                    + " WHERE table_schema = DATABASE()", Long.class), "全库历史清理测试需要独占的全新 MySQL 空库");
            JdbcSqlDialect dialect = StoreSchema.initialize(dataSource);
            assertInstanceOf(MySqlDialect.class, dialect);
            DbCalibratedClock clock = new DbCalibratedClock(dataSource, dialect);
            assertTrue(clock.now().isAfter(Instant.parse("2020-01-01T00:00:00Z")));
            Store store = Store.create(dataSource, JsonMapper.builder().build());
            verifyLifecycleAndRetention(store, clock.now());
        }
    }

    /**
     * 验证一轮分片执行及失败收口，推进测试时钟后验证清理运行、分片、尝试和审计。
     *
     * @param store    专用的空调度库
     * @param baseTime 首次注册和执行的时间
     */
    private static void verifyLifecycleAndRetention(Store store, Instant baseTime) {
        String app = "mysql-verify-" + UUID.randomUUID().toString().substring(0, 8);
        AtomicReference<Instant> now = new AtomicReference<>(baseTime);
        SchedulerSettings settings = new SchedulerSettings(Duration.ofSeconds(30), Duration.ofSeconds(10),
                Duration.ofSeconds(30), Duration.ofSeconds(30), Duration.ofSeconds(1), Duration.ofMinutes(5),
                50, 3, Duration.ofHours(1));
        ServerMetrics metrics = new ServerMetrics();
        List<JobAlertEvent> capturedAlerts = new CopyOnWriteArrayList<>();
        try (AsyncAlertDispatcher alerts = new AsyncAlertDispatcher(capturedAlerts::add, metrics)) {
            Scheduler scheduler = Scheduler.create(store, now::get, settings,
                    WindJobTriggerStrategy.withDefaults(), WindShardAllocationStrategy.fairLoad(), metrics, alerts);

            WindJobDefinition job = WindJobDefinition.builder("syncOrders").manual().sharding(2).build();
            scheduler.leases().register(new WorkerRegisterRequest(app, "node-1", Set.of("syncOrders"), 4,
                    List.of(new JobRegistration(job, true))));
            assertTrue(scheduler.governance().apps().contains(app));

            String runId = scheduler.governance().triggerJob(app, "syncOrders", Map.of("batch", 1), null, "req-1", "tester");
            List<ShardExecutionTask> initialClaims = scheduler.leases().tryClaim(new WorkerPollRequest(app, "node-1", 2, 0)).tasks();
            assertEquals(2, initialClaims.size());

            // 推进 21 秒使未确认孤儿租约由心跳收回，覆盖 MySQL 兼容模式下的三列 IN 告警摘要查询。
            now.set(baseTime.plusSeconds(21));
            scheduler.leases().heartbeat(new WorkerHeartbeatRequest(app, "node-1", 1, List.of(), List.of()));

            List<ShardExecutionTask> tasks = scheduler.leases().tryClaim(new WorkerPollRequest(app, "node-1", 2, 0)).tasks();
            assertEquals(2, tasks.size());

            List<AttemptLogBatch> logBatches = tasks.stream()
                    .map(task -> new AttemptLogBatch(task.attemptId(), List.of("处理分片 " + task.shard().index())))
                    .toList();
            scheduler.leases().heartbeat(new WorkerHeartbeatRequest(app, "node-1", 2,
                    tasks.stream().map(ShardExecutionTask::attemptId).toList(), logBatches));
            assertEquals(List.of("处理分片 0"), scheduler.governance().logs(app, runId, 0, 2));

            assertTrue(scheduler.leases().complete(new WorkerCompleteRequest(app, "node-1",
                    tasks.getFirst().attemptId(), AttemptStatus.SUCCEEDED, false, null, List.of("收尾"))));
            assertTrue(scheduler.leases().complete(new WorkerCompleteRequest(app, "node-1",
                    tasks.getLast().attemptId(), AttemptStatus.FAILED, false, "下游超时", List.of())));

            assertEquals(JobRunStatus.FAILED, scheduler.governance().getRun(app, runId).status());
            assertEquals(1, store.runs().list(app, null, JobRunStatus.FAILED, 1, 10).total());
            assertEquals(0, store.runs().list(app, null, JobRunStatus.SUCCEEDED, 1, 10).total());
            assertEquals(runId, store.runs().list(app, "syncOrders", JobRunStatus.FAILED, 1, 10).items().getFirst().runId());
            assertEquals(0, store.runs().list(app, "other", JobRunStatus.FAILED, 1, 10).total());
            assertTrue(store.runs().list(app, "syncOrders", JobRunStatus.FAILED, 2, 1).items().isEmpty());
            assertEquals(1, store.audits().list(app, 1, 10).total());

            now.set(baseTime.plus(Duration.ofHours(2)));
            assertEquals(1, scheduler.reaper().purgeHistory());
            assertEquals(0, store.runs().list(app, null, null, 1, 10).total());
            assertTrue(store.shards().byRun(runId).isEmpty());
            assertEquals(0, store.attempts().list(runId, 0, 1, 10).total());
            assertEquals(0, store.audits().list(app, 1, 10).total());
            store.jobs().delete(new JobKey(app, "syncOrders"));
            store.workers().remove(app, "node-1");
            scheduler.governance().deleteApp(app, "tester");
            assertTrue(scheduler.governance().apps().isEmpty());
        }
        assertEquals(3, capturedAlerts.size());
        assertTrue(capturedAlerts.stream().anyMatch(e -> e.type() == JobAlertEvent.AlertType.RUN_FAILED
                && "下游超时".equals(e.reason())));
    }

    private static String readResource(String path) throws IOException {
        try (InputStream input = new ClassPathResource(path).getInputStream()) {
            return new String(input.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static Map<String, TableSpec> parseSchema(String rawSql) {
        String cleaned = rawSql.replaceAll("(?m)^\\s*--.*$", "");
        Map<String, TableSpec> tables = new LinkedHashMap<>();
        Matcher tableMatcher = TABLE_BLOCK.matcher(cleaned);
        while (tableMatcher.find()) {
            String tableName = tableMatcher.group(1).toLowerCase(Locale.ROOT);
            TableSpec spec = new TableSpec();
            for (String item : splitTopLevelItems(tableMatcher.group(2))) {
                String line = item.trim();
                if (line.isEmpty()) {
                    continue;
                }
                Matcher keyMatcher = INLINE_KEY.matcher(line);
                if (keyMatcher.matches()) {
                    String keyName = "PRIMARY";
                    if (keyMatcher.group(1) != null) {
                        keyName = "UNIQUE " + keyMatcher.group(1);
                    } else if (keyMatcher.group(2) != null) {
                        keyName = keyMatcher.group(2);
                    }
                    spec.keys.put(keyName.toLowerCase(Locale.ROOT), parseColumns(keyMatcher.group(3)));
                    continue;
                }
                Matcher colMatcher = COLUMN_DEF.matcher(line);
                assertTrue(colMatcher.matches(), "未识别的建表定义 " + tableName + "." + line);
                String colName = colMatcher.group(1).toLowerCase(Locale.ROOT);
                String rawType = colMatcher.group(2).toUpperCase(Locale.ROOT);
                String width = colMatcher.group(3);
                Integer length = width == null ? null : Integer.parseInt(width);
                String tail = colMatcher.group(4).toUpperCase(Locale.ROOT);
                boolean notNull = tail.contains("NOT NULL") || tail.contains("PRIMARY KEY");
                spec.columns.put(colName, new ColumnSpec(rawType, length, notNull));
                if (tail.contains("PRIMARY KEY")) {
                    spec.keys.put("primary", List.of(colName));
                }
            }
            tables.put(tableName, spec);
        }
        Matcher indexMatcher = STANDALONE_INDEX.matcher(cleaned);
        while (indexMatcher.find()) {
            String indexName = indexMatcher.group(1).toLowerCase(Locale.ROOT);
            String tableName = indexMatcher.group(2).toLowerCase(Locale.ROOT);
            tables.get(tableName).keys.put(indexName, parseColumns(indexMatcher.group(3)));
        }
        return tables;
    }

    private static List<String> splitTopLevelItems(String body) {
        List<String> items = new ArrayList<>();
        int depth = 0;
        int start = 0;
        for (int i = 0; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (c == ',' && depth == 0) {
                items.add(body.substring(start, i));
                start = i + 1;
            }
        }
        items.add(body.substring(start));
        return items;
    }

    private static List<String> parseColumns(String list) {
        List<String> cols = new ArrayList<>();
        for (String part : list.split(",")) {
            cols.add(part.trim().toLowerCase(Locale.ROOT));
        }
        return List.copyOf(cols);
    }

    private static final class TableSpec {
        private final Map<String, ColumnSpec> columns = new LinkedHashMap<>();
        private final Map<String, List<String>> keys = new LinkedHashMap<>();
    }

    private record ColumnSpec(String type, @Nullable Integer varcharLength, boolean notNull) {

        ColumnSpec h2Equivalent(String name) {
            if (type.equals("MEDIUMTEXT")) {
                return new ColumnSpec("CLOB", null, notNull);
            }
            if (varcharLength != null && UNICODE_IDENTIFIERS.contains(name)) {
                int length = varcharLength * 2;
                return new ColumnSpec("VARCHAR(" + length + ")", length, notNull);
            }
            return this;
        }

        long innoDbUtf8mb4KeyBytes() {
            if (varcharLength != null) {
                return varcharLength * 4L;
            }
            if (type.startsWith("BIGINT")) {
                return 8;
            }
            if (type.startsWith("INT")) {
                return 4;
            }
            if (type.startsWith("BOOLEAN")) {
                return 1;
            }
            return INNODB_MAX_KEY_BYTES + 1;
        }
    }
}
