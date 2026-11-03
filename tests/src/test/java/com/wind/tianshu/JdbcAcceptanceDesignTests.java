package com.wind.tianshu;

import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.MisfirePolicy;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.RunTriggerType;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkerPhase;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.http.WindJobHttpHandler;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.ScheduleCalculator;
import com.wind.tianshu.support.ScheduleTransitions;
import com.wind.tianshu.support.ScheduleTransitions.Fire;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.jdbc.Sql;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.core.json.JsonWriteFeature;
import tools.jackson.databind.json.JsonMapper;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 关系表受理事务的 H2 设计实验，不实现 SchedulerStore，也不替代正式 Server/Worker 验收。
 * 只验证已给定合法配置的受理、单任务 OPEN 互斥及请求重放；能力登记、完整历史风险、领取和恢复不在本片。
 * 语义时间按 epoch 秒与纳秒无损保存；SQL 时间比较用例不代表完整计划扫描或 Cron 纳秒支持。
 * 验证已确认的 JDBC 普通身份 256、Worker 归属 512 个 UTF-16 单元边界，不收紧正式 core 或旧 H2 Store。
 * 数值任务 ID 仅为内部关联；H2 MySQL 模式不证明真实 MySQL 的锁、索引容量、排序与时区行为。
 *
 * @author wuxp
 * @since 2026-11-01
 */
@NullMarked
@Sql("classpath:jdbc-acceptance-design-schema.sql")
class JdbcAcceptanceDesignTests extends AbstractJdbcTests {

    private static final ExecutionPolicy POLICY = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null);

    private static final List<String> IDENTITY_VALUES = List.of("task", "Task", "task ", "task\u0000", "e\u0301", "\u00e9",
            "\uD800\uDC00", "\uE000", "\uD800", "\uDC00");

    private AdmissionProbe first;

    private AdmissionProbe second;

    @BeforeEach
    void prepareProbes() {
        first = new AdmissionProbe(jdbc, transactionManager, mapper);
        second = new AdmissionProbe(new JdbcTemplate(Objects.requireNonNull(jdbc.getDataSource())), transactionManager, mapper);
    }

    /** 两个连接竞争同一请求，提交一次完整分片，并由新实例从持久事实重放相同结果。 */
    @Test
    void testConcurrentRequestCommitsAllShardsOnceAndReplaysAcrossInstances() throws Exception {
        JobSpec spec = spec("old-input", 3, null);
        createJob(1, spec, null);
        List<Admission> results = together(() -> first.acceptManual(1, 1, "same-request", null),
                () -> second.acceptManual(1, 1, "same-request", null));

        assertEquals(results.getFirst(), results.getLast());
        assertEquals(results.getFirst(), new AdmissionProbe(jdbc, transactionManager, mapper).acceptManual(1, 1, "same-request", null));
        assertEquals(1, count("t_tianshu_design_run"));
        assertEquals(List.of(0, 1, 2), jdbc.queryForList("SELECT shard_index FROM t_tianshu_design_shard ORDER BY shard_index", Integer.class));
        assertEquals(List.of(3, 3, 3), jdbc.queryForList("SELECT shard_count FROM t_tianshu_design_shard ORDER BY shard_index", Integer.class));
        assertEquals(spec, results.getFirst().snapshot());
    }

    /** 手动与到期计划竞争时只有一轮；计划若被阻挡，使用正式规则留下待补偿事实。 */
    @Test
    void testManualAndScheduledAcceptanceShareJobExclusion() throws Exception {
        JobSchedule schedule = schedule("0 0 0 * * *");
        Instant due = databaseNow().atZone(ZoneId.systemDefault()).toLocalDate().atStartOfDay(ZoneId.systemDefault()).toInstant();
        createJob(1, spec("input", 2, schedule), due);
        List<Boolean> accepted = together(() -> {
            try {
                first.acceptManual(1, 1, "manual", null);
                return true;
            } catch (SchedulerException error) {
                assertEquals(SchedulerError.STATE_CONFLICT, error.getError());
                return false;
            }
        }, () -> second.acceptScheduled(1, 1) != null);

        assertEquals(1, accepted.stream().filter(Boolean::booleanValue).count());
        assertEquals(1, count("t_tianshu_design_run"));
        assertEquals(2, count("t_tianshu_design_shard"));
        assertTrue(nextFire(1).isAfter(due));
        String trigger = jdbc.queryForObject("SELECT trigger_kind FROM t_tianshu_design_run", String.class);
        if (RunTriggerType.MANUAL.name().equals(trigger)) {
            assertEquals(due, pendingFire(1));
            assertEquals(RunTriggerType.MISFIRE_BLOCKED.name(), jdbc.queryForObject("SELECT pending_trigger FROM t_tianshu_design_job WHERE id = 1", String.class));
        } else {
            assertEquals(RunTriggerType.SCHEDULED.name(), trigger);
            assertNull(pendingFire(1));
        }
    }

    /** 第二分片的真实约束失败同时回滚运行、首片和计划游标，修复后可重新受理。 */
    @Test
    void testSecondShardFailureRollsBackRunShardsAndScheduleCursor() {
        Instant due = databaseNow().truncatedTo(ChronoUnit.SECONDS);
        createJob(1, spec("input", 3, schedule("* * * * * *")), due);
        jdbc.execute("ALTER TABLE t_tianshu_design_shard ADD CONSTRAINT reject_second_shard CHECK (shard_index <> 1)");
        try {
            assertThrows(DataAccessException.class, () -> first.acceptScheduled(1, 1));
            assertEquals(0, count("t_tianshu_design_run"));
            assertEquals(0, count("t_tianshu_design_shard"));
            assertEquals(due, nextFire(1));
            assertNull(pendingFire(1));
        } finally {
            jdbc.execute("ALTER TABLE t_tianshu_design_shard DROP CONSTRAINT reject_second_shard");
        }
        assertNotNull(second.acceptScheduled(1, 1));
        assertEquals(1, count("t_tianshu_design_run"));
        assertEquals(3, count("t_tianshu_design_shard"));
    }

    /** 持有任务 A 的事务行锁时，任务 B 仍能独立提交，不能退回全局互斥。 */
    @Test
    void testLockedJobDoesNotBlockAnotherJob() throws Exception {
        createJob(1, spec("a", 1, null), null);
        createJob(2, spec("b", 1, null), null);
        try (Connection lock = lockJob(1); var pool = Executors.newSingleThreadExecutor()) {
            try {
                Admission accepted = pool.submit(() -> second.acceptManual(2, 1, "b-request", null)).get(2, TimeUnit.SECONDS);
                assertEquals("b", accepted.snapshot().parameters());
                assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_design_run WHERE job_id = 2", Integer.class));
                assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_design_run WHERE job_id = 1", Integer.class));
            } finally {
                lock.rollback();
            }
        }
    }

    /** 等待锁跨过计划截止点后必须重新向数据库取时，受理时刻不能停留在等待之前。 */
    @Test
    void testDatabaseTimeIsSampledAfterLockWaitCrossesDueTime() throws Exception {
        Instant due = databaseNow().truncatedTo(ChronoUnit.SECONDS).plusSeconds(1);
        createJob(1, spec("input", 1, schedule("* * * * * *")), due);
        try (Connection lock = lockJob(1); var pool = Executors.newSingleThreadExecutor()) {
            CountDownLatch started = new CountDownLatch(1);
            var result = pool.submit(() -> {
                started.countDown();
                return second.acceptScheduled(1, 1);
            });
            Instant releasedAt;
            try {
                assertTrue(started.await(2, TimeUnit.SECONDS));
                awaitBlockedBy(lock);
                assertThrows(TimeoutException.class, () -> result.get(50, TimeUnit.MILLISECONDS));
                awaitDatabaseTime(due);
                releasedAt = databaseNow();
            } finally {
                lock.rollback();
            }
            Admission accepted = result.get(3, TimeUnit.SECONDS);
            assertNotNull(accepted);
            assertFalse(accepted.acceptedAt().isBefore(releasedAt));
            assertFalse(accepted.acceptedAt().isBefore(due));
            assertFalse(accepted.scheduledAt().isBefore(due));
        }
    }

    /** 过期配置不能建立运行或推进计划游标，后续新版本请求仍可受理。 */
    @Test
    void testStaleDefinitionVersionLeavesNoRunOrCursorChange() {
        Instant due = databaseNow().truncatedTo(ChronoUnit.SECONDS);
        createJob(1, spec("input", 2, schedule("* * * * * *")), due);
        jdbc.update("UPDATE t_tianshu_design_job SET definition_version = 2 WHERE id = 1");

        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> first.acceptManual(1, 1, "stale", null)).getError());
        assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                () -> second.acceptScheduled(1, 1)).getError());
        assertEquals(0, count("t_tianshu_design_run"));
        assertEquals(0, count("t_tianshu_design_shard"));
        assertEquals(due, nextFire(1));
        assertEquals(2, first.acceptManual(1, 2, "fresh", null).definitionVersion());
    }

    /** 即使绕过受理辅助器，数据库也必须拒绝同作用域请求和同运行片号重复。 */
    @Test
    void testPhysicalRequestAndShardUniqueness() {
        JobSpec spec = spec("input", 2, null);
        createJob(1, spec, null);
        createJob(2, spec, null);
        insertRun("run-a", 1, "MANUAL", "request");
        assertThrows(DuplicateKeyException.class, () -> insertRun("run-b", 1, "MANUAL", "request"));
        insertRun("run-c", 2, "MANUAL", "request");
        insertRun("run-d", 1, "SCHEDULE", "request");
        jdbc.update("INSERT INTO t_tianshu_design_shard (run_id, shard_index, shard_count) VALUES ('run-a', 0, 2)");
        assertThrows(DuplicateKeyException.class, () -> jdbc.update(
                "INSERT INTO t_tianshu_design_shard (run_id, shard_index, shard_count) VALUES ('run-a', 0, 2)"));
        jdbc.update("INSERT INTO t_tianshu_design_shard (run_id, shard_index, shard_count) VALUES ('run-c', 0, 2)");
        assertEquals(3, count("t_tianshu_design_run"));
        assertEquals(2, count("t_tianshu_design_shard"));
    }

    /** null 覆盖意图与显式相同值不能混同；配置更新后重放仍返回最初参数和分片快照。 */
    @Test
    void testReplayPreservesOriginalOverrideIntentAndFrozenSnapshot() {
        JobSpec old = spec("old", 2, null);
        createJob(1, old, null);
        Admission accepted = first.acceptManual(1, 1, "request", null);
        jdbc.update("UPDATE t_tianshu_design_job SET definition_version = 2, spec_json = ? WHERE id = 1",
                mapper.writeValueAsString(spec("new", 4, null)));

        assertEquals(accepted, second.acceptManual(1, 2, "request", null));
        assertEquals(old, accepted.snapshot());
        assertNull(accepted.requestedParameters());
        assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class,
                () -> second.acceptManual(1, 2, "request", "old")).getError());
        assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class,
                () -> second.acceptManual(1, 2, "request", "changed")).getError());
        createJob(2, old, null);
        Admission explicit = first.acceptManual(2, 1, "request", "override");
        assertEquals("override", explicit.snapshot().parameters());
        assertEquals(explicit, second.acceptManual(2, 1, "request", "override"));
        assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class,
                () -> second.acceptManual(2, 1, "request", null)).getError());
        assertEquals(2, count("t_tianshu_design_run"));
        assertEquals(4, count("t_tianshu_design_shard"));
    }

    /** 纳秒计划时刻经真实受理持久化；新实例重放保留首次时间，不重新检查版本或计划时刻。 */
    @Test
    void testNanosecondScheduledTimeSurvivesAdmissionReplay() {
        createJob(1, spec("input", 2, null), null);
        Instant scheduledAt = Instant.parse("2026-11-01T12:34:56.123456789Z");
        Admission accepted = first.acceptManual(1, 1, "nanosecond-request", null, scheduledAt);

        Admission replayed = new AdmissionProbe(jdbc, transactionManager, mapper)
                .acceptManual(1, 999, "nanosecond-request", null, scheduledAt.plusNanos(1));

        assertEquals(scheduledAt, replayed.scheduledAt());
        assertEquals(accepted, replayed);
        assertEquals(1, count("t_tianshu_design_run"));
        assertEquals(2, count("t_tianshu_design_shard"));
    }

    /** 负 epoch 和 Instant 两端极值保持原始秒与纳秒，不受 SQL 日期范围或精度限制。 */
    @Test
    void testScheduledTimePreservesNegativeEpochAndInstantExtremes() {
        List<Instant> instants = List.of(Instant.ofEpochSecond(-1, 123_456_789), Instant.MIN, Instant.MAX);
        for (int index = 0; index < instants.size(); index++) {
            long jobId = index + 1;
            Instant scheduledAt = instants.get(index);
            createJob(jobId, spec("input", 1, null), null);
            first.acceptManual(jobId, 1, "range-request", null, scheduledAt);

            Admission replayed = second.acceptManual(jobId, 1, "range-request", null, Instant.EPOCH);
            assertEquals(scheduledAt, replayed.scheduledAt());
        }
        assertEquals(3, count("t_tianshu_design_run"));
        assertEquals(3, count("t_tianshu_design_shard"));
    }

    /**
     * SQL 时间比较包含相等时刻，排除晚一纳秒，跨秒和空时间均保持正确。
     * 纳秒游标是物理映射边界输入，不是 Cron 计算结果；不验证完整到期扫描的状态、pending 或分页语义。
     */
    @Test
    void testDueSelectionDistinguishesNanosecondsAcrossEpochSecond() {
        Instant lastNanoBeforeEpoch = Instant.ofEpochSecond(-1, 999_999_999);
        JobSpec spec = spec("input", 1, schedule("* * * * * *"));
        createJob(1, spec, lastNanoBeforeEpoch);
        createJob(2, spec, Instant.EPOCH);
        createJob(3, spec, Instant.EPOCH.plusNanos(1));
        createJob(4, spec("without-schedule", 1, null), null);

        assertEquals(List.of(), first.dueJobIds(lastNanoBeforeEpoch.minusNanos(1)));
        assertEquals(List.of(1L), first.dueJobIds(lastNanoBeforeEpoch));
        assertEquals(List.of(1L, 2L), first.dueJobIds(Instant.EPOCH));
        assertEquals(List.of(1L, 2L, 3L), first.dueJobIds(Instant.EPOCH.plusNanos(1)));
    }

    /** 数据库拒绝半空时间和非法纳秒；可空计划允许同空，运行时间仍必须完整存在。 */
    @Test
    void testPhysicalTimePairConstraintsRejectPartialNullAndInvalidNanos() {
        createJob(1, spec("input", 1, null), null);
        first.acceptManual(1, 1, "time-constraint-request", null);

        for (String prefix : List.of("next_fire", "pending_scheduled")) {
            String update = "UPDATE t_tianshu_design_job SET " + prefix + "_second = ?, " + prefix + "_nano = ? WHERE id = 1";
            assertThrows(DataIntegrityViolationException.class, () -> jdbc.update(update, null, 0));
            assertThrows(DataIntegrityViolationException.class, () -> jdbc.update(update, 0L, null));
            assertThrows(DataIntegrityViolationException.class, () -> jdbc.update(update, 0L, -1));
            assertThrows(DataIntegrityViolationException.class, () -> jdbc.update(update, 0L, 1_000_000_000));
            assertEquals(1, jdbc.update(update, 0L, 999_999_999));
            assertEquals(1, jdbc.update(update, new Object[]{null, null}));
        }
        for (String prefix : List.of("scheduled", "accepted")) {
            String update = "UPDATE t_tianshu_design_run SET " + prefix + "_second = ?, " + prefix + "_nano = ? WHERE job_id = 1";
            assertThrows(DataIntegrityViolationException.class, () -> jdbc.update(update, null, 0));
            assertThrows(DataIntegrityViolationException.class, () -> jdbc.update(update, 0L, null));
            assertThrows(DataIntegrityViolationException.class, () -> jdbc.update(update, new Object[]{null, null}));
            assertThrows(DataIntegrityViolationException.class, () -> jdbc.update(update, 0L, -1));
            assertThrows(DataIntegrityViolationException.class, () -> jdbc.update(update, 0L, 1_000_000_000));
        }
    }

    /** 精确任务身份不合并大小写、尾空格或 Unicode；数据库分页与 Java 字符串顺序一致。 */
    @Test
    void testJobIdentityAndCursorPreserveJavaStringSemantics() {
        List<String> applications = List.of("app", "APP", "app ", "app\u0000", "app\uD800");
        List<String> orderedNames = IDENTITY_VALUES.stream().sorted().toList();
        for (String application : applications) {
            for (String name : IDENTITY_VALUES) {
                JobKey key = new JobKey(application, name);
                JobSpec spec = new JobSpec(name, "input", POLICY, new Sharding(1, Map.of()), null);
                first.insertJob(key, spec);
                assertEquals(spec, second.findJob(key));
                assertEquals(spec, second.acceptManual(key, 1, "request", null).snapshot());
            }
            String cursor = null;
            for (int offset = 0; offset < orderedNames.size(); offset += 3) {
                List<JobKey> page = second.queryJobs(application, cursor, 3);
                List<JobKey> expected = orderedNames.subList(offset, Math.min(offset + 3, orderedNames.size())).stream()
                        .map(name -> new JobKey(application, name)).toList();
                assertEquals(expected, page);
                cursor = page.getLast().name();
            }
            assertEquals(List.of(), first.queryJobs(application, cursor, 3));
        }
        JobKey duplicate = new JobKey("app", "task");
        assertThrows(DuplicateKeyException.class, () -> second.insertJob(duplicate, spec("different", 1, null)));
        assertNull(first.findJob(new JobKey("absent", "task")));
        assertEquals(applications.size() * IDENTITY_VALUES.size(), count("t_tianshu_design_job"));
        assertEquals(applications.size() * IDENTITY_VALUES.size(), count("t_tianshu_design_run"));
    }

    /**
     * 同任务的不同不透明请求身份各自受理，相同身份跨实例重放原结果。
     * 直接关闭 OPEN 只为下个请求准备历史 fixture，不验证任务完成或汇总生命周期。
     */
    @Test
    void testTriggerRequestIdentityIsExactAndReplayable() {
        JobKey key = new JobKey("app", "request-identities");
        first.insertJob(key, spec("input", 1, null));
        for (String requestId : IDENTITY_VALUES) {
            Admission accepted = first.acceptManual(key, 1, requestId, null);
            assertEquals(accepted, second.acceptManual(key, 999, requestId, null));
            assertEquals(1, jdbc.update("UPDATE t_tianshu_design_run SET state = 'SUCCEEDED' WHERE run_id = ?", accepted.runId()));
        }
        assertEquals(IDENTITY_VALUES.size(), count("t_tianshu_design_run"));
        assertEquals(IDENTITY_VALUES.size(), count("t_tianshu_design_shard"));
    }

    /** 身份按 UTF-16 单元限制为 256，超限在副作用前拒绝；业务参数仍可超过该单项身份上限。 */
    @Test
    void testIdentityLengthLimitsRejectWithoutPartialWrites() {
        String application = "a".repeat(256);
        String name = "\uD83D\uDE00".repeat(128);
        String handler = "h".repeat(256);
        String parameters = "p".repeat(1024);
        JobKey key = new JobKey(application, name);
        JobSpec spec = new JobSpec(handler, parameters, POLICY, new Sharding(2, Map.of()), null);
        first.insertJob(key, spec);
        assertEquals(spec, second.findJob(key));
        Admission accepted = second.acceptManual(key, 1, "r".repeat(256), null);
        assertEquals(parameters, accepted.snapshot().parameters());

        for (JobKey oversized : List.of(new JobKey(application + "x", "name"), new JobKey("app", name + "x"))) {
            assertEquals(SchedulerError.REQUEST_CONFLICT,
                    assertThrows(SchedulerException.class, () -> first.insertJob(oversized, spec)).getError());
        }
        JobSpec oversizedHandler = new JobSpec(handler + "x", parameters, POLICY, new Sharding(1, Map.of()), null);
        assertEquals(SchedulerError.REQUEST_CONFLICT,
                assertThrows(SchedulerException.class, () -> first.insertJob(new JobKey("app", "bad-handler"), oversizedHandler)).getError());
        assertEquals(SchedulerError.REQUEST_CONFLICT,
                assertThrows(SchedulerException.class, () -> first.acceptManual(key, 1, "r".repeat(257), null)).getError());
        assertEquals(1, count("t_tianshu_design_job"));
        assertEquals(1, count("t_tianshu_design_run"));
        assertEquals(2, count("t_tianshu_design_shard"));
    }

    /** Store Worker 归属支持 512 个 UTF-16 单元，超限或超长应用均不能留下记录。 */
    @Test
    void testWorkerIdentityLengthAndExactRoundTrip() {
        String application = "a".repeat(256);
        String worker = "\uD800" + "w".repeat(511);
        first.rememberWorker(application, worker);
        assertEquals(worker, second.findWorker(application, worker));
        assertNull(second.findWorker(application, worker.toUpperCase()));
        assertEquals(SchedulerError.REQUEST_CONFLICT,
                assertThrows(SchedulerException.class, () -> first.rememberWorker(application, worker + "x")).getError());
        assertEquals(SchedulerError.REQUEST_CONFLICT,
                assertThrows(SchedulerException.class, () -> first.rememberWorker(application + "x", "worker")).getError());
        assertThrows(DuplicateKeyException.class, () -> second.rememberWorker(application, worker));
        assertEquals(1, count("t_tianshu_design_worker_identity"));
    }

    /** 真实 HTTP 入口生成的最大应用 Worker 归属可进入 JDBC 身份列，无需重写归属公式。 */
    @Test
    @Sql({"classpath:jdbc-schema.sql", "classpath:jdbc-data.sql", "classpath:jdbc-acceptance-design-schema.sql"})
    void testHttpWorkerOwnerFitsStoredIdentityBoundary() throws Exception {
        String application = "a".repeat(256);
        WindJobServer server = new WindJobServer(store, clock, Duration.ofSeconds(30));
        HttpServer http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var requests = Executors.newVirtualThreadPerTaskExecutor();
        try {
            http.setExecutor(requests);
            http.createContext("/worker/", new WindJobHttpHandler(server));
            http.start();
            URI endpoint = URI.create("http://127.0.0.1:" + http.getAddress().getPort() + "/worker/v2/");
            try (HttpSchedulerClient client = new HttpSchedulerClient(endpoint, application, Duration.ofSeconds(5))) {
                client.reportWorkerStatus(new WorkerStatus(application, client.workerId(), 1, WorkerPhase.RUNNING, 1, 0, Map.of()));
                String owner = server.queryWorkers(application, null, 1).getFirst().status().workerId();
                assertEquals(297, owner.length());
                first.rememberWorker(application, owner);
                assertEquals(owner, second.findWorker(application, owner));
            }
        } finally {
            http.stop(0);
            requests.shutdownNow();
            assertTrue(requests.awaitTermination(5, TimeUnit.SECONDS));
            server.shutdownReconciliation();
            assertTrue(server.awaitReconciliationTermination(Duration.ofSeconds(5)));
        }
    }

    /** 已受理 JSON 快照经过 UTF-8 存取边界仍保留孤立代理项，回执重放返回原配置。 */
    @Test
    void testSnapshotJsonPreservesUnpairedSurrogatesAcrossUtf8Boundary() {
        JobSpec spec = new JobSpec("scan-\uD800-\uDC00", "payload-\uDFFF", POLICY, new Sharding(1, Map.of()), null);
        createJob(1, spec, null);
        Admission accepted = first.acceptManual(1, 1, "request-\uD800", null);
        String stored = Objects.requireNonNull(jdbc.queryForObject(
                "SELECT spec_snapshot FROM t_tianshu_design_run WHERE run_id = ?", String.class, accepted.runId()));
        String transferred = new String(stored.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);

        assertEquals(spec, mapper.readValue(transferred, JobSpec.class));
        assertEquals(accepted, second.acceptManual(1, 999, "request-\uD800", null));
    }

    /** 覆盖参数与分片参数经过文本存取边界后仍可重放，不把已受理请求误判为内容冲突。 */
    @Test
    void testOverrideAndShardParametersSurviveUtf8StorageBoundary() {
        String override = "override-\uDFFF";
        String shardParameter = "shard-\uD800";
        JobSpec spec = new JobSpec("scan", "default", POLICY, new Sharding(3, Map.of(0, shardParameter, 1, "")), null);
        createJob(1, spec, null);
        Admission accepted = first.acceptManual(1, 1, "parameter-request", override);
        String storedOverride = jdbc.queryForObject("SELECT requested_parameters FROM t_tianshu_design_run WHERE run_id = ?",
                String.class, accepted.runId());
        String storedShard = jdbc.queryForObject("SELECT shard_parameter FROM t_tianshu_design_shard WHERE run_id = ? AND shard_index = 0",
                String.class, accepted.runId());
        String transferredOverride = new String(storedOverride.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
        String transferredShard = new String(storedShard.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
        jdbc.update("UPDATE t_tianshu_design_run SET requested_parameters = ? WHERE run_id = ?", transferredOverride, accepted.runId());
        jdbc.update("UPDATE t_tianshu_design_shard SET shard_parameter = ? WHERE run_id = ? AND shard_index = 0", transferredShard, accepted.runId());

        assertEquals(accepted, second.acceptManual(1, 999, "parameter-request", override));
        assertEquals(shardParameter, second.findShardParameter(accepted.runId(), 0));
        assertEquals("", second.findShardParameter(accepted.runId(), 1));
        assertNull(second.findShardParameter(accepted.runId(), 2));
        assertEquals(override, second.acceptManual(1, 999, "parameter-request", override).snapshot().parameters());
        createJob(2, spec, null);
        Admission empty = first.acceptManual(2, 1, "empty-request", "");
        assertEquals(empty, second.acceptManual(2, 999, "empty-request", ""));
        assertEquals("", empty.requestedParameters());
        assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class,
                () -> second.acceptManual(2, 999, "empty-request", null)).getError());
        assertEquals(2, count("t_tianshu_design_run"));
        assertEquals(6, count("t_tianshu_design_shard"));
    }

    private JobSpec spec(String parameters, int count, @Nullable JobSchedule schedule) {
        return new JobSpec("scan", parameters, POLICY, new Sharding(count, Map.of(0, "first-partition")), schedule);
    }

    private JobSchedule schedule(String cron) {
        return new JobSchedule(cron, ZoneId.systemDefault().getId(), MisfirePolicy.FIRE_ONCE);
    }

    private void createJob(long id, JobSpec spec, @Nullable Instant nextFire) {
        Long nextSecond = null;
        Integer nextNano = null;
        if (nextFire != null) {
            nextSecond = nextFire.getEpochSecond();
            nextNano = nextFire.getNano();
        }
        jdbc.update("INSERT INTO t_tianshu_design_job (id, application, name, handler_key, definition_version, spec_json, next_fire_second, next_fire_nano) "
                        + "VALUES (?, ?, ?, ?, 1, ?, ?, ?)",
                id, identity("fixture"), identity(Long.toString(id)), identity(spec.handlerKey()), mapper.writeValueAsString(spec), nextSecond, nextNano);
    }

    private void insertRun(String runId, long jobId, String namespace, String requestId) {
        Instant now = databaseNow();
        jdbc.update("INSERT INTO t_tianshu_design_run (run_id, job_id, definition_version, request_namespace, request_id, "
                        + "spec_snapshot, state, trigger_kind, scheduled_second, scheduled_nano, accepted_second, accepted_nano) "
                        + "VALUES (?, ?, 1, ?, ?, ?, 'OPEN', 'MANUAL', ?, ?, ?, ?)",
                runId, jobId, namespace, identity(requestId), mapper.writeValueAsString(spec("input", 2, null)),
                now.getEpochSecond(), now.getNano(), now.getEpochSecond(), now.getNano());
    }

    private int count(String table) {
        return Objects.requireNonNull(jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class));
    }

    private Instant nextFire(long jobId) {
        return Objects.requireNonNull(jdbc.queryForObject("SELECT next_fire_second, next_fire_nano FROM t_tianshu_design_job WHERE id = ?",
                (rows, index) -> readInstant(rows, "next_fire"), jobId));
    }

    private @Nullable Instant pendingFire(long jobId) {
        return jdbc.queryForObject("SELECT pending_scheduled_second, pending_scheduled_nano FROM t_tianshu_design_job WHERE id = ?",
                (rows, index) -> readInstant(rows, "pending_scheduled"), jobId);
    }

    private static @Nullable Instant readInstant(ResultSet rows, String prefix) throws SQLException {
        Long second = rows.getObject(prefix + "_second", Long.class);
        if (second == null) {
            return null;
        }
        return Instant.ofEpochSecond(second, rows.getInt(prefix + "_nano"));
    }

    private static byte[] identity(String value) {
        return identity(value, 256);
    }

    /** 逐 char 大端编码保留 Java 精确身份；Charset 编码会替换孤立代理项，不能用于身份。 */
    private static byte[] identity(String value, int maximumLength) {
        if (value.length() > maximumLength) {
            throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "索引身份超过 UTF-16 单元上限");
        }
        byte[] result = new byte[value.length() * 2];
        for (int index = 0; index < value.length(); index++) {
            char unit = value.charAt(index);
            result[index * 2] = (byte) (unit >>> 8);
            result[index * 2 + 1] = (byte) unit;
        }
        return result;
    }

    private static String readIdentity(byte[] value) {
        char[] units = new char[value.length / 2];
        for (int index = 0; index < units.length; index++) {
            int high = Byte.toUnsignedInt(value[index * 2]);
            int low = Byte.toUnsignedInt(value[index * 2 + 1]);
            units[index] = (char) ((high << 8) | low);
        }
        return new String(units);
    }

    private Instant databaseNow() {
        return Objects.requireNonNull(jdbc.queryForObject("SELECT CURRENT_TIMESTAMP(6)", Timestamp.class)).toInstant();
    }

    private Connection lockJob(long jobId) throws SQLException {
        Connection connection = Objects.requireNonNull(jdbc.getDataSource()).getConnection();
        try {
            connection.setAutoCommit(false);
            try (var statement = connection.prepareStatement("SELECT id FROM t_tianshu_design_job WHERE id = ? FOR UPDATE")) {
                statement.setLong(1, jobId);
                try (var rows = statement.executeQuery()) {
                    assertTrue(rows.next());
                }
            }
            return connection;
        } catch (SQLException | RuntimeException | Error error) {
            connection.close();
            throw error;
        }
    }

    private void awaitDatabaseTime(Instant target) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (databaseNow().isBefore(target)) {
            assertTrue(System.nanoTime() < end, "数据库时间未在限定时间内到达计划点");
            Thread.sleep(5);
        }
    }

    private void awaitBlockedBy(Connection holder) throws SQLException, InterruptedException {
        int sessionId;
        try (var statement = holder.createStatement(); var rows = statement.executeQuery("SELECT SESSION_ID()")) {
            assertTrue(rows.next());
            sessionId = rows.getInt(1);
        }
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (jdbc.queryForObject("SELECT COUNT(*) FROM INFORMATION_SCHEMA.SESSIONS WHERE BLOCKER_ID = ?", Integer.class, sessionId) == 0) {
            assertTrue(System.nanoTime() < end, "未观察到真实数据库行锁等待");
            Thread.sleep(5);
        }
    }

    private <T> List<T> together(Callable<T> left, Callable<T> right) throws Exception {
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var firstResult = pool.submit(() -> {
                ready.countDown();
                assertTrue(start.await(5, TimeUnit.SECONDS));
                return left.call();
            });
            var secondResult = pool.submit(() -> {
                ready.countDown();
                assertTrue(start.await(5, TimeUnit.SECONDS));
                return right.call();
            });
            try {
                assertTrue(ready.await(5, TimeUnit.SECONDS));
            } finally {
                start.countDown();
            }
            return List.of(firstResult.get(5, TimeUnit.SECONDS), secondResult.get(5, TimeUnit.SECONDS));
        }
    }

    /**
     * 仅为本片的配置和结果视图，不新增正式 core 模型。
     *
     * @author wuxp
     * @since 2026-11-01
     */
    private record Admission(String runId, long definitionVersion, JobSpec snapshot, @Nullable String requestedParameters,
                             Instant acceptedAt, Instant scheduledAt, RunTriggerType trigger) {
    }

    /**
     * 待验证的受理事务探针；不实现完整存储契约，不承担业务执行或后继状态规则。
     *
     * @author wuxp
     * @since 2026-11-01
     */
    private static final class AdmissionProbe {

        private final JdbcTemplate jdbc;

        private final TransactionTemplate transaction;

        private final JsonMapper mapper;

        private final ScheduleCalculator scheduleCalculator = new SpringCronScheduleCalculator();

        private AdmissionProbe(JdbcTemplate jdbc, PlatformTransactionManager manager, JsonMapper mapper) {
            this.jdbc = jdbc;
            this.transaction = new TransactionTemplate(manager);
            this.transaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
            this.mapper = mapper.rebuild().enable(JsonWriteFeature.ESCAPE_NON_ASCII).build();
        }

        /** 插入身份与配置 fixture；重复键由数据库拒绝，不实现完整 createJob 的内容幂等规则。 */
        void insertJob(JobKey key, JobSpec spec) {
            jdbc.update("INSERT INTO t_tianshu_design_job (application, name, handler_key, definition_version, spec_json) VALUES (?, ?, ?, 1, ?)",
                    identity(key.application()), identity(key.name()), identity(spec.handlerKey()), mapper.writeValueAsString(spec));
        }

        @Nullable JobSpec findJob(JobKey key) {
            List<JobSpec> results = jdbc.query("SELECT handler_key, spec_json FROM t_tianshu_design_job WHERE application = ? AND name = ?",
                    (rows, index) -> {
                        JobSpec spec = mapper.readValue(rows.getString("spec_json"), JobSpec.class);
                        return new JobSpec(readIdentity(rows.getBytes("handler_key")), spec.parameters(), spec.executionPolicy(), spec.sharding(), spec.schedule());
                    }, identity(key.application()), identity(key.name()));
            return results.isEmpty() ? null : results.getFirst();
        }

        List<JobKey> queryJobs(String application, @Nullable String afterName, int limit) {
            if (limit < 1) {
                throw new SchedulerException(SchedulerError.STATE_CONFLICT, "分页条数必须为正数");
            }
            if (afterName == null) {
                return jdbc.query("SELECT application, name FROM t_tianshu_design_job WHERE application = ? ORDER BY name LIMIT ?",
                        (rows, index) -> new JobKey(readIdentity(rows.getBytes("application")), readIdentity(rows.getBytes("name"))), identity(application), limit);
            }
            return jdbc.query("SELECT application, name FROM t_tianshu_design_job WHERE application = ? AND name > ? ORDER BY name LIMIT ?",
                    (rows, index) -> new JobKey(readIdentity(rows.getBytes("application")), readIdentity(rows.getBytes("name"))), identity(application), identity(afterName), limit);
        }

        Admission acceptManual(JobKey key, long expectedVersion, String requestId, @Nullable String parameters) {
            Long jobId = jdbc.queryForObject("SELECT id FROM t_tianshu_design_job WHERE application = ? AND name = ?", Long.class,
                    identity(key.application()), identity(key.name()));
            return acceptManual(Objects.requireNonNull(jobId), expectedVersion, requestId, parameters);
        }

        void rememberWorker(String application, String workerId) {
            jdbc.update("INSERT INTO t_tianshu_design_worker_identity (application, worker_id) VALUES (?, ?)", identity(application), identity(workerId, 512));
        }

        @Nullable String findWorker(String application, String workerId) {
            List<String> results = jdbc.query("SELECT worker_id FROM t_tianshu_design_worker_identity WHERE application = ? AND worker_id = ?",
                    (rows, index) -> readIdentity(rows.getBytes("worker_id")), identity(application), identity(workerId, 512));
            return results.isEmpty() ? null : results.getFirst();
        }

        @Nullable String findShardParameter(String runId, int index) {
            return jdbc.queryForObject("SELECT shard_parameter FROM t_tianshu_design_shard WHERE run_id = ? AND shard_index = ?",
                    (rows, row) -> decodeParameter(rows.getString("shard_parameter")), runId, index);
        }

        private @Nullable String encodeParameter(@Nullable String value) {
            return value == null ? null : mapper.writeValueAsString(value);
        }

        private @Nullable String decodeParameter(@Nullable String value) {
            return value == null ? null : mapper.readValue(value, String.class);
        }

        Admission acceptManual(long jobId, long expectedVersion, String requestId, @Nullable String parameters) {
            return acceptManual(jobId, expectedVersion, requestId, parameters, null);
        }

        Admission acceptManual(long jobId, long expectedVersion, String requestId, @Nullable String parameters, @Nullable Instant scheduledAt) {
            byte[] requestIdentity = identity(requestId);
            return Objects.requireNonNull(transaction.execute(status -> {
                LockedJob job = lockJob(jobId);
                Instant now = databaseNow();
                Admission previous = findRequest(jobId, "MANUAL", requestIdentity);
                if (previous != null) {
                    if (!Objects.equals(previous.requestedParameters(), parameters)) {
                        throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "同一请求的原始参数覆盖意图不同");
                    }
                    return previous;
                }
                requireVersion(job, expectedVersion);
                if (hasOpenRun(jobId)) {
                    throw new SchedulerException(SchedulerError.STATE_CONFLICT, "本片受理被同任务 OPEN 运行阻挡");
                }
                JobSpec snapshot = job.spec();
                if (parameters != null) {
                    snapshot = new JobSpec(snapshot.handlerKey(), parameters, snapshot.executionPolicy(), snapshot.sharding(), snapshot.schedule());
                }
                Instant requestedTime = scheduledAt == null ? now : scheduledAt;
                return insertRun(jobId, job.version(), "MANUAL", requestIdentity, parameters, snapshot, now, requestedTime, RunTriggerType.MANUAL);
            }));
        }

        /** 仅验证双列的 SQL 时间比较；输入是固定时间样本，不实现完整 queryDueJobs 或 Cron 推进。 */
        List<Long> dueJobIds(Instant sampledAt) {
            return jdbc.queryForList("SELECT id FROM t_tianshu_design_job WHERE next_fire_second < ? "
                            + "OR (next_fire_second = ? AND next_fire_nano <= ?) ORDER BY id",
                    Long.class, sampledAt.getEpochSecond(), sampledAt.getEpochSecond(), sampledAt.getNano());
        }

        @Nullable Admission acceptScheduled(long jobId, long expectedVersion) {
            return transaction.execute(status -> {
                LockedJob job = lockJob(jobId);
                Instant now = databaseNow();
                requireVersion(job, expectedVersion);
                JobSchedule schedule = job.spec().schedule();
                if (schedule == null) {
                    return null;
                }
                var decision = ScheduleTransitions.advance(schedule, Objects.requireNonNull(job.nextFire()), job.pending(), now,
                        hasOpenRun(jobId), scheduleCalculator);
                Fire pending = decision.pending();
                Long pendingSecond = null;
                Integer pendingNano = null;
                String pendingTrigger = null;
                if (pending != null) {
                    pendingSecond = pending.scheduledAt().getEpochSecond();
                    pendingNano = pending.scheduledAt().getNano();
                    pendingTrigger = pending.trigger().name();
                }
                int updated = jdbc.update("UPDATE t_tianshu_design_job SET next_fire_second = ?, next_fire_nano = ?, "
                                + "pending_scheduled_second = ?, pending_scheduled_nano = ?, pending_trigger = ?, "
                                + "gmt_modified = ? WHERE id = ? AND definition_version = ?",
                        decision.nextFireAt().getEpochSecond(), decision.nextFireAt().getNano(),
                        pendingSecond, pendingNano, pendingTrigger, Timestamp.from(now), jobId, expectedVersion);
                if (updated != 1) {
                    throw new SchedulerException(SchedulerError.STATE_CONFLICT, "计划游标的配置版本已变化");
                }
                Fire fire = decision.dispatch();
                if (fire == null) {
                    return null;
                }
                String requestId = job.version() + ":" + fire.scheduledAt();
                return insertRun(jobId, job.version(), "SCHEDULE", identity(requestId), null, job.spec(), now, fire.scheduledAt(), fire.trigger());
            });
        }

        private LockedJob lockJob(long jobId) {
            return Objects.requireNonNull(jdbc.queryForObject("SELECT definition_version, spec_json, next_fire_second, next_fire_nano, "
                    + "pending_scheduled_second, pending_scheduled_nano, pending_trigger FROM t_tianshu_design_job WHERE id = ? FOR UPDATE", (rows, index) -> {
                Instant next = readInstant(rows, "next_fire");
                Instant pending = readInstant(rows, "pending_scheduled");
                Fire fire = null;
                if (pending != null) {
                    fire = new Fire(pending, RunTriggerType.valueOf(rows.getString("pending_trigger")));
                }
                return new LockedJob(rows.getLong("definition_version"), mapper.readValue(rows.getString("spec_json"), JobSpec.class),
                        next, fire);
            }, jobId));
        }

        private Instant databaseNow() {
            return Objects.requireNonNull(jdbc.queryForObject("SELECT CURRENT_TIMESTAMP(6)", Timestamp.class)).toInstant();
        }

        private void requireVersion(LockedJob job, long expectedVersion) {
            if (job.version() != expectedVersion) {
                throw new SchedulerException(SchedulerError.STATE_CONFLICT, "受理依据的配置版本已变化");
            }
        }

        private boolean hasOpenRun(long jobId) {
            return jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_design_run WHERE job_id = ? AND state = 'OPEN'", Integer.class, jobId) > 0;
        }

        private @Nullable Admission findRequest(long jobId, String namespace, byte[] requestId) {
            List<Admission> records = jdbc.query("SELECT run_id, definition_version, spec_snapshot, requested_parameters, "
                            + "accepted_second, accepted_nano, scheduled_second, scheduled_nano, trigger_kind "
                            + "FROM t_tianshu_design_run WHERE job_id = ? AND request_namespace = ? AND request_id = ?",
                    (rows, index) -> new Admission(rows.getString("run_id"), rows.getLong("definition_version"),
                            mapper.readValue(rows.getString("spec_snapshot"), JobSpec.class), decodeParameter(rows.getString("requested_parameters")),
                            Objects.requireNonNull(readInstant(rows, "accepted")), Objects.requireNonNull(readInstant(rows, "scheduled")),
                            RunTriggerType.valueOf(rows.getString("trigger_kind"))), jobId, namespace, requestId);
            if (records.isEmpty()) {
                return null;
            }
            return records.getFirst();
        }

        private Admission insertRun(long jobId, long version, String namespace, byte[] requestId, @Nullable String parameters,
                                    JobSpec snapshot, Instant acceptedAt, Instant scheduledAt, RunTriggerType trigger) {
            String runId = UUID.randomUUID().toString();
            jdbc.update("INSERT INTO t_tianshu_design_run (run_id, job_id, definition_version, request_namespace, request_id, requested_parameters, "
                            + "spec_snapshot, state, trigger_kind, scheduled_second, scheduled_nano, accepted_second, accepted_nano) "
                            + "VALUES (?, ?, ?, ?, ?, ?, ?, 'OPEN', ?, ?, ?, ?, ?)",
                    runId, jobId, version, namespace, requestId, encodeParameter(parameters), mapper.writeValueAsString(snapshot), trigger.name(),
                    scheduledAt.getEpochSecond(), scheduledAt.getNano(), acceptedAt.getEpochSecond(), acceptedAt.getNano());
            Sharding sharding = snapshot.sharding();
            for (int index = 0; index < sharding.count(); index++) {
                jdbc.update("INSERT INTO t_tianshu_design_shard (run_id, shard_index, shard_count, shard_parameter) VALUES (?, ?, ?, ?)",
                        runId, index, sharding.count(), encodeParameter(sharding.parameters().get(index)));
            }
            return new Admission(runId, version, snapshot, parameters, acceptedAt, scheduledAt, trigger);
        }

        /**
         * 持锁读取的实验配置与游标，不承载完整任务状态或执行风险。
         *
         * @author wuxp
         * @since 2026-11-01
         */
        private record LockedJob(long version, JobSpec spec, @Nullable Instant nextFire, @Nullable Fire pending) {
        }
    }
}
