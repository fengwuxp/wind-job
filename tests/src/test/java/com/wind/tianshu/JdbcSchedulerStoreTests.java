package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.JdbcSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.model.request.RerunJobRequest;
import com.wind.tianshu.model.request.UpdateJobRequest;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.logging.AttemptLogArchive;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.AbstractDataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.mock;

/**
 * 共享 JDBC 的正式提供者行为；独立 Store 和连接访问同一 H2，数据库实际承担事务、行锁和唯一约束。
 * H2 MODE=MySQL 不证明 MySQL 驱动、索引页预算或数据库故障切换，不能替代真实部署验收。
 *
 * @author wuxp
 * @since 2026-11-10
 */
@Timeout(30)
class JdbcSchedulerStoreTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private static final SpringCronScheduleCalculator CALCULATOR = new SpringCronScheduleCalculator();

    private static final String SHARED_SCHEMA = "com/wind/tianshu/jdbc/shared-schema.sql";

    private static final HandlerCapability CAPABILITY = new HandlerCapability("shared-v1", RecoveryMode.NONE);

    private static final ExecutionPolicy POLICY = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null);

    private static final Duration LEASE = Duration.ofSeconds(10);

    private static final JobKey KEY = new JobKey("billing", "shared");

    /** 普通任务和固定分片的便捷入口都应拒绝无法绑定的空白处理器，不能留下无法执行的定义。 */
    @Test
    void testJobCreationRejectsBlankHandlerBeforePersisting() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore store = open(database.source())) {
            WindJobScheduler scheduler = new WindJobServer(store, Clock.systemUTC(), LEASE);
            var sharding = new Sharding(2, Map.of());
            assertThrows(IllegalArgumentException.class, () -> scheduler.createJob(KEY, " ", "input", POLICY, JobDefinitionState.ENABLED));
            assertThrows(IllegalArgumentException.class, () -> scheduler.createJob(KEY, " ", "input", POLICY, JobDefinitionState.ENABLED, sharding));
            assertThrows(IllegalArgumentException.class, () -> store.createJob(KEY, " ", "input", POLICY, JobDefinitionState.ENABLED, sharding));
            assertNull(store.findJob(KEY));
        }
    }

    /** 缺失分片配置不得把正式创建请求降级成旧任意工作。 */
    @Test
    void testMissingShardingCannotCreateLegacyDefinition() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore store = open(database.source())) {
            WindJobScheduler scheduler = new WindJobServer(store, Clock.systemUTC(), LEASE);
            assertThrows(NullPointerException.class, () -> scheduler.createJob(KEY, "scan", "input", POLICY, JobDefinitionState.ENABLED, null));
            assertThrows(NullPointerException.class, () -> store.createJob(KEY, "scan", "input", POLICY, JobDefinitionState.ENABLED, null));
            assertNull(store.findJob(KEY));
        }
    }

    /** 调度器默认一片，存储五参入口保留旧工作语义。同一身份重放不能改写既有分片和输入。 */
    @Test
    void testCreationOverloadsPreserveDefinitionAndLegacyWorkScope() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore store = open(database.source()); JdbcSchedulerStore peer = open(database.source())) {
            WindJobScheduler scheduler = new WindJobServer(store, Clock.systemUTC(), LEASE);
            store.declareHandler(KEY.application(), "scan", CAPABILITY);
            var ordinary = scheduler.createJob(KEY, "scan", "input", POLICY, JobDefinitionState.ENABLED);
            var single = new Sharding(1, Map.of());
            assertEquals(single, ordinary.sharding());
            assertEquals(ordinary, peer.createJob(KEY, new JobSpec("scan", "input", POLICY, single, null), JobDefinitionState.ENABLED));
            var run = scheduler.triggerJob(KEY, "trigger", null);
            assertEquals(1, peer.queryWorkItems(run.runId(), null, 2).size());

            JobKey batch = new JobKey(KEY.application(), "batch");
            var sharding = new Sharding(2, Map.of(1, "east"));
            var fixed = peer.createJob(batch, "scan", "input", POLICY, JobDefinitionState.ENABLED, sharding);
            assertEquals(fixed, scheduler.createJob(batch, "scan", "input", POLICY, JobDefinitionState.ENABLED, sharding));
            assertEquals(sharding, scheduler.triggerJob(batch, "trigger", null).sharding());
            assertError(SchedulerError.REQUEST_CONFLICT,
                    () -> scheduler.createJob(batch, "scan", "input", POLICY, JobDefinitionState.ENABLED));

            JobKey legacy = new JobKey(KEY.application(), "legacy");
            var original = peer.createJob(legacy, "scan", "input", POLICY, JobDefinitionState.ENABLED);
            assertNull(original.sharding());
            assertError(SchedulerError.REQUEST_CONFLICT,
                    () -> scheduler.createJob(legacy, "scan", "input", POLICY, JobDefinitionState.ENABLED));
            assertError(SchedulerError.STATE_CONFLICT, () -> scheduler.triggerJob(legacy, "trigger", null));
            assertEquals(original, scheduler.findJob(legacy));
        }
    }

    /** 旧回报不能缺省后继断言。安全让出可跨节点立即续做，旧回执重放不能覆盖新授权。 */
    @Test
    @SuppressWarnings("deprecation")
    void testConditionalYieldPreservesBudgetAndReplaysBeforeCheckingVersions() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore peer = open(database.source())) {
            var capability = new HandlerCapability("batch-v1", RecoveryMode.NONE, true);
            var policy = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ofHours(1), Duration.ofMinutes(1), null);
            first.declareHandler(KEY.application(), "scan", capability);
            first.createJob(KEY, "scan", "data", policy, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
            var run = first.acceptShardRun(KEY, 1, "run", Instant.EPOCH, null);
            var handlers = Map.of("scan", capability);
            var request = ClaimWorkRequest.withStartPermit(KEY.application(), "one", "first", handlers, 1);
            var grant = first.claimShards(request, LEASE).getFirst();
            String attemptId = grant.context().attemptId();
            first.startAttempt(attemptId, "one", "start");
            var work = peer.findWorkItem(grant.context().shardRunId());
            var report = new ReportExecutionRequest(attemptId, "one", ExecutionOutcome.STOPPED, "已让出", false, true);

            assertFalse(peer.completeAttempt(report, run.version(), work.version() + 1, JobWorkItemState.READY));
            assertError(SchedulerError.STATE_CONFLICT, () -> peer.completeAttempt(report, run.version(), work.version(), null));
            assertEquals(ExecutionAttemptState.ACTIVE, first.findAttempt(attemptId).state());
            assertTrue(first.completeAttempt(report, run.version(), work.version(), JobWorkItemState.READY));
            assertEquals(ExecutionAttemptState.YIELDED, peer.findAttempt(attemptId).state());
            var resumed = peer.claimShards(ClaimWorkRequest.withStartPermit(KEY.application(), "two", "next", handlers, 1), LEASE).getFirst();
            assertEquals(work.workItemId(), resumed.context().shardRunId());
            assertEquals(2, resumed.context().attemptNumber());
            assertTrue(peer.completeAttempt(report, -1, -1, JobWorkItemState.CANCELLED));
            assertTrue(peer.completeAttempt(report, -1, -1, null), "已受理的相同回报优先重放，不重新核对旧断言");
            assertEquals(resumed.context().attemptId(), first.findWorkItem(work.workItemId()).currentAttemptId());
        }
    }

    /** 未取得开始许可的授权过期后保留拒绝历史。即便失败重试有延迟，原片也可以立即接手。 */
    @Test
    @SuppressWarnings("deprecation")
    void testConditionalExpiryOfUnstartedGrantDoesNotDelayNextClaim() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore peer = open(database.source())) {
            var policy = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ofHours(1), Duration.ofMinutes(1), null);
            first.declareHandler(KEY.application(), "scan", CAPABILITY);
            first.createJob(KEY, "scan", "data", policy, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
            var run = first.acceptShardRun(KEY, 1, "run", Instant.EPOCH, null);
            var grant = first.claimShards(claim(KEY.application(), "one", "first", 1), Duration.ofMillis(100)).getFirst();
            String attemptId = grant.context().attemptId();
            var work = peer.findWorkItem(grant.context().shardRunId());
            await(() -> !database.now().isBefore(grant.leaseExpiresAt()));

            assertFalse(peer.expireAttempt(attemptId, "one", run.version() + 1, work.version(), JobWorkItemState.READY));
            assertError(SchedulerError.STATE_CONFLICT, () -> peer.expireAttempt(attemptId, "one", run.version(), work.version(), null));
            assertEquals(ExecutionAttemptState.GRANTED, first.findAttempt(attemptId).state());
            assertTrue(first.expireAttempt(attemptId, "one", run.version(), work.version(), JobWorkItemState.READY));
            var rejected = peer.findAttempt(attemptId);
            assertEquals(ExecutionAttemptState.REJECTED, rejected.state());
            assertEquals(rejected.finishedAt(), peer.findWorkItem(work.workItemId()).availableAt());
            var next = peer.claimShards(claim(KEY.application(), "two", "next", 1), LEASE).getFirst();
            assertEquals(work.workItemId(), next.context().shardRunId());
            assertEquals(2, next.context().attemptNumber());
        }
    }

    /** 停止入口保留版本和后继断言，缺失断言不能切换到无条件入口。 */
    @Test
    @SuppressWarnings("deprecation")
    void testConditionalStopRejectsMissingSuccessorWithoutChangingReadyWork() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore peer = open(database.source())) {
            create(first, KEY, 1);
            var run = first.acceptShardRun(KEY, 1, "run", Instant.EPOCH, null);
            var work = first.queryWorkItems(run.runId(), null, 1).getFirst();
            var cancelled = peer.requestCancellation(run.runId());
            assertFalse(first.stopWorkItem(work.workItemId(), run.version(), work.version(), JobWorkItemState.CANCELLED));
            assertError(SchedulerError.STATE_CONFLICT,
                    () -> first.stopWorkItem(work.workItemId(), cancelled.version(), work.version(), null));
            assertEquals(work, peer.findWorkItem(work.workItemId()));
            assertTrue(peer.stopWorkItem(work.workItemId()));
            assertEquals(JobWorkItemState.CANCELLED, first.findWorkItem(work.workItemId()).state());
        }
    }

    /** 不同连接竞争同请求，跨实例读取同一完整运行和授权回执；续租与成功回报仍保持原尝试。 */
    @Test
    void testIndependentInstancesReplayConcurrentTriggerAndClaim() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore second = open(database.source());
             var pool = Executors.newFixedThreadPool(2)) {
            create(first, KEY, 2);
            CountDownLatch start = new CountDownLatch(1);
            var left = pool.submit(() -> { start.await(); return first.acceptShardRun(KEY, 1, "trigger", Instant.EPOCH, null); });
            var right = pool.submit(() -> { start.await(); return second.acceptShardRun(KEY, 1, "trigger", Instant.EPOCH, null); });
            start.countDown();
            var run = left.get(5, TimeUnit.SECONDS);
            assertEquals(run, right.get(5, TimeUnit.SECONDS));
            assertEquals(1, database.count("t_tianshu_run"));
            assertEquals(2, database.count("t_tianshu_work"));

            ClaimWorkRequest request = claim(KEY.application(), "worker", "same-claim", 2);
            CountDownLatch claimStart = new CountDownLatch(1);
            var a = pool.submit(() -> { claimStart.await(); return first.claimShards(request, LEASE); });
            var b = pool.submit(() -> { claimStart.await(); return second.claimShards(request, LEASE); });
            claimStart.countDown();
            var granted = a.get(5, TimeUnit.SECONDS);
            var replayed = b.get(5, TimeUnit.SECONDS);
            assertEquals(2, granted.size());
            assertEquals(granted.size(), replayed.size());
            for (int index = 0; index < granted.size(); index++) {
                var original = granted.get(index);
                var replay = replayed.get(index);
                assertEquals(original.context(), replay.context());
                assertEquals(original.leaseExpiresAt(), replay.leaseExpiresAt());
                assertEquals(original.deadlineAt(), replay.deadlineAt());
                String attempt = original.context().attemptId();
                second.startAttempt(attempt, "worker", "start-" + index);
                assertNotNull(first.renew(attempt, "worker", LEASE));
                var report = new ReportExecutionRequest(attempt, "worker", ExecutionOutcome.SUCCEEDED, "完成");
                second.reportAttempt(report);
                first.reportAttempt(report);
                assertEquals(ExecutionAttemptState.SUCCEEDED, first.findAttempt(attempt).state());
            }
            assertTrue(second.closeRun(run.runId(), second.findRun(run.runId()).version()));
            assertEquals(JobRunState.SUCCEEDED, first.findRun(run.runId()).state());
            assertEquals(2, database.count("t_tianshu_attempt"));
        }
    }

    /** 第二项回执与原授权或冻结输入不一致时，跨节点重放须整批拒绝。修复回执后仍可领取原批次。 */
    @ParameterizedTest
    @ValueSource(strings = {"parameters", "runId", "attemptNumber", "jobKey", "duplicate", "workKey", "handlerKey", "scheduledAt", "deadlineAt", "leaseExpiresAt"})
    void testClaimReplayRejectsInconsistentReceipt(String damage) throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore peer = open(database.source())) {
            create(first, KEY, 2);
            var run = first.acceptShardRun(KEY, 1, "trigger", Instant.EPOCH, "original-input");
            var request = claim(KEY.application(), "worker", "claim", 2);
            var original = first.claimShards(request, LEASE);
            assertEquals(2, original.size());
            var works = first.queryWorkItems(run.runId(), null, 2);
            String saved = database.jdbc.queryForObject("SELECT receipt FROM t_tianshu_request WHERE operation='claim'", String.class);
            ObjectNode receipt = (ObjectNode) MAPPER.readTree(saved);
            var assignments = receipt.required("assignments");
            ObjectNode item = (ObjectNode) assignments.get(1);
            ObjectNode context = (ObjectNode) item.required("context");
            switch (damage) {
                case "parameters" -> item.put("parameters", "other-input");
                case "runId" -> context.put("runId", "other-run");
                case "attemptNumber" -> context.put("attemptNumber", original.getLast().context().attemptNumber() + 1);
                case "jobKey" -> ((ObjectNode) context.required("jobKey")).put("name", "other-job");
                case "duplicate" -> item.set("context", assignments.get(0).required("context"));
                case "workKey" -> context.put("workKey", "changed");
                case "handlerKey" -> item.put("handlerKey", "unknown");
                case "scheduledAt" -> context.set("scheduledAt", MAPPER.valueToTree(Instant.EPOCH.plusSeconds(1)));
                case "deadlineAt" -> item.set("deadlineAt", MAPPER.valueToTree(original.getLast().deadlineAt().plusSeconds(1)));
                case "leaseExpiresAt" -> item.set("leaseExpiresAt", MAPPER.valueToTree(original.getLast().leaseExpiresAt().plusSeconds(1)));
                default -> throw new IllegalArgumentException(damage);
            }
            String update = "UPDATE t_tianshu_request SET receipt=? WHERE operation='claim'";
            assertEquals(1, database.jdbc.update(update, MAPPER.writeValueAsString(receipt)));
            assertError(SchedulerError.STATE_CONFLICT, () -> peer.claimShards(request, LEASE));
            assertEquals(works, first.queryWorkItems(run.runId(), null, 2));
            assertEquals(2, database.count("t_tianshu_attempt"));

            assertEquals(1, database.jdbc.update(update, saved));
            var replay = peer.claimShards(request, LEASE);
            assertEquals(original.size(), replay.size());
            for (int index = 0; index < original.size(); index++) {
                var grant = original.get(index);
                var restored = replay.get(index);
                assertEquals(grant.context(), restored.context());
                assertEquals(grant.parameters(), restored.parameters());
                assertEquals(grant.leaseExpiresAt(), restored.leaseExpiresAt());
                assertEquals(grant.deadlineAt(), restored.deadlineAt());
                assertEquals(ExecutionAttemptState.GRANTED, first.findAttempt(grant.context().attemptId()).state());
            }
            assertEquals(2, database.count("t_tianshu_attempt"));
        }
    }

    /** 即使当前授权已续租，也不能用篡改过的回执延长原领取窗口。 */
    @Test
    void testRenewalDoesNotPermitChangedReceiptWindow() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore peer = open(database.source())) {
            create(first, KEY, 1);
            first.acceptShardRun(KEY, 1, "trigger", Instant.EPOCH, null);
            var request = claim(KEY.application(), "worker", "claim", 1);
            var grant = first.claimShards(request, LEASE).getFirst();
            var renewed = peer.renew(grant.context().attemptId(), "worker", Duration.ofSeconds(30));
            Instant changed = grant.leaseExpiresAt().plusSeconds(1);
            assertTrue(changed.isBefore(renewed.leaseExpiresAt()));
            String saved = database.jdbc.queryForObject("SELECT receipt FROM t_tianshu_request WHERE operation='claim'", String.class);
            var receipt = MAPPER.readTree(saved);
            ((ObjectNode) receipt.required("assignments").get(0)).set("leaseExpiresAt", MAPPER.valueToTree(changed));
            String update = "UPDATE t_tianshu_request SET receipt=? WHERE operation='claim'";
            assertEquals(1, database.jdbc.update(update, MAPPER.writeValueAsString(receipt)));
            assertError(SchedulerError.STATE_CONFLICT, () -> peer.claimShards(request, LEASE));
            assertEquals(1, database.jdbc.update(update, saved));
            assertEquals(grant.leaseExpiresAt(), peer.claimShards(request, LEASE).getFirst().leaseExpiresAt());
            assertEquals(renewed.leaseExpiresAt(), first.findAttempt(grant.context().attemptId()).leaseExpiresAt());
        }
    }

    /** 归档、历史查询和开始许可都必须拒绝错配的尝试快照，修复后仍能从原批次开始写入。 */
    @ParameterizedTest
    @ValueSource(strings = {"attemptId", "workItemId", "workerId", "attemptNumber"})
    void testArchiveRejectsMismatchedAttemptSnapshot(String field, @TempDir Path directory) throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore store = open(database.source());
             AttemptLogArchive archive = archive(directory, store)) {
            JobContext context = claimLogAttempt(store);
            String attemptId = context.attemptId();
            String original = database.jdbc.queryForObject("SELECT snapshot FROM t_tianshu_attempt", String.class);
            ObjectNode snapshot = (ObjectNode) MAPPER.readTree(original);
            if (field.equals("attemptNumber")) {
                snapshot.put(field, context.attemptNumber() + 1);
            } else {
                snapshot.put(field, "other");
            }
            assertEquals(1, database.jdbc.update("UPDATE t_tianshu_attempt SET snapshot=?", MAPPER.writeValueAsString(snapshot)));
            ObjectNode body = MAPPER.createObjectNode().put("lastSequence", 0).put("finished", true);
            body.putArray("events");
            assertError(SchedulerError.STATE_CONFLICT, () -> archive.append(KEY.application(), "node", attemptId, 1, body));
            assertError(SchedulerError.STATE_CONFLICT, () -> store.queryAttempts(context.shardRunId(), 0, 1));
            assertError(SchedulerError.STATE_CONFLICT, () -> store.startAttempt(attemptId, "node", "start"));

            assertEquals(1, database.jdbc.update("UPDATE t_tianshu_attempt SET snapshot=?", original));
            assertEquals(ExecutionAttemptState.GRANTED, store.findAttempt(attemptId).state());
            assertEquals("UNKNOWN", archive.query(KEY.application(), attemptId, 0, 10).path("state").stringValue());
            assertEquals(AttemptLogArchive.Outcome.ACCEPTED, archive.append(KEY.application(), "node", attemptId, 1, body));
            var page = archive.query(KEY.application(), attemptId, 0, 10);
            assertEquals(context.runId(), page.path("runId").stringValue());
            assertEquals(context.shardRunId(), page.path("workItemId").stringValue());
        }
    }

    /** 只暴露旧 Store 的代理也不能拼接错属历史，缺失与身份冲突须能区分。 */
    @ParameterizedTest
    @CsvSource({"attempt,attemptId", "work,workItemId", "run,runId"})
    void testLegacyArchiveRejectsInconsistentIdentity(String table, String field, @TempDir Path directory) throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore store = open(database.source());
             AttemptLogArchive archive = archive(directory, mock(SchedulerStore.class, delegatesTo(store)))) {
            String attemptId = claimLogAttempt(store).attemptId();
            assertError(SchedulerError.NOT_FOUND, () -> archive.query(KEY.application(), "missing", 0, 10));
            assertError(SchedulerError.ACCESS_DENIED, () -> archive.query("other", attemptId, 0, 10));
            String original = database.jdbc.queryForObject("SELECT snapshot FROM t_tianshu_" + table, String.class);
            ObjectNode snapshot = (ObjectNode) MAPPER.readTree(original);
            snapshot.put(field, "other");
            assertEquals(1, database.jdbc.update("UPDATE t_tianshu_" + table + " SET snapshot=?", MAPPER.writeValueAsString(snapshot)));
            assertError(SchedulerError.STATE_CONFLICT, () -> archive.query(KEY.application(), attemptId, 0, 10));
        }
    }

    /** 归属快照不能形成可恢复的日志头时必须拒绝写入，修复后重开仍能核对首批。 */
    @Test
    void testArchiveRejectsUnrecoverableHeader(@TempDir Path directory) throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore store = open(database.source())) {
            String attemptId = claimLogAttempt(store).attemptId();
            String original = database.jdbc.queryForObject("SELECT snapshot FROM t_tianshu_run", String.class);
            ObjectNode snapshot = (ObjectNode) MAPPER.readTree(original);
            ((ObjectNode) snapshot.required("jobKey")).put("name", " ");
            SchedulerStore legacy = mock(SchedulerStore.class, delegatesTo(store));
            try (AttemptLogArchive archive = archive(directory, legacy)) {
                assertEquals(1, database.jdbc.update("UPDATE t_tianshu_run SET snapshot=?", MAPPER.writeValueAsString(snapshot)));
                ObjectNode body = MAPPER.createObjectNode().put("lastSequence", 0).put("finished", true);
                body.putArray("events");
                assertError(SchedulerError.STATE_CONFLICT, () -> archive.append(KEY.application(), "node", attemptId, 1, body));
                assertEquals(1, database.jdbc.update("UPDATE t_tianshu_run SET snapshot=?", original));
                assertEquals(AttemptLogArchive.Outcome.ACCEPTED, archive.append(KEY.application(), "node", attemptId, 1, body));
            }
            try (AttemptLogArchive reopened = archive(directory, legacy)) {
                assertEquals(KEY.name(), reopened.query(KEY.application(), attemptId, 0, 10).path("jobName").stringValue());
            }
        }
    }

    /** 存储中的尝试快照无法读取时应明确不可用，不能把持久数据损坏归因于日志请求。 */
    @ParameterizedTest
    @ValueSource(strings = {"{", "null"})
    void testArchiveReportsUnreadableAttempt(String corrupted, @TempDir Path directory) throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore store = open(database.source());
             AttemptLogArchive archive = archive(directory, store)) {
            String attemptId = claimLogAttempt(store).attemptId();
            assertEquals(1, database.jdbc.update("UPDATE t_tianshu_attempt SET snapshot=?", corrupted));
            assertError(SchedulerError.UNAVAILABLE, () -> archive.query(KEY.application(), attemptId, 0, 10));
            assertError(SchedulerError.UNAVAILABLE, () -> store.findAttempt(attemptId));
        }
    }

    /** 正常等待和有效授权均不需要恢复，持有任务锁时扫描仍能结束；取消后仍能跨页停止并收尾。 */
    @Test
    void testReconciliationSkipsLockedWaitingRunUntilCancellation() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore peer = open(database.source());
             var pool = Executors.newSingleThreadExecutor(); Connection blocker = database.source().getConnection()) {
            create(first, KEY, 1000);
            var run = first.acceptShardRun(KEY, 1, "waiting", Instant.EPOCH, null);
            var server = new WindJobServer(peer, Clock.offset(Clock.systemUTC(), Duration.ofHours(1)), LEASE);
            lockJob(blocker, KEY);
            try {
                pool.submit(() -> server.reconcileOpenRuns(null, 128)).get(2, TimeUnit.SECONDS);
            } finally {
                blocker.rollback();
            }
            assertEquals(JobRunState.OPEN, first.findRun(run.runId()).state());
            var waiting = first.queryWorkItems(run.runId(), null, 1000);
            assertEquals(1000, waiting.size());
            assertTrue(waiting.stream().allMatch(work -> work.state() == JobWorkItemState.READY));

            var grant = first.claimShards(claim(KEY.application(), "worker", "reserve", 1), LEASE).getFirst();
            String attemptId = grant.context().attemptId();
            lockJob(blocker, KEY);
            try {
                pool.submit(() -> server.reconcileOpenRuns(null, 128)).get(2, TimeUnit.SECONDS);
            } finally {
                blocker.rollback();
            }
            assertEquals(ExecutionAttemptState.GRANTED, first.findAttempt(attemptId).state());
            first.releaseNotStarted(attemptId, "worker", "release", "尚未执行");
            first.requestCancellation(run.runId());
            server.reconcileOpenRuns(null, 128);
            assertEquals(JobRunState.CANCELLED, first.findRun(run.runId()).state());
            assertEquals(ExecutionAttemptState.REJECTED, first.findAttempt(attemptId).state());
            assertEquals(1, database.count("t_tianshu_attempt"));
        }
    }

    /** 整轮截止按数据库时间判断。到期前不停止等待片，到期后未开始的授权和等待片均可跨页收尾。 */
    @Test
    void testRecoveryUsesDatabaseTimeForPendingAndGrantedShards() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore peer = open(database.source())) {
            var policy = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), Duration.ofSeconds(2));
            first.declareHandler(KEY.application(), "scan", CAPABILITY);
            first.createJob(KEY, "scan", "input", policy, JobDefinitionState.ENABLED, new Sharding(3, Map.of()));
            var run = first.acceptShardRun(KEY, 1, "deadline", Instant.EPOCH, null);
            var grant = first.claimShards(claim(KEY.application(), "worker", "grant", 1), LEASE).getFirst();
            String attemptId = grant.context().attemptId();

            var fast = new WindJobServer(peer, Clock.offset(Clock.systemUTC(), Duration.ofHours(1)), LEASE);
            fast.reconcileOpenRuns(null, 1);
            assertEquals(ExecutionAttemptState.GRANTED, first.findAttempt(attemptId).state());
            var waiting = first.queryWorkItems(run.runId(), null, 3);
            assertEquals(2, waiting.stream().filter(work -> work.state() == JobWorkItemState.READY).count());

            await(() -> !database.now().isBefore(grant.deadlineAt()));
            var slow = new WindJobServer(first, Clock.offset(Clock.systemUTC(), Duration.ofHours(-1)), LEASE);
            slow.reconcileOpenRuns(null, 1);
            assertEquals(JobRunState.FAILED, peer.findRun(run.runId()).state());
            assertEquals(ExecutionAttemptState.REJECTED, peer.findAttempt(attemptId).state());
            var ended = peer.queryWorkItems(run.runId(), null, 3);
            assertEquals(3, ended.size());
            assertTrue(ended.stream().allMatch(work -> work.state() == JobWorkItemState.FAILED && !work.unresolvedExecution()));
        }
    }

    /** 取消会停止尚未到重试时间的片，但不能把仍有效的在途授权当成已退出。 */
    @Test
    void testCancellationStopsDelayedRetryAndKeepsActiveAttempt() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore peer = open(database.source())) {
            var capability = new HandlerCapability("retry", RecoveryMode.AFTER_FAILURE);
            var policy = new ExecutionPolicy(2, RecoveryMode.AFTER_FAILURE, Duration.ofHours(1), Duration.ofMinutes(1), null);
            first.declareHandler(KEY.application(), "scan", capability);
            first.createJob(KEY, "scan", "input", policy, JobDefinitionState.ENABLED, new Sharding(2, Map.of()));
            var run = first.acceptShardRun(KEY, 1, "run", Instant.EPOCH, null);
            var request = ClaimWorkRequest.withStartPermit(KEY.application(), "worker", "both", Map.of("scan", capability), 2);
            var grants = first.claimShards(request, LEASE);
            var delayed = grants.getFirst().context();
            var active = grants.getLast().context();
            first.startAttempt(delayed.attemptId(), "worker", "start-one");
            first.startAttempt(active.attemptId(), "worker", "start-two");
            var server = new WindJobServer(peer, Clock.systemUTC(), LEASE);
            server.report(new ReportExecutionRequest(delayed.attemptId(), "worker", ExecutionOutcome.FAILED, "待重试", true));
            assertTrue(first.findWorkItem(delayed.shardRunId()).availableAt().isAfter(database.now()));
            first.requestCancellation(run.runId());

            server.reconcileOpenRuns(null, 1);
            assertEquals(JobWorkItemState.CANCELLED, first.findWorkItem(delayed.shardRunId()).state());
            assertEquals(ExecutionAttemptState.ACTIVE, first.findAttempt(active.attemptId()).state());
            assertEquals(JobRunState.OPEN, first.findRun(run.runId()).state());
            server.report(new ReportExecutionRequest(active.attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null));
            assertEquals(JobWorkItemState.SUCCEEDED, first.findWorkItem(active.shardRunId()).state());
            assertEquals(JobRunState.CANCELLED, first.findRun(run.runId()).state());
        }
    }

    /** 同一 Worker 的两片均已启动。尝试或工作快照错指第二片时，回报不能改写任一授权、分片或回执。 */
    @ParameterizedTest
    @ValueSource(strings = {"attempt", "work"})
    void testReportRejectsSnapshotFromAnotherActiveShard(String table) throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore store = open(database.source())) {
            create(store, KEY, 2);
            store.acceptShardRun(KEY, 1, "run", Instant.EPOCH, null);
            var grants = store.claimShards(claim(KEY.application(), "worker", "both", 2), LEASE);
            assertEquals(2, grants.size());
            var first = grants.getFirst().context();
            var second = grants.getLast().context();
            store.startAttempt(first.attemptId(), "worker", "start-one");
            store.startAttempt(second.attemptId(), "worker", "start-two");
            var report = new ReportExecutionRequest(first.attemptId(), "worker", ExecutionOutcome.SUCCEEDED, null);
            var server = new WindJobServer(store, Clock.systemUTC(), LEASE);

            boolean attempt = table.equals("attempt");
            byte[] firstId = (attempt ? first.attemptId() : first.shardRunId()).getBytes(StandardCharsets.UTF_16BE);
            byte[] secondId = (attempt ? second.attemptId() : second.shardRunId()).getBytes(StandardCharsets.UTF_16BE);
            String select = "SELECT snapshot FROM t_tianshu_" + table + " WHERE " + table + "_id=?";
            String update = "UPDATE t_tianshu_" + table + " SET snapshot=? WHERE " + table + "_id=?";
            String original = database.jdbc.queryForObject(select, String.class, firstId);
            String misplaced = database.jdbc.queryForObject(select, String.class, secondId);
            assertEquals(1, database.jdbc.update(update, misplaced, firstId));
            assertError(SchedulerError.STATE_CONFLICT, () -> server.report(report));
            assertEquals(0, database.jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_request WHERE operation='report'", Integer.class));
            assertEquals(2, database.jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_attempt a JOIN t_tianshu_work w "
                    + "ON w.work_id=a.work_id AND w.current_attempt=a.attempt_id "
                    + "WHERE a.state='ACTIVE' AND w.state='CLAIMED' AND a.finished_second IS NULL", Integer.class));

            assertEquals(1, database.jdbc.update(update, original, firstId));
            server.report(report);
            assertEquals(ExecutionAttemptState.SUCCEEDED, store.findAttempt(first.attemptId()).state());
            assertEquals(JobWorkItemState.SUCCEEDED, store.findWorkItem(first.shardRunId()).state());
            assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(second.attemptId()).state());
            assertEquals(JobWorkItemState.CLAIMED, store.findWorkItem(second.shardRunId()).state());
            assertEquals(1, database.jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_request WHERE operation='report' AND request_key=?",
                    Integer.class, first.attemptId().getBytes(StandardCharsets.UTF_16BE)));
        }
    }

    /** 锁定任务后不能沿错配的定义快照修改另一个任务。 */
    @Test
    void testStateChangeRejectsSnapshotFromAnotherJob() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore store = open(database.source())) {
            JobKey other = new JobKey(KEY.application(), "other");
            create(store, KEY, 1);
            var original = create(store, other, 1);
            assertEquals(1, database.jdbc.update("UPDATE t_tianshu_job SET snapshot=? WHERE job_name=?",
                    MAPPER.writeValueAsString(original), KEY.name().getBytes(StandardCharsets.UTF_16BE)));
            assertError(SchedulerError.STATE_CONFLICT, () -> store.changeJobState(KEY, 1, JobDefinitionState.PAUSED));
            assertEquals(2, database.jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_job WHERE state='ENABLED' AND version=1", Integer.class));
            assertEquals(original, store.findJob(other));
        }
    }

    /** 损坏的运行不得被授权，同应用其他任务仍可领取。修复后原分片保持原身份可继续执行。 */
    @ParameterizedTest
    @ValueSource(strings = {"invalid-json", "handlerKey", "parameters", "scheduledAt", "acceptedAt", "executionPolicy"})
    void testClaimContinuesPastDamagedRun(String damage) throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore store = open(database.source())) {
            create(store, KEY, 1);
            var broken = store.acceptShardRun(KEY, 1, "broken", Instant.EPOCH, null);
            JobKey other = new JobKey(KEY.application(), "healthy");
            create(store, other, 1);
            var healthy = store.acceptShardRun(other, 1, "healthy", Instant.EPOCH, null);
            byte[] id = broken.runId().getBytes(StandardCharsets.UTF_16BE);
            String original = database.jdbc.queryForObject("SELECT snapshot FROM t_tianshu_run WHERE run_id=?", String.class, id);
            String update = "UPDATE t_tianshu_run SET snapshot=? WHERE run_id=?";
            String damaged = "{";
            if (!damage.equals("invalid-json")) {
                ObjectNode snapshot = (ObjectNode) MAPPER.readTree(original);
                snapshot.remove(damage);
                damaged = MAPPER.writeValueAsString(snapshot);
            }
            assertEquals(1, database.jdbc.update(update, damaged, id));
            var grants = store.claimShards(claim(KEY.application(), "worker", "both", 2), LEASE);
            assertEquals(1, grants.size());
            assertEquals(healthy.runId(), grants.getFirst().context().runId());
            assertEquals(1, database.count("t_tianshu_attempt"));
            assertEquals(1, database.jdbc.update(update, original, id));
            var recovered = store.claimShards(claim(KEY.application(), "worker", "retry", 1), LEASE);
            assertEquals(broken.runId(), recovered.getFirst().context().runId());
        }
    }

    /** 首次回报未提交时必须向 Worker 报告不可用，只有已确认后的收尾故障才允许推迟处理。 */
    @Test
    void testUnavailableReportIsNotAcknowledgedBeforeCommit() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore store = open(database.source())) {
            create(store, KEY, 1);
            var run = store.acceptShardRun(KEY, 1, "run", Instant.EPOCH, null);
            var grant = store.claimShards(claim(KEY.application(), "worker", "grant", 1), LEASE).getFirst();
            String attempt = grant.context().attemptId();
            store.startAttempt(attempt, "worker", "start");
            var report = new ReportExecutionRequest(attempt, "worker", ExecutionOutcome.SUCCEEDED, null);
            var server = new WindJobServer(store, Clock.systemUTC(), LEASE);
            database.jdbc.execute("ALTER TABLE t_tianshu_request ADD CONSTRAINT reject_report CHECK (operation <> 'report')");
            try {
                assertError(SchedulerError.UNAVAILABLE, () -> server.report(report));
                assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(attempt).state());
                assertEquals(JobRunState.OPEN, store.findRun(run.runId()).state());
            } finally {
                database.jdbc.execute("ALTER TABLE t_tianshu_request DROP CONSTRAINT reject_report");
            }
            server.report(report);
            assertEquals(JobRunState.SUCCEEDED, store.findRun(run.runId()).state());
        }
    }

    /** 回报提交后收尾连接失败，跨节点扫描或原请求重放均可独立补关，冲突回报不能改写结果。 */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCommittedReportSurvivesFailureToAcquireClosingConnection(boolean replayFirst) throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore peer = open(database.source())) {
            create(peer, KEY, 1);
            var run = peer.acceptShardRun(KEY, 1, "run", Instant.EPOCH, null);
            var grant = peer.claimShards(claim(KEY.application(), "worker", "claim", 1), LEASE).getFirst();
            String attemptId = grant.context().attemptId();
            peer.startAttempt(attemptId, "worker", "start");
            var report = new ReportExecutionRequest(attemptId, "worker", ExecutionOutcome.SUCCEEDED, "完成");
            AtomicBoolean interrupted = new AtomicBoolean();
            var source = new DriverManagerDataSource(database.url, "sa", "") {
                @Override
                public Connection getConnection() throws SQLException {
                    int receipts = database.jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_request WHERE operation='report'", Integer.class);
                    if (receipts > 0 && interrupted.compareAndSet(false, true)) {
                        throw new SQLException("回报提交后收尾连接暂不可用");
                    }
                    return super.getConnection();
                }
            };
            try (JdbcSchedulerStore store = open(source)) {
                var server = new WindJobServer(store, Clock.systemUTC(), LEASE);
                assertDoesNotThrow(() -> server.report(report));
                assertTrue(interrupted.get(), "必须在回报提交后命中连接故障");
            }
            assertEquals(ExecutionAttemptState.SUCCEEDED, peer.findAttempt(attemptId).state());
            assertEquals(JobWorkItemState.SUCCEEDED, peer.findWorkItem(grant.context().shardRunId()).state());
            assertEquals(JobRunState.OPEN, peer.findRun(run.runId()).state());
            var recovered = new WindJobServer(peer, Clock.systemUTC(), LEASE);
            if (replayFirst) {
                recovered.report(report);
            } else {
                recovered.reconcileOpenRuns(null, 128);
            }
            assertEquals(JobRunState.SUCCEEDED, peer.findRun(run.runId()).state());
            recovered.report(report);
            var conflict = new ReportExecutionRequest(attemptId, "worker", ExecutionOutcome.FAILED, "冲突");
            assertError(SchedulerError.REQUEST_CONFLICT, () -> recovered.report(conflict));
            assertEquals(ExecutionAttemptState.SUCCEEDED, peer.findAttempt(attemptId).state());
            assertEquals(1, database.count("t_tianshu_attempt"));
        }
    }

    /** 串行完成时每片回报都尝试收尾。只统计公开收尾操作的数据库请求量，不依赖具体 SQL 或私有实现。 */
    @Test
    void testSerialShardCompletionKeepsRunOpenUntilLastReportWithBoundedQueries() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore worker = open(database.source()); JdbcSchedulerStore observer = open(database.source())) {
            database.jdbc.execute("SET QUERY_STATISTICS TRUE");
            double small = completeSerially(database, worker, observer, 4);
            double large = completeSerially(database, worker, observer, 32);
            assertTrue(small > 0 && large > 0, "应采集到数据库执行统计");
            assertTrue(large <= small * 2, "分片数增加八倍后，每次收尾平均 SQL 数从 " + small + " 增至 " + large);
        }
    }

    private static double completeSerially(Database database, JdbcSchedulerStore worker, JdbcSchedulerStore observer, int count) {
        JobKey key = new JobKey(KEY.application(), "serial-" + count);
        create(worker, key, count);
        var run = worker.acceptShardRun(key, 1, "trigger", Instant.EPOCH, null);
        long statements = 0;
        for (int index = 0; index < count; index++) {
            var request = claim(key.application(), "worker", key.name() + "-" + index, 1);
            var assignment = worker.claimShards(request, LEASE).getFirst();
            String attempt = assignment.context().attemptId();
            worker.startAttempt(attempt, "worker", "start-" + index);
            worker.reportAttempt(new ReportExecutionRequest(attempt, "worker", ExecutionOutcome.SUCCEEDED, null));
            long before = database.statementCount();
            boolean closed = observer.closeRun(run.runId(), run.version());
            statements += database.statementCount() - before;
            boolean last = index == count - 1;
            assertEquals(last, closed);
            assertEquals(last ? JobRunState.SUCCEEDED : JobRunState.OPEN, worker.findRun(run.runId()).state());
        }
        var completed = observer.findRun(run.runId());
        assertTrue(worker.closeRun(run.runId(), run.version()));
        assertEquals(completed, observer.findRun(run.runId()), "重复收尾不改写已提交的终态");
        return (double) statements / count;
    }

    /** 模拟遗留的未回收授权。即便工作已被标成终态且不再指向该授权，也必须阻止整轮关闭。 */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCloseRunRejectsOutstandingAuthorizationWithoutCurrentPointer(boolean started) throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore store = open(database.source())) {
            create(store, KEY, 1);
            var run = store.acceptShardRun(KEY, 1, "run", Instant.EPOCH, null);
            var grant = store.claimShards(claim(KEY.application(), "worker", "claim", 1), LEASE).getFirst();
            if (started) {
                store.startAttempt(grant.context().attemptId(), "worker", "start");
            }
            assertEquals(1, database.jdbc.update("UPDATE t_tianshu_work SET state='SUCCEEDED', current_attempt=NULL WHERE run_id=?",
                    run.runId().getBytes(StandardCharsets.UTF_16BE)));
            assertFalse(store.closeRun(run.runId(), run.version()));
            assertEquals(JobRunState.OPEN, store.findRun(run.runId()).state());
            assertEquals(started ? ExecutionAttemptState.ACTIVE : ExecutionAttemptState.GRANTED,
                    store.findAttempt(grant.context().attemptId()).state());
        }
    }

    /** A 的数据库行锁只阻挡 A，另一任务 B 可以提交，不能退回应用级或全库互斥。 */
    @Test
    void testLockedJobDoesNotBlockAnotherJob() throws Exception {
        JobKey other = new JobKey(KEY.application(), "other");
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore second = open(database.source());
             var pool = Executors.newFixedThreadPool(2); Connection blocker = database.source().getConnection()) {
            create(first, KEY, 1);
            create(first, other, 1);
            lockJob(blocker, KEY);
            var blocked = pool.submit(() -> first.acceptShardRun(KEY, 1, "blocked", Instant.EPOCH, null));
            try {
                database.awaitBlockedBy(blocker);
                var independent = pool.submit(() -> second.acceptShardRun(other, 1, "independent", Instant.EPOCH, null));
                assertEquals(other, independent.get(2, TimeUnit.SECONDS).jobKey());
                assertFalse(blocked.isDone(), "A 仍由外部连接持有行锁");
            } finally {
                blocker.rollback();
            }
            assertEquals(KEY, blocked.get(5, TimeUnit.SECONDS).jobKey());
            assertEquals(2, database.count("t_tianshu_run"));
        }
    }

    /** 真正等待必要行锁后才取数据库时间；以阻塞会话证据建立顺序，不猜测线程执行毫秒。 */
    @Test
    void testAdmissionSamplesDatabaseTimeAfterJobLockWait() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore store = open(database.source());
             var pool = Executors.newSingleThreadExecutor(); Connection blocker = database.source().getConnection()) {
            create(store, KEY, 1);
            lockJob(blocker, KEY);
            var pending = pool.submit(() -> store.acceptShardRun(KEY, 1, "after-lock", Instant.EPOCH, null));
            Instant releasedAfter;
            try {
                database.awaitBlockedBy(blocker);
                releasedAfter = database.now();
            } finally {
                blocker.rollback();
            }
            var accepted = pending.get(5, TimeUnit.SECONDS);
            assertFalse(accepted.acceptedAt().isBefore(releasedAfter), "受理时间不得使用行锁等待前的样本");
            assertFalse(accepted.acceptedAt().isAfter(database.now()));
        }
    }

    /** Store 的内部嵌套查询看见自己的写入，但返回前已独立提交，宿主外层回滚不能撤销授权。 */
    @Test
    void testOuterTransactionRollbackDoesNotUndoStoreCommit() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA)) {
            DataSource source = database.source();
            try (JdbcSchedulerStore first = open(source); JdbcSchedulerStore second = open(database.source())) {
                TransactionTemplate outer = new TransactionTemplate(new DataSourceTransactionManager(source));
                AtomicReference<String> runId = new AtomicReference<>();
                outer.executeWithoutResult(status -> {
                    create(first, KEY, 2);
                    var run = first.acceptShardRun(KEY, 1, "outer", Instant.EPOCH, null);
                    runId.set(run.runId());
                    assertEquals(2, second.queryWorkItems(run.runId(), null, 10).size());
                    assertEquals(run, second.findRun(run.runId()));
                    var grants = first.claimShards(claim(KEY.application(), "outer-worker", "grant", 2), LEASE);
                    assertEquals(2, grants.size());
                    for (var grant : grants) {
                        assertEquals(ExecutionAttemptState.GRANTED, second.findAttempt(grant.context().attemptId()).state());
                    }
                    status.setRollbackOnly();
                });
                assertNotNull(second.findJob(KEY));
                assertEquals(JobRunState.OPEN, second.findRun(runId.get()).state());
                assertEquals(2, second.queryWorkItems(runId.get(), null, 10).size());
                assertEquals(2, database.count("t_tianshu_attempt"));
            }
        }
    }

    /** 第二片的数据库约束拒绝受理时，运行、首片和回执一起回滚；解除约束后同请求可成功提交。 */
    @Test
    void testSecondShardFailureRollsBackCompleteAdmission() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore second = open(database.source())) {
            create(first, KEY, 2);
            database.jdbc.execute("ALTER TABLE t_tianshu_work ADD CONSTRAINT reject_second CHECK (shard_index <> 1)");
            try {
                assertError(SchedulerError.UNAVAILABLE, () -> first.acceptShardRun(KEY, 1, "same-after-failure", Instant.EPOCH, null));
                assertEquals(0, database.count("t_tianshu_run"));
                assertEquals(0, database.count("t_tianshu_work"));
                assertEquals(0, database.count("t_tianshu_request"));
            } finally {
                database.jdbc.execute("ALTER TABLE t_tianshu_work DROP CONSTRAINT reject_second");
            }
            var run = second.acceptShardRun(KEY, 1, "same-after-failure", Instant.EPOCH, null);
            assertEquals(2, first.queryWorkItems(run.runId(), null, 10).size());
            assertEquals(run, first.acceptShardRun(KEY, 1, "same-after-failure", Instant.EPOCH, null));
        }
    }

    /** 第二片被拒且回滚请求失败时，连接清理不得将未完成的运行与首片提交。 */
    @Test
    void testRollbackFailureDoesNotCommitPartialAdmissionDuringConnectionCleanup() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA)) {
            RollbackFailureDataSource source = new RollbackFailureDataSource(database.source());
            try (JdbcSchedulerStore first = open(source); JdbcSchedulerStore second = open(database.source())) {
                create(first, KEY, 2);
                database.jdbc.execute("ALTER TABLE t_tianshu_work ADD CONSTRAINT reject_second CHECK (shard_index <> 1)");
                try {
                    source.failRollback.set(true);
                    assertError(SchedulerError.UNAVAILABLE,
                            () -> first.acceptShardRun(KEY, 1, "rollback-failure", Instant.EPOCH, null));
                    assertEquals(List.of(), second.queryRuns(KEY, null, 10), "回滚响应失败不能使连接清理提交半个运行");
                    assertEquals(0, database.count("t_tianshu_work"), "第二片失败时首片也必须撤销");
                    assertEquals(0, database.count("t_tianshu_request"), "失败受理不能留下成功回执");
                } finally {
                    database.jdbc.execute("ALTER TABLE t_tianshu_work DROP CONSTRAINT reject_second");
                }
                var run = second.acceptShardRun(KEY, 1, "rollback-failure", Instant.EPOCH, null);
                assertEquals(2, second.queryWorkItems(run.runId(), null, 10).size());
                assertEquals(run, second.acceptShardRun(KEY, 1, "rollback-failure", Instant.EPOCH, null));
                assertEquals(1, second.queryRuns(KEY, null, 10).size());
            }
        }
    }

    /** 最长合法请求键完整进入唯一索引，只有末尾不同的请求独立授权，特殊字符参数原样往返。 */
    @Test
    void testMaximumClaimIdentityAndParameterTextRemainExact() throws Exception {
        String application = "a".repeat(255) + "\uD800";
        String worker = "w".repeat(512);
        String firstId = "r".repeat(255) + "a";
        String secondId = "r".repeat(255) + "b";
        String input = "日期\u0000\uD800\uDC00\uD800\\\"";
        JobKey key = new JobKey(application, "exact-key");
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore second = open(database.source())) {
            first.declareHandler(application, "scan", CAPABILITY);
            first.createJob(key, "scan", input, POLICY, JobDefinitionState.ENABLED, new Sharding(2, Map.of(1, "片\uD800")));
            var run = first.acceptShardRun(key, 1, "trigger", Instant.EPOCH, null);
            var firstRequest = claim(application, worker, firstId, 1);
            var left = first.claimShards(firstRequest, LEASE).getFirst();
            var right = second.claimShards(claim(application, worker, secondId, 1), LEASE).getFirst();
            assertNotEquals(left.context().attemptId(), right.context().attemptId());
            assertEquals(left.context(), second.claimShards(firstRequest, LEASE).getFirst().context());
            assertEquals(input, left.parameters());
            assertEquals(input, right.parameters());
            assertEquals(input, second.findRun(run.runId()).parameters());
            assertEquals(2072, database.jdbc.queryForObject("SELECT MAX(OCTET_LENGTH(request_key)) FROM t_tianshu_request WHERE operation='claim'", Integer.class));
            assertEquals(2, database.jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_request WHERE operation='claim'", Integer.class));
            assertEquals(2, database.count("t_tianshu_attempt"));
            assertError(SchedulerError.REQUEST_CONFLICT, () -> second.acceptShardRun(key, 1, "trigger", Instant.EPOCH, input));
        }
    }

    /** 普通 open 不创建或升级表：空库、内嵌 schema3 以及不兼容共享版本均明确拒绝并保留现场。 */
    @Test
    void testOpenRejectsAbsentEmbeddedAndUnsupportedSharedSchema() throws Exception {
        try (Database empty = new Database(null)) {
            assertError(SchedulerError.UNAVAILABLE, () -> JdbcSchedulerStore.open(empty.source(), MAPPER, CALCULATOR));
            assertEquals(0, empty.jdbc.queryForObject("SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA='PUBLIC'", Integer.class));
        }
        try (Database embedded = new Database("com/wind/tianshu/jdbc/embedded-schema.sql")) {
            assertError(SchedulerError.UNAVAILABLE, () -> JdbcSchedulerStore.open(embedded.source(), MAPPER, CALCULATOR));
            assertEquals(3, embedded.jdbc.queryForObject("SELECT schema_version FROM t_tianshu_schema WHERE id=1", Integer.class));
        }
        try (Database unfinished = new Database(SHARED_SCHEMA)) {
            unfinished.jdbc.update("DELETE FROM t_tianshu_shared_schema");
            assertError(SchedulerError.UNAVAILABLE, () -> JdbcSchedulerStore.open(unfinished.source(), MAPPER, CALCULATOR));
            assertEquals(0, unfinished.count("t_tianshu_shared_schema"));
            assertEquals(0, unfinished.count("t_tianshu_job"));
        }
        try (Database incompatible = new Database(SHARED_SCHEMA)) {
            incompatible.jdbc.update("UPDATE t_tianshu_shared_schema SET schema_version=999 WHERE id=1");
            assertError(SchedulerError.UNAVAILABLE, () -> JdbcSchedulerStore.open(incompatible.source(), MAPPER, CALCULATOR));
            assertEquals(999, incompatible.jdbc.queryForObject("SELECT schema_version FROM t_tianshu_shared_schema WHERE id=1", Integer.class));
        }
    }

    /** 单实例关闭拒绝其后续操作，外部 DataSource 和另一个 Store 仍可消费同一持久事实。 */
    @Test
    void testCloseDoesNotCloseExternalDataSourceOrPeerStore() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore second = open(database.source())) {
            JobDefinition definition = create(first, KEY, 1);
            first.close();
            assertError(SchedulerError.UNAVAILABLE, () -> first.findJob(KEY));
            assertEquals(definition, second.findJob(KEY));
            var run = second.acceptShardRun(KEY, 1, "peer-after-close", Instant.EPOCH, null);
            assertEquals(1, second.queryWorkItems(run.runId(), null, 10).size());
            assertEquals(1, database.count("t_tianshu_run"));
        }
    }

    /** 同一处理器有两个任务，未开始的授权归还后先服务仍在等待的任务，原片仍可立即接手。 */
    @Test
    void testReleasedGrantYieldsToWaitingJobWithSameHandler() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore second = open(database.source())) {
            for (JobKey key : List.of(KEY, new JobKey(KEY.application(), "other"))) {
                create(first, key, 1);
                first.acceptShardRun(key, 1, "trigger", Instant.EPOCH, null);
            }
            var original = first.claimShards(claim(KEY.application(), "worker", "first", 1), LEASE).getFirst();
            first.releaseNotStarted(original.context().attemptId(), "worker", "release", "授权剩余时间不足");
            second.releaseNotStarted(original.context().attemptId(), "worker", "release", "授权剩余时间不足");

            var waiting = second.claimShards(claim(KEY.application(), "worker", "next", 1), LEASE).getFirst();
            assertNotEquals(original.context().jobKey(), waiting.context().jobKey(), "同一分片反复退回不能饿死另一任务");
            var recovered = first.claimShards(claim(KEY.application(), "peer", "recover", 1), LEASE).getFirst();
            assertEquals(original.context().shardRunId(), recovered.context().shardRunId());
            assertEquals(2, recovered.context().attemptNumber());
            assertEquals(ExecutionAttemptState.REJECTED, first.findAttempt(original.context().attemptId()).state());
        }
    }

    /** 短任务的尝试期限等于 Worker 安全余量，未设整轮期限；同一 Handler 上的正常任务仍应完成。 */
    @Test
    void testUnusableGrantDoesNotStarveAnotherJobOnSameWorker() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore store = open(database.source())) {
            WindJobServer server = new WindJobServer(store, Clock.systemUTC(), LEASE);
            server.declareHandler(KEY.application(), "scan", CAPABILITY);
            Duration margin = Duration.ofSeconds(1);
            var policy = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, margin, null);
            server.createJob(KEY, "scan", "short", policy, JobDefinitionState.ENABLED);
            var shortRun = server.triggerJob(KEY, "short", null);
            JobKey other = new JobKey(KEY.application(), "normal");
            server.createJob(other, "scan", "normal", POLICY, JobDefinitionState.ENABLED);
            var normalRun = server.triggerJob(other, "normal", null);
            AtomicInteger handled = new AtomicInteger();
            var binding = new HandlerBinding<String>("scan", CAPABILITY, value -> value, (input, execution) -> handled.incrementAndGet());
            WindJobWorker worker = new WindJobWorker(server, KEY.application(), "worker", List.of(binding), 1,
                    Duration.ofSeconds(1), Duration.ofSeconds(5), margin);
            try {
                worker.start();
                await(() -> server.findRun(normalRun.runId()).state() == JobRunState.SUCCEEDED);
            } finally {
                worker.shutdown();
                assertTrue(worker.awaitTermination(Duration.ofSeconds(3)));
            }
            assertEquals(1, handled.get());
            var shortWork = store.queryWorkItems(shortRun.runId(), null, 1).getFirst();
            assertEquals(JobWorkItemState.READY, shortWork.state());
            assertEquals(ExecutionAttemptState.REJECTED, store.queryAttempts(shortWork.workItemId(), 0, 1).getFirst().state());
        }
    }

    /** 容量或批次字节预算只够先就绪的 A 时，B 的任务锁不能阻塞 A 的领取和跨节点重放。 */
    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testSingleClaimDoesNotWaitForLaterJobsLock(int capacity) throws Exception {
        JobKey other = new JobKey(KEY.application(), "later");
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore peer = open(database.source());
             var pool = Executors.newSingleThreadExecutor(); Connection blocker = database.source().getConnection()) {
            create(first, KEY, 1);
            create(first, other, 1);
            String parameters = capacity == 1 ? "small" : "中".repeat(24 * 1024);
            var earlier = first.acceptShardRun(KEY, 1, "first", Instant.EPOCH, parameters);
            await(() -> database.now().isAfter(earlier.acceptedAt()));
            var later = first.acceptShardRun(other, 1, "later", Instant.EPOCH, parameters);
            var request = claim(KEY.application(), "worker", "claim", capacity);
            lockJob(blocker, other);
            try {
                var granted = pool.submit(() -> first.claimShards(request, LEASE)).get(2, TimeUnit.SECONDS);
                assertEquals(1, granted.size());
                assertEquals(earlier.runId(), granted.getFirst().context().runId());
                var replay = pool.submit(() -> peer.claimShards(request, LEASE)).get(2, TimeUnit.SECONDS);
                assertEquals(1, replay.size());
                assertEquals(granted.getFirst().context(), replay.getFirst().context());
                assertEquals(granted.getFirst().leaseExpiresAt(), replay.getFirst().leaseExpiresAt());
            } finally {
                blocker.rollback();
            }
            var next = peer.claimShards(claim(KEY.application(), "peer", "next", 1), LEASE).getFirst();
            assertEquals(later.runId(), next.context().runId());
            assertEquals(1, next.context().attemptNumber());
        }
    }

    /** 一个 Worker 只领一片；两节点预选相同的首片时，锁后仍可接手同一运行的另一片。 */
    @Test
    void testClaimCanUseAnotherShardOfLockedRunAfterContention() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA)) {
            var delayed = new PausingDataSource(database.source(), "SELECT version FROM t_tianshu_job", false);
            try (JdbcSchedulerStore first = open(delayed); JdbcSchedulerStore peer = open(database.source());
                 var pool = Executors.newSingleThreadExecutor()) {
                create(peer, KEY, 2);
                peer.acceptShardRun(KEY, 1, "run", Instant.EPOCH, null);
                var pending = pool.submit(() -> first.claimShards(claim(KEY.application(), "first", "first", 1), LEASE));
                try {
                    assertTrue(delayed.paused.await(5, TimeUnit.SECONDS));
                    var winner = peer.claimShards(claim(KEY.application(), "peer", "peer", 1), LEASE).getFirst();
                    delayed.release.countDown();
                    var remaining = pending.get(5, TimeUnit.SECONDS).getFirst();
                    assertNotEquals(winner.context().shardRunId(), remaining.context().shardRunId());
                    assertEquals(2, database.count("t_tianshu_attempt"));
                } finally {
                    delayed.release.countDown();
                }
            }
        }
    }

    /** 首片来自旧库且输入超限，拒绝它不占容量，正常任务在同一请求中获得唯一授权。 */
    @Test
    void testSingleClaimSkipsOversizedLegacyInputAndReplaysHealthyGrant() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA); JdbcSchedulerStore store = open(database.source())) {
            create(store, KEY, 1);
            var old = store.acceptShardRun(KEY, 1, "old", Instant.EPOCH, null);
            var work = store.queryWorkItems(old.runId(), null, 1).getFirst();
            String oversized = "中".repeat(50_000);
            ObjectNode runJson = (ObjectNode) MAPPER.valueToTree(old);
            ObjectNode workJson = (ObjectNode) MAPPER.valueToTree(work);
            database.jdbc.update("UPDATE t_tianshu_run SET snapshot=? WHERE run_id=?",
                    runJson.put("parameters", oversized).toString(), old.runId().getBytes(StandardCharsets.UTF_16BE));
            database.jdbc.update("UPDATE t_tianshu_work SET snapshot=? WHERE work_id=?",
                    workJson.put("parameters", oversized).toString(), work.workItemId().getBytes(StandardCharsets.UTF_16BE));
            JobKey other = new JobKey(KEY.application(), "healthy");
            create(store, other, 1);
            store.acceptShardRun(other, 1, "new", Instant.EPOCH, null);

            var request = claim(KEY.application(), "worker", "one", 1);
            var grant = store.claimShards(request, LEASE).getFirst();
            assertEquals(other, grant.context().jobKey());
            assertEquals(grant.context(), store.claimShards(request, LEASE).getFirst().context());
            assertEquals(JobWorkItemState.FAILED, store.findWorkItem(work.workItemId()).state());
            var history = store.queryAttempts(work.workItemId(), 0, 10);
            assertEquals(1, history.size());
            assertEquals(ExecutionAttemptState.REJECTED, history.getFirst().state());
        }
    }

    /** 前128个READY工作均不匹配能力时仍能检查后页，不能让有能力的后页任务永久饥饿。 */
    @Test
    void testClaimFindsMatchingHandlerBeyondFirstCandidatePage() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore second = open(database.source())) {
            create(first, KEY, 128);
            var earlier = first.acceptShardRun(KEY, 1, "earlier", Instant.EPOCH, null);
            await(() -> database.now().isAfter(earlier.acceptedAt()));
            String lastHandler = "late-handler";
            JobKey key = new JobKey(KEY.application(), "late-job");
            first.declareHandler(key.application(), lastHandler, CAPABILITY);
            first.createJob(key, lastHandler, "late-input", POLICY, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
            var run = first.acceptShardRun(key, 1, "later", Instant.EPOCH, null);
            String lastWork = first.queryWorkItems(run.runId(), null, 1).getFirst().workItemId();
            var request = new ClaimWorkRequest(KEY.application(), "late-page-worker", "late-page-claim", Map.of(lastHandler, CAPABILITY), 1, true);
            var grants = second.claimShards(request, LEASE);
            assertEquals(1, grants.size(), "匹配的READY工作不能因前页能力不匹配而不可领取");
            assertEquals(lastWork, grants.getFirst().context().shardRunId());
            assertEquals(lastHandler, grants.getFirst().handlerKey());
            assertEquals(1, database.count("t_tianshu_attempt"));
            assertEquals(128, database.jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_work WHERE state='READY'", Integer.class));
            assertEquals(grants.getFirst().context(), first.claimShards(request, LEASE).getFirst().context());
        }
    }

    /** 同领取请求可以覆盖不同任务，两实例竞争不能提交两份授权或丢失部分回执。 */
    @Test
    void testConcurrentClaimAcrossJobsCommitsOneCompleteBatch() throws Exception {
        JobKey other = new JobKey(KEY.application(), "second-job");
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore second = open(database.source());
             var pool = Executors.newFixedThreadPool(2)) {
            create(first, KEY, 1);
            create(first, other, 1);
            var leftRun = first.acceptShardRun(KEY, 1, "first-run", Instant.EPOCH, null);
            var rightRun = first.acceptShardRun(other, 1, "second-run", Instant.EPOCH, null);
            ClaimWorkRequest request = claim(KEY.application(), "batch-worker", "same-two-jobs", 2);
            CountDownLatch gate = new CountDownLatch(1);
            var left = pool.submit(() -> { gate.await(); return first.claimShards(request, LEASE); });
            var right = pool.submit(() -> { gate.await(); return second.claimShards(request, LEASE); });
            gate.countDown();
            var granted = left.get(5, TimeUnit.SECONDS);
            var replay = right.get(5, TimeUnit.SECONDS);
            assertEquals(2, granted.size());
            assertEquals(List.of(leftRun.runId(), rightRun.runId()).stream().sorted().toList(),
                    granted.stream().map(value -> value.context().runId()).sorted().toList());
            assertEquals(granted.stream().map(value -> value.context()).toList(), replay.stream().map(value -> value.context()).toList());
            assertEquals(granted.stream().map(value -> value.leaseExpiresAt()).toList(), replay.stream().map(value -> value.leaseExpiresAt()).toList());
            assertEquals(2, database.count("t_tianshu_attempt"));
            assertEquals(1, database.jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_request WHERE operation='claim'", Integer.class));
            for (var assignment : granted) {
                assertEquals(1, second.queryAttempts(assignment.context().shardRunId(), 0, 10).size());
            }
        }
    }

    /** 同请求预选不同Job时，以回执唯一约束决定胜者，败方已经写入的授权必须整体回滚。 */
    @Test
    void testClaimReceiptCollisionRollsBackLosingJobBeforeReplayingWinner() throws Exception {
        JobKey other = new JobKey(KEY.application(), "collision-job");
        try (Database database = new Database(SHARED_SCHEMA)) {
            PausingDataSource beforeFirstJobLock = new PausingDataSource(database.source(), "SELECT version FROM t_tianshu_job", false);
            PausingDataSource beforeClaimReceipt = new PausingDataSource(database.source(), "INSERT INTO t_tianshu_request", true);
            try (JdbcSchedulerStore observer = open(database.source());
                 JdbcSchedulerStore first = open(beforeFirstJobLock); JdbcSchedulerStore second = open(beforeClaimReceipt);
                 var pool = Executors.newFixedThreadPool(2)) {
                create(observer, KEY, 1);
                var firstRun = observer.acceptShardRun(KEY, 1, "first-run", Instant.EPOCH, null);
                ClaimWorkRequest request = claim(KEY.application(), "same-worker", "same-claim", 1);
                var winner = pool.submit(() -> first.claimShards(request, LEASE));
                try {
                    assertTrue(beforeFirstJobLock.paused.await(5, TimeUnit.SECONDS), "第一个实例应在预选A后、取得Job锁前暂停");
                    var temporary = observer.claimShards(claim(KEY.application(), "temporary-worker", "temporary-claim", 1), LEASE).getFirst();
                    assertEquals(firstRun.runId(), temporary.context().runId());
                    create(observer, other, 1);
                    var secondRun = observer.acceptShardRun(other, 1, "second-run", Instant.EPOCH, null);
                    var loser = pool.submit(() -> second.claimShards(request, LEASE));
                    assertTrue(beforeClaimReceipt.paused.await(5, TimeUnit.SECONDS), "第二个实例应在写入B授权后、插入回执前暂停");

                    observer.releaseNotStarted(temporary.context().attemptId(), "temporary-worker", "release", "归还尚未开始的授权");
                    beforeFirstJobLock.release.countDown();
                    var granted = winner.get(5, TimeUnit.SECONDS);
                    assertEquals(1, granted.size());
                    assertEquals(firstRun.runId(), granted.getFirst().context().runId());
                    beforeClaimReceipt.release.countDown();
                    var replay = loser.get(5, TimeUnit.SECONDS);
                    assertEquals(1, replay.size());
                    assertEquals(granted.getFirst().context(), replay.getFirst().context());
                    assertEquals(granted.getFirst().leaseExpiresAt(), replay.getFirst().leaseExpiresAt());
                    assertEquals(granted.getFirst().deadlineAt(), replay.getFirst().deadlineAt());

                    var untouched = observer.queryWorkItems(secondRun.runId(), null, 10).getFirst();
                    assertEquals(JobWorkItemState.READY, untouched.state());
                    assertNull(untouched.currentAttemptId(), "败方B不能留下未收到回执的授权");
                    assertTrue(observer.queryAttempts(untouched.workItemId(), 0, 10).isEmpty());
                    var attempts = observer.queryAttempts(temporary.context().shardRunId(), 0, 10);
                    assertEquals(List.of(ExecutionAttemptState.REJECTED, ExecutionAttemptState.GRANTED),
                            attempts.stream().map(value -> value.state()).toList());
                    assertEquals(temporary.context().attemptId(), attempts.getFirst().attemptId());
                    assertEquals(granted.getFirst().context().attemptId(), attempts.getLast().attemptId());
                    assertEquals(2, database.count("t_tianshu_attempt"));
                    var receipts = database.jdbc.queryForList("SELECT receipt FROM t_tianshu_request WHERE operation='claim'", String.class);
                    assertEquals(2, receipts.size(), "临时领取和竞争胜方各保留一条完整回执");
                    var requests = receipts.stream().map(value -> MAPPER.treeToValue(MAPPER.readTree(value).get("request"), ClaimWorkRequest.class)).toList();
                    assertTrue(requests.contains(request), "竞争回放不得改写胜方原请求内容");
                    assertEquals(granted.getFirst().context(), observer.claimShards(request, LEASE).getFirst().context());
                } finally {
                    beforeFirstJobLock.release.countDown();
                    beforeClaimReceipt.release.countDown();
                }
            }
        }
    }

    /** 回报与回收都等待真实Job锁跨过租约期限；迟到成功必须拒绝，原未知事实不能被覆盖。 */
    @Test
    void testReportAndExpiryRecheckLeaseAfterLockWait() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore second = open(database.source());
             var pool = Executors.newFixedThreadPool(2); Connection blocker = database.source().getConnection()) {
            create(first, KEY, 1);
            var run = first.acceptShardRun(KEY, 1, "expiry-race", Instant.EPOCH, null);
            var assignment = first.claimShards(claim(KEY.application(), "expiring-worker", "claim", 1), Duration.ofSeconds(1)).getFirst();
            String attempt = assignment.context().attemptId();
            first.startAttempt(attempt, "expiring-worker", "start");
            lockJob(blocker, KEY);
            var reporting = pool.submit(() -> {
                try {
                    first.reportAttempt(new ReportExecutionRequest(attempt, "expiring-worker", ExecutionOutcome.SUCCEEDED, "late-success"));
                    return null;
                } catch (SchedulerException failure) {
                    return failure.getError();
                }
            });
            var expiring = pool.submit(() -> second.expireAttempt(attempt, "expiring-worker"));
            try {
                database.awaitBlockedBy(blocker);
                await(() -> !database.now().isBefore(assignment.leaseExpiresAt()));
            } finally {
                blocker.rollback();
            }
            assertEquals(SchedulerError.EXECUTION_EXPIRED, reporting.get(5, TimeUnit.SECONDS));
            assertTrue(expiring.get(5, TimeUnit.SECONDS));
            assertEquals(ExecutionAttemptState.EXPIRED, first.findAttempt(attempt).state());
            assertEquals(JobWorkItemState.UNKNOWN, first.findWorkItem(assignment.context().shardRunId()).state());
            assertTrue(first.findWorkItem(assignment.context().shardRunId()).unresolvedExecution());
            assertTrue(first.closeRun(run.runId(), first.findRun(run.runId()).version()));
            assertEquals(JobRunState.UNKNOWN, second.findRun(run.runId()).state());
            assertEquals(0, database.jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_request WHERE operation='report'", Integer.class));
        }
    }

    /** AFTER_FAILURE仍有尝试预算时，ACTIVE租约过期属于未知，不能被当成已确认失败自动重试。 */
    @Test
    void testAfterFailureExpiryKeepsUnknownWithRemainingBudget() throws Exception {
        ExecutionPolicy policy = new ExecutionPolicy(2, RecoveryMode.AFTER_FAILURE, Duration.ZERO, Duration.ofMinutes(1), null);
        verifyExpiredExecutionDoesNotRecover(policy, Duration.ofSeconds(2));
    }

    /** 允许未知恢复但唯一一次预算已消耗时，过期收尾为UNKNOWN，另一Store不能再生成Attempt2。 */
    @Test
    void testExpiredExecutionKeepsUnknownAfterAttemptBudgetExhausted() throws Exception {
        ExecutionPolicy policy = new ExecutionPolicy(1, RecoveryMode.INCLUDING_UNCONFIRMED, Duration.ZERO, Duration.ofMinutes(1), null);
        verifyExpiredExecutionDoesNotRecover(policy, Duration.ofSeconds(2));
    }

    /** 预算尚有余额但整轮截止已到，较长的尝试期限与请求租约不能越过原Run期限恢复执行。 */
    @Test
    void testExpiredExecutionKeepsUnknownAfterRunDeadline() throws Exception {
        ExecutionPolicy policy = new ExecutionPolicy(2, RecoveryMode.INCLUDING_UNCONFIRMED, Duration.ZERO,
                Duration.ofMinutes(1), Duration.ofSeconds(3));
        verifyExpiredExecutionDoesNotRecover(policy, LEASE);
    }

    private static void verifyExpiredExecutionDoesNotRecover(ExecutionPolicy policy, Duration lease) throws Exception {
        HandlerCapability capability = new HandlerCapability("expiry-boundary-v1", policy.recoveryMode());
        Map<String, HandlerCapability> capabilities = Map.of("scan", capability);
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore second = open(database.source())) {
            first.declareHandler(KEY.application(), "scan", capability);
            var definition = first.createJob(KEY, new JobSpec("scan", "original-input", policy, new Sharding(1, Map.of()), null),
                    JobDefinitionState.ENABLED);
            var run = first.acceptShardRun(KEY, definition.version(), "expiry-boundary", Instant.EPOCH, null);
            var request = new ClaimWorkRequest(KEY.application(), "original-worker", "original-claim", capabilities, 1, true);
            var assignment = first.claimShards(request, lease).getFirst();
            String attemptId = assignment.context().attemptId();
            String shardId = assignment.context().shardRunId();
            first.startAttempt(attemptId, "original-worker", "original-start");
            var active = second.findAttempt(attemptId);
            assertEquals(ExecutionAttemptState.ACTIVE, active.state());
            assertEquals(1, active.attemptNumber());
            assertEquals(JobWorkItemState.CLAIMED, second.findWorkItem(shardId).state());
            assertEquals(policy, second.findRun(run.runId()).executionPolicy());
            if (policy.runTimeout() == null) {
                assertEquals(active.claimedAt().plus(policy.attemptTimeout()), active.deadlineAt());
                assertTrue(active.deadlineAt().isAfter(active.leaseExpiresAt()), "租约到期时固定执行期限仍有余量");
            } else {
                Instant runDeadline = run.acceptedAt().plus(policy.runTimeout());
                assertEquals(runDeadline, active.deadlineAt());
                assertEquals(runDeadline, active.leaseExpiresAt(), "实际授权必须被整轮期限裁剪");
                assertTrue(active.claimedAt().plus(lease).isAfter(runDeadline), "请求租约原本足够长，不能把本例归因于短租约");
                assertTrue(active.claimedAt().plus(policy.attemptTimeout()).isAfter(runDeadline));
            }

            await(() -> !database.now().isBefore(active.leaseExpiresAt()));
            if (policy.runTimeout() == null) {
                assertTrue(database.now().isBefore(active.deadlineAt()), "租约边界用例不得等到固定执行期限耗尽");
            }
            assertTrue(second.expireAttempt(attemptId, "original-worker"));
            var expired = first.findAttempt(attemptId);
            assertEquals(ExecutionAttemptState.EXPIRED, expired.state());
            assertEquals(active.claimedAt(), expired.claimedAt());
            assertEquals(active.leaseExpiresAt(), expired.leaseExpiresAt());
            assertEquals(active.deadlineAt(), expired.deadlineAt());
            assertNotNull(expired.finishedAt());
            assertFalse(expired.finishedAt().isBefore(active.leaseExpiresAt()));
            var unknown = first.findWorkItem(shardId);
            assertEquals(JobWorkItemState.UNKNOWN, unknown.state());
            assertTrue(unknown.unresolvedExecution());
            assertNull(unknown.currentAttemptId());
            assertEquals(run.runId(), unknown.runId());
            assertEquals("original-input", unknown.parameters());
            assertTrue(second.closeRun(run.runId(), second.findRun(run.runId()).version()));
            var closed = first.findRun(run.runId());
            assertEquals(JobRunState.UNKNOWN, closed.state());
            assertEquals(run.executionPolicy(), closed.executionPolicy());
            assertEquals(run.parameters(), closed.parameters());

            var recovery = new ClaimWorkRequest(KEY.application(), "recovery-worker", "recovery-claim", capabilities, 1, true);
            assertTrue(second.claimShards(recovery, LEASE).isEmpty());
            assertTrue(first.claimShards(recovery, LEASE).isEmpty());
            assertError(SchedulerError.EXECUTION_EXPIRED, () -> second.renew(attemptId, "original-worker", LEASE));
            assertError(SchedulerError.EXECUTION_EXPIRED, () -> second.reportAttempt(
                    new ReportExecutionRequest(attemptId, "original-worker", ExecutionOutcome.SUCCEEDED, "迟到成功")));
            assertFalse(first.expireAttempt(attemptId, "original-worker"));
            assertTrue(first.closeRun(run.runId(), closed.version()));
            assertEquals(closed, second.findRun(run.runId()));
            assertEquals(unknown, second.findWorkItem(shardId));
            assertEquals(List.of(expired), second.queryAttempts(shardId, 0, 10));
            assertEquals(1, database.count("t_tianshu_attempt"));
            assertEquals(1, database.jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_request WHERE operation='claim'", Integer.class));
            assertEquals(0, database.jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_request WHERE operation='report'", Integer.class));
        }
    }

    /** UNKNOWN核实、风险解除和重跑跨Store保留审计，当前新配置不能替换历史重跑的原输入与片范围。 */
    @Test
    void testResolutionAndHistoricalRerunKeepOriginalFactsAcrossStores() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA);
             JdbcSchedulerStore first = open(database.source()); JdbcSchedulerStore second = open(database.source())) {
            JobDefinition definition = create(first, KEY, 1);
            var original = first.acceptShardRun(KEY, 1, "original", Instant.EPOCH, null);
            var assignment = first.claimShards(claim(KEY.application(), "worker", "original-claim", 1), LEASE).getFirst();
            first.startAttempt(assignment.context().attemptId(), "worker", "start");
            first.reportAttempt(new ReportExecutionRequest(assignment.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "待核实"));
            assertTrue(second.closeRun(original.runId(), second.findRun(original.runId()).version()));
            var work = second.findWorkItem(assignment.context().shardRunId());
            var confirmation = new ResolveWorkItemRequest(work.workItemId(), work.version(), "confirm-business",
                    WorkItemResolutionAction.CONFIRM_SUCCEEDED, "人工核对已完成", "business-record-1", "operator");
            var confirmed = second.resolveWorkItem(confirmation);
            assertEquals(confirmed, first.resolveWorkItem(confirmation));
            var isolation = new ResolveWorkItemRequest(work.workItemId(), confirmed.version(), "confirm-safe",
                    WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE, "原进程已隔离", "isolation-record-1", "operator");
            var safe = first.resolveWorkItem(isolation);
            assertEquals(safe, second.resolveWorkItem(isolation));
            assertEquals(JobWorkItemState.UNKNOWN, safe.state());
            assertFalse(safe.unresolvedExecution());
            assertEquals(2, second.queryWorkItemResolutions(work.workItemId(), 0, 10).size());

            var updated = second.updateJob(new UpdateJobRequest(KEY, definition.version(), "new-configuration",
                    new JobSpec("scan", "new-input", POLICY, new Sharding(4, Map.of()), null), "operator", "调整后续业务"));
            var request = new RerunJobRequest(KEY, original.runId(), updated.version(), Map.of(0, safe.version()),
                    "historical-rerun", "operator", "按原快照重跑");
            var rerun = first.acceptRerun(request);
            assertEquals(rerun, second.acceptRerun(request));
            assertEquals(original.parameters(), rerun.parameters());
            assertEquals(original.sharding(), rerun.sharding());
            assertEquals(original.runId(), rerun.sourceRunId());
            assertEquals(request, second.findRunRerun(rerun.runId()).request());
            assertEquals(1, second.queryWorkItems(rerun.runId(), null, 10).size());
            assertEquals(updated, first.findJob(KEY));
            assertEquals(1, first.queryJobChanges(KEY, 0, 10).size());
            assertEquals(JobRunState.UNKNOWN, first.findRun(original.runId()).state());
            assertEquals(ExecutionAttemptState.UNCONFIRMED, second.findAttempt(assignment.context().attemptId()).state());
        }
    }

    /** 提交实际成功但驱动返回异常时，另一个实例按原请求查回完整事实，不重新创建运行或分片。 */
    @Test
    void testCommitResponseLostCanBeReplayedFromIndependentStore() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA)) {
            CommitFailureDataSource source = new CommitFailureDataSource(database.source());
            try (JdbcSchedulerStore first = open(source); JdbcSchedulerStore second = open(database.source())) {
                create(first, KEY, 2);
                source.failCommit.set(true);
                assertError(SchedulerError.UNAVAILABLE,
                        () -> first.acceptShardRun(KEY, 1, "commit-unknown", Instant.EPOCH, null));
                var committed = second.queryRuns(KEY, null, 10);
                assertEquals(1, committed.size(), "响应异常不能被误认为事务一定没有提交");
                assertEquals(2, second.queryWorkItems(committed.getFirst().runId(), null, 10).size());
                var replay = second.acceptShardRun(KEY, 1, "commit-unknown", Instant.EPOCH, null);
                assertEquals(committed.getFirst(), replay);
                assertEquals(1, database.count("t_tianshu_run"));
                assertEquals(2, database.count("t_tianshu_work"));
                assertEquals(1, database.jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_request WHERE operation='trigger'", Integer.class));
            }
        }
    }

    /** Spring事务感知代理不能让Store提交顺带提交宿主业务，也不能让宿主回滚撤销已经返回的调度受理。 */
    @Test
    void testTransactionAwareDataSourceKeepsCallerAndStoreCommitsIndependent() throws Exception {
        try (Database database = new Database(SHARED_SCHEMA)) {
            DataSource source = database.source();
            JdbcTemplate business = new JdbcTemplate(source);
            business.execute("CREATE TABLE caller_business(id INT PRIMARY KEY)");
            try (JdbcSchedulerStore first = open(new TransactionAwareDataSourceProxy(source));
                 JdbcSchedulerStore second = open(database.source())) {
                create(first, KEY, 1);
                TransactionTemplate outer = new TransactionTemplate(new DataSourceTransactionManager(source));
                AtomicReference<String> acceptedId = new AtomicReference<>();
                outer.executeWithoutResult(status -> {
                    business.update("INSERT INTO caller_business VALUES(1)");
                    var run = first.acceptShardRun(KEY, 1, "proxy-caller", Instant.EPOCH, null);
                    acceptedId.set(run.runId());
                    assertEquals(run, second.findRun(run.runId()), "Store返回之前必须已有独立提交");
                    status.setRollbackOnly();
                });
                assertEquals(0, business.queryForObject("SELECT COUNT(*) FROM caller_business", Integer.class),
                        "调度提交不得顺带提交调用方的业务事务");
                assertNotNull(second.findRun(acceptedId.get()));
                assertEquals(1, second.queryWorkItems(acceptedId.get(), null, 10).size());
            }
        }
    }

    private static JobContext claimLogAttempt(JdbcSchedulerStore store) {
        create(store, KEY, 1);
        store.acceptShardRun(KEY, 1, "logs", Instant.EPOCH, null);
        return store.claimShards(claim(KEY.application(), "node", "reserve", 1), LEASE).getFirst().context();
    }

    private static AttemptLogArchive archive(Path directory, SchedulerStore store) {
        return new AttemptLogArchive(directory, Duration.ofHours(1), 32768, 262144, store, Clock.systemUTC(), MAPPER);
    }

    private static JobDefinition create(JdbcSchedulerStore store, JobKey key, int shards) {
        store.declareHandler(key.application(), "scan", CAPABILITY);
        return store.createJob(key, "scan", "input", POLICY, JobDefinitionState.ENABLED, new Sharding(shards, Map.of()));
    }

    private static ClaimWorkRequest claim(String application, String worker, String request, int capacity) {
        return new ClaimWorkRequest(application, worker, request, Map.of("scan", CAPABILITY), capacity, true);
    }

    private static JdbcSchedulerStore open(DataSource source) {
        return assertDoesNotThrow(() -> JdbcSchedulerStore.open(source, MAPPER, CALCULATOR));
    }

    private static void lockJob(Connection connection, JobKey key) throws Exception {
        connection.setAutoCommit(false);
        try (var statement = connection.prepareStatement("SELECT version FROM t_tianshu_job WHERE application=? AND job_name=? FOR UPDATE")) {
            statement.setBytes(1, key.application().getBytes(StandardCharsets.UTF_16BE));
            statement.setBytes(2, key.name().getBytes(StandardCharsets.UTF_16BE));
            try (var rows = statement.executeQuery()) {
                assertTrue(rows.next());
            }
        }
    }

    private static void assertError(SchedulerError expected, Runnable action) {
        assertEquals(expected, assertThrows(SchedulerException.class, action::run).getError());
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, "等待数据库可观察条件超时");
            TimeUnit.MILLISECONDS.sleep(10);
        }
    }

    /** 只装饰公开 JDBC 提交边界；真实连接先完成commit，再注入一次响应未知，不替换存储规则。 */
    private static final class CommitFailureDataSource extends AbstractDataSource {
        private final DataSource target;
        private final AtomicBoolean failCommit = new AtomicBoolean();

        private CommitFailureDataSource(DataSource target) {
            this.target = target;
        }

        @Override
        public Connection getConnection() throws SQLException {
            return decorate(target.getConnection());
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return decorate(target.getConnection(username, password));
        }

        private Connection decorate(Connection connection) {
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, arguments) -> {
                        try {
                            Object result = method.invoke(connection, arguments);
                            if (method.getName().equals("commit") && failCommit.compareAndSet(true, false)) {
                                throw new SQLException("测试提交已完成但响应丢失");
                            }
                            return result;
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
        }
    }

    /** 在一次真实rollback调用前模拟驱动失败，连接仍可用；后续清理操作全部由真实连接执行。 */
    private static final class RollbackFailureDataSource extends AbstractDataSource {
        private final DataSource target;
        private final AtomicBoolean failRollback = new AtomicBoolean();

        private RollbackFailureDataSource(DataSource target) {
            this.target = target;
        }

        @Override
        public Connection getConnection() throws SQLException {
            return decorate(target.getConnection());
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return decorate(target.getConnection(username, password));
        }

        private Connection decorate(Connection connection) {
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, arguments) -> {
                        if (method.getName().equals("rollback") && failRollback.compareAndSet(true, false)) {
                            throw new SQLException("测试回滚请求未执行，连接仍打开");
                        }
                        try {
                            return method.invoke(connection, arguments);
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
        }
    }

    /** 只在公开JDBC语句执行前暂停一次；实际SQL、返回值和事务结果始终由数据库执行。 */
    private static final class PausingDataSource extends AbstractDataSource {
        private final DataSource target;
        private final String sqlPrefix;
        private final boolean claimOnly;
        private final AtomicBoolean pauseNext = new AtomicBoolean(true);
        private final CountDownLatch paused = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        private PausingDataSource(DataSource target, String sqlPrefix, boolean claimOnly) {
            this.target = target;
            this.sqlPrefix = sqlPrefix;
            this.claimOnly = claimOnly;
        }

        @Override
        public Connection getConnection() throws SQLException {
            return decorate(target.getConnection());
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return decorate(target.getConnection(username, password));
        }

        private Connection decorate(Connection connection) {
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, arguments) -> {
                        try {
                            Object result = method.invoke(connection, arguments);
                            if (method.getName().equals("prepareStatement") && ((String) arguments[0]).startsWith(sqlPrefix)) {
                                return decorate((PreparedStatement) result);
                            }
                            return result;
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
        }

        private PreparedStatement decorate(PreparedStatement statement) {
            AtomicReference<Object> firstParameter = new AtomicReference<>();
            return (PreparedStatement) Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(), new Class<?>[]{PreparedStatement.class},
                    (proxy, method, arguments) -> {
                        try {
                            if (method.getName().startsWith("set") && arguments != null && arguments.length >= 2 && Integer.valueOf(1).equals(arguments[0])) {
                                firstParameter.set(arguments[1]);
                            }
                            if (method.getName().startsWith("execute") && (!claimOnly || "claim".equals(firstParameter.get()))
                                    && pauseNext.compareAndSet(true, false)) {
                                paused.countDown();
                                if (!release.await(10, TimeUnit.SECONDS)) {
                                    throw new SQLException("等待测试语句放行超时");
                                }
                            }
                            return method.invoke(statement, arguments);
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            throw new SQLException("等待测试语句放行被中断", failure);
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
        }
    }

    private static final class Database implements AutoCloseable {
        private final String url = "jdbc:h2:mem:shared_" + UUID.randomUUID() + ";MODE=MySQL;LOCK_TIMEOUT=5000";
        private final Connection keeper;
        private final JdbcTemplate jdbc;

        private Database(String schema) throws Exception {
            keeper = DriverManager.getConnection(url, "sa", "");
            try {
                jdbc = new JdbcTemplate(source());
                if (schema != null) {
                    ScriptUtils.executeSqlScript(keeper, new ClassPathResource(schema));
                }
            } catch (Exception | Error failure) {
                keeper.close();
                throw failure;
            }
        }

        private DataSource source() {
            return new DriverManagerDataSource(url, "sa", "");
        }

        private int count(String table) {
            return jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class);
        }

        private long statementCount() {
            return jdbc.queryForObject("SELECT COALESCE(SUM(EXECUTION_COUNT), 0) FROM INFORMATION_SCHEMA.QUERY_STATISTICS", Long.class);
        }

        private Instant now() {
            return jdbc.queryForObject("SELECT CURRENT_TIMESTAMP(6)", OffsetDateTime.class).toInstant();
        }

        private void awaitBlockedBy(Connection blocker) throws Exception {
            int session;
            try (var query = blocker.createStatement(); var rows = query.executeQuery("SELECT SESSION_ID()")) {
                assertTrue(rows.next());
                session = rows.getInt(1);
            }
            await(() -> jdbc.queryForObject("SELECT COUNT(*) FROM INFORMATION_SCHEMA.SESSIONS WHERE BLOCKER_ID=?", Integer.class, session) > 0);
        }

        @Override
        public void close() throws Exception {
            keeper.close();
        }
    }
}
