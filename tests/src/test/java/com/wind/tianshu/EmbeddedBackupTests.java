package com.wind.tianshu;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobConfigurationChange;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.JobStateChange;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.ChangeJobStateRequest;
import com.wind.tianshu.model.request.UpdateJobRequest;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 正式内嵌存储的停机冷复制与隔离恢复；业务库保留其已提交状态，不冒充跨库一致备份。
 * 源库关闭后不再打开，副本仅在独立临时目录运行，不证明生产卷或旧 Worker 隔离已验收。
 *
 * @author wuxp
 * @since 2026-11-03
 */
class EmbeddedBackupTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final JobKey KEY = new JobKey("billing", "cold-backup-batch");
    private static final String HANDLER = "dated-batch";
    private static final String BUSINESS_DATE = "2026-11-03";
    private static final String OLD_WORKER = "worker-before-backup";
    private static final HandlerCapability CAPABILITY = new HandlerCapability("batch-v2", RecoveryMode.NONE, true);
    private static final ExecutionPolicy POLICY = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(2), null);
    private static final Duration LEASE = Duration.ofSeconds(10);

    @TempDir
    Path directory;

    /**
     * 两片业务分别完成和安全让出后冷备，恢复保留完整审计及原回执；新 Worker 仅续做剩余记录。
     * 新配置不改旧运行的日期和片数，源目录和备份目录在恢复运行后均保持原字节。
     */
    @Test
    void testColdBackupPreservesFactsAndResumesRemainingBusiness() throws Exception {
        Path source = directory.resolve("source");
        Path backup = directory.resolve("backup");
        Path restored = directory.resolve("restored");
        JdbcTemplate business = businessDatabase();
        BackupSnapshot saved;
        ReportExecutionRequest success;
        ReportExecutionRequest yielded;
        UpdateJobRequest update;
        try (EmbeddedSchedulerStore store = create(source)) {
            store.declareHandler(KEY.application(), HANDLER, CAPABILITY);
            JobDefinition initial = store.createJob(KEY, spec(BUSINESS_DATE, 2), JobDefinitionState.ENABLED);
            JobDefinition paused = store.changeJobState(new ChangeJobStateRequest(KEY, initial.version(), "pause", JobDefinitionState.PAUSED,
                    "operator", "暂停检查配置"));
            JobDefinition enabled = store.changeJobState(new ChangeJobStateRequest(KEY, paused.version(), "resume", JobDefinitionState.ENABLED,
                    "operator", "恢复任务"));
            JobRun run = store.acceptShardRun(KEY, enabled.version(), "original-trigger", Instant.EPOCH, null);
            update = new UpdateJobRequest(KEY, enabled.version(), "configure-next-date", spec("2026-11-04", 3), "operator", "下一轮改为三片");
            store.updateJob(update);
            List<ShardExecutionAssignment> assignments = store.claimShards(claim(OLD_WORKER, "before-backup", 2), LEASE);
            assertEquals(2, assignments.size());
            for (var assignment : assignments) {
                store.startAttempt(assignment.context().attemptId(), OLD_WORKER, "start-" + assignment.context().attemptId());
            }
            var completed = assignments.getFirst();
            var partial = assignments.getLast();
            assertEquals(2, processPending(business, completed.parameters(), completed.context(), 10));
            assertEquals(1, processPending(business, partial.parameters(), partial.context(), 1));
            success = new ReportExecutionRequest(completed.context().attemptId(), OLD_WORKER, ExecutionOutcome.SUCCEEDED, "分片业务已完成");
            yielded = new ReportExecutionRequest(partial.context().attemptId(), OLD_WORKER, ExecutionOutcome.STOPPED, "业务已在安全边界退出", false, true);
            store.reportAttempt(success);
            store.reportAttempt(yielded);
            assertEquals(3, business.queryForObject("SELECT SUM(processed_count) FROM pending_record", Integer.class));
            saved = readBackupSnapshot(store, run.runId());
            assertEquals(JobRunState.OPEN, saved.run().state());
        }

        Map<String, String> sourceBytes = fingerprints(source);
        copyClosedDirectory(source, backup);
        assertEquals(sourceBytes, fingerprints(backup));
        copyClosedDirectory(backup, restored);
        try (EmbeddedSchedulerStore store = open(restored)) {
            assertEquals(saved, readBackupSnapshot(store, saved.run().runId()));
            assertEquals(saved.run(), store.acceptShardRun(KEY, 999, "original-trigger", Instant.MAX, null));
            assertEquals(saved.job(), store.updateJob(update));
            store.reportAttempt(success);
            store.reportAttempt(yielded);
            assertEquals(saved, readBackupSnapshot(store, saved.run().runId()));
            assertEquals(1, store.queryRuns(KEY, null, 10).size());
            assertEquals(SchedulerError.REQUEST_CONFLICT, assertThrows(SchedulerException.class, () -> store.reportAttempt(
                    new ReportExecutionRequest(yielded.attemptId(), OLD_WORKER, ExecutionOutcome.STOPPED, yielded.detail()))).getError());

            WindJobServer server = new WindJobServer(store, Clock.systemDefaultZone(), LEASE);
            HandlerBinding<String> binding = new HandlerBinding<>(HANDLER, CAPABILITY, value -> value,
                    (date, execution) -> processPending(business, date, execution.context(), 10));
            WindJobWorker worker = new WindJobWorker(server, KEY.application(), "worker-after-restore", List.of(binding), 1,
                    Duration.ofMillis(20), Duration.ofSeconds(1), Duration.ofMillis(10));
            try {
                worker.start();
                await(() -> store.findRun(saved.run().runId()).state() == JobRunState.SUCCEEDED);
            } finally {
                worker.shutdown(Duration.ofSeconds(1));
                assertTrue(worker.awaitTermination(Duration.ofSeconds(5)));
            }
            assertEquals(List.of(1, 1, 1, 1, 0), business.queryForList("SELECT processed_count FROM pending_record ORDER BY id", Integer.class));
            assertEquals(saved.job(), store.findJob(KEY));
            assertEquals(saved.changes(), store.queryJobChanges(KEY, 0, 10));
            assertEquals(saved.states(), store.queryJobStateChanges(KEY, 0, 10));
            JobRun finished = store.findRun(saved.run().runId());
            assertEquals(BUSINESS_DATE, finished.parameters());
            assertEquals(2, finished.sharding().count());
            var work = store.findAttempt(yielded.attemptId()).workItemId();
            var attempts = store.queryAttempts(work, 0, 10);
            assertEquals(List.of(ExecutionAttemptState.YIELDED, ExecutionAttemptState.SUCCEEDED), attempts.stream().map(ExecutionAttempt::state).toList());
            assertEquals(2, attempts.getLast().attemptNumber());
            assertNotEquals(attempts.getFirst().workerId(), attempts.getLast().workerId());
            assertEquals(saved.run().runId(), store.findWorkItem(work).runId());
            assertEquals(ExecutionAttemptState.SUCCEEDED, store.findAttempt(success.attemptId()).state());
        }
        assertEquals(sourceBytes, fingerprints(source));
        assertEquals(sourceBytes, fingerprints(backup));
    }

    /** 冷备中的 ACTIVE 仍是未确认执行；恢复不能刷新租约或重置工作，过期后按 NONE 收为 UNKNOWN。 */
    @Test
    void testRestoredActiveAttemptKeepsOriginalLeaseAndUnknownOutcome() throws Exception {
        Path source = directory.resolve("source");
        Path backup = directory.resolve("backup");
        Path restored = directory.resolve("restored");
        JobRun run;
        ExecutionAttempt active;
        try (EmbeddedSchedulerStore store = create(source)) {
            store.declareHandler(KEY.application(), HANDLER, CAPABILITY);
            JobDefinition job = store.createJob(KEY, spec(BUSINESS_DATE, 1), JobDefinitionState.ENABLED);
            run = store.acceptShardRun(KEY, job.version(), "inflight-trigger", Instant.EPOCH, null);
            var assignment = store.claimShards(claim(OLD_WORKER, "active-claim", 1), Duration.ofSeconds(1)).getFirst();
            store.startAttempt(assignment.context().attemptId(), OLD_WORKER, "active-start");
            active = store.findAttempt(assignment.context().attemptId());
            assertEquals(ExecutionAttemptState.ACTIVE, active.state());
        }
        Map<String, String> sourceBytes = fingerprints(source);
        copyClosedDirectory(source, backup);
        copyClosedDirectory(backup, restored);
        await(() -> Instant.now().isAfter(active.leaseExpiresAt()));
        try (EmbeddedSchedulerStore store = open(restored)) {
            assertEquals(active, store.findAttempt(active.attemptId()));
            assertEquals(run, store.findRun(run.runId()));
            assertEquals(JobWorkItemState.CLAIMED, store.findWorkItem(active.workItemId()).state());
            assertTrue(store.claimShards(claim("replacement", "before-recovery", 1), LEASE).isEmpty());
            assertEquals(SchedulerError.EXECUTION_EXPIRED, assertThrows(SchedulerException.class,
                    () -> store.renew(active.attemptId(), OLD_WORKER, LEASE)).getError());
            WindJobServer server = new WindJobServer(store, Clock.systemDefaultZone(), LEASE);
            server.reconcileOpenRuns(null, 10);
            JobWorkItem unresolved = store.findWorkItem(active.workItemId());
            assertEquals(JobWorkItemState.UNKNOWN, unresolved.state());
            assertTrue(unresolved.unresolvedExecution());
            assertEquals(JobRunState.UNKNOWN, store.findRun(run.runId()).state());
            assertEquals(ExecutionAttemptState.EXPIRED, store.findAttempt(active.attemptId()).state());
            assertTrue(store.claimShards(claim("replacement", "after-recovery", 1), LEASE).isEmpty());
            assertEquals(SchedulerError.EXECUTION_EXPIRED, assertThrows(SchedulerException.class, () -> store.reportAttempt(
                    new ReportExecutionRequest(active.attemptId(), OLD_WORKER, ExecutionOutcome.STOPPED, "迟到退出", false, true))).getError());
            assertEquals(1, store.queryAttempts(active.workItemId(), 0, 10).size());
        }
        assertEquals(sourceBytes, fingerprints(source));
        assertEquals(sourceBytes, fingerprints(backup));
    }

    private JdbcTemplate businessDatabase() {
        JdbcTemplate jdbc = new JdbcTemplate(new DriverManagerDataSource("jdbc:h2:file:" + directory.resolve("business"), "sa", ""));
        jdbc.execute("CREATE TABLE pending_record(id INT PRIMARY KEY, business_date VARCHAR(10) NOT NULL, processed_count INT NOT NULL)");
        for (int id = 1; id <= 4; id++) {
            jdbc.update("INSERT INTO pending_record VALUES(?,?,0)", id, BUSINESS_DATE);
        }
        jdbc.update("INSERT INTO pending_record VALUES(5,'2026-11-04',0)");
        return jdbc;
    }

    private static int processPending(JdbcTemplate jdbc, String date, JobContext context, int limit) {
        List<Integer> ids = jdbc.queryForList("SELECT id FROM pending_record WHERE business_date=? AND MOD(id,?)=? AND processed_count=0 ORDER BY id LIMIT ?",
                Integer.class, date, context.shardCount(), context.shardIndex(), limit);
        for (Integer id : ids) {
            jdbc.update("UPDATE pending_record SET processed_count=processed_count+1 WHERE id=? AND processed_count=0", id);
        }
        return ids.size();
    }

    private static JobSpec spec(String date, int shards) {
        return new JobSpec(HANDLER, date, POLICY, new Sharding(shards, Map.of()), null);
    }

    private static ClaimWorkRequest claim(String worker, String request, int capacity) {
        return new ClaimWorkRequest(KEY.application(), worker, request, Map.of(HANDLER, CAPABILITY), capacity, true);
    }

    private static BackupSnapshot readBackupSnapshot(EmbeddedSchedulerStore store, String runId) {
        List<JobWorkItem> works = store.queryWorkItems(runId, null, 10);
        List<ExecutionAttempt> attempts = works.stream().flatMap(work -> store.queryAttempts(work.workItemId(), 0, 10).stream()).toList();
        return new BackupSnapshot(store.findJob(KEY), store.findRun(runId), works, attempts,
                store.queryJobChanges(KEY, 0, 10), store.queryJobStateChanges(KEY, 0, 10));
    }

    /** 调用者保证源已干净关闭；目标目录必须尚不存在，不覆盖现有数据。 */
    private static void copyClosedDirectory(Path source, Path target) throws IOException {
        Files.createDirectory(target);
        try (var entries = Files.walk(source)) {
            for (Path entry : entries.filter(path -> !path.equals(source)).toList()) {
                Path destination = target.resolve(source.relativize(entry));
                if (Files.isDirectory(entry)) {
                    Files.createDirectory(destination);
                } else {
                    Files.copy(entry, destination);
                }
            }
        }
    }

    private static Map<String, String> fingerprints(Path directory) throws IOException, NoSuchAlgorithmException {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        Map<String, String> result = new LinkedHashMap<>();
        try (var entries = Files.walk(directory)) {
            for (Path path : entries.filter(Files::isRegularFile).sorted().toList()) {
                result.put(directory.relativize(path).toString(), HexFormat.of().formatHex(digest.digest(Files.readAllBytes(path))));
            }
        }
        assertFalse(result.isEmpty());
        return result;
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "等待恢复事实超时");
            TimeUnit.MILLISECONDS.sleep(10);
        }
    }

    private static EmbeddedSchedulerStore create(Path path) {
        return EmbeddedSchedulerStore.create(path, MAPPER, new SpringCronScheduleCalculator());
    }

    private static EmbeddedSchedulerStore open(Path path) {
        return EmbeddedSchedulerStore.open(path, MAPPER, new SpringCronScheduleCalculator());
    }

    private record BackupSnapshot(JobDefinition job, JobRun run, List<JobWorkItem> works, List<ExecutionAttempt> attempts,
                               List<JobConfigurationChange> changes, List<JobStateChange> states) {
    }
}
