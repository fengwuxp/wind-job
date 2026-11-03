package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.CancelJobRunRequest;
import com.wind.tianshu.model.request.ChangeJobStateRequest;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 同一治理语义分别消费正式文件适配和既有 H2 模拟 Store。
 * 通过公开事实与实际事务检查重放、竞争、无状态变化审计和旧入口；不复制状态规则。
 *
 * @author wuxp
 * @since 2026-11-02
 */
class JobGovernanceTests extends AbstractJdbcTests {

    private static final JobKey KEY = new JobKey("billing", "governed");
    private static final HandlerCapability CAPABILITY = new HandlerCapability("governance-v1", RecoveryMode.NONE);
    private static final ExecutionPolicy POLICY = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(2), null);
    private static final Duration LEASE = Duration.ofSeconds(30);

    @TempDir
    Path directory;

    /** 原暂停在恢复后仍重放首次结果；同版本的多条无变化操作按独立序号分页，不改变实体版本。 */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testStateReplayAndNoOpAuditSequence(boolean embedded) {
        try (Fixture fixture = new Fixture(embedded)) {
            JobDefinition initial = create(fixture.store, KEY, 1);
            var pause = state(KEY, initial.version(), "pause", JobDefinitionState.PAUSED);
            JobDefinition paused = fixture.store.changeJobState(pause);
            JobDefinition resumed = fixture.store.changeJobState(state(KEY, paused.version(), "resume", JobDefinitionState.ENABLED));
            assertEquals(paused, fixture.store.changeJobState(pause));
            assertEquals(resumed, fixture.store.findJob(KEY));
            assertError(SchedulerError.REQUEST_CONFLICT, () -> fixture.store.changeJobState(
                    new ChangeJobStateRequest(KEY, pause.expectedVersion(), pause.requestId(), pause.nextState(), "another-operator", pause.reason())));
            assertError(SchedulerError.STATE_CONFLICT,
                    () -> fixture.store.changeJobState(state(KEY, initial.version(), "stale", JobDefinitionState.PAUSED)));

            var firstNoOp = state(KEY, resumed.version(), "noop-z", JobDefinitionState.ENABLED);
            var secondNoOp = state(KEY, resumed.version(), "noop-a", JobDefinitionState.ENABLED);
            assertEquals(resumed, fixture.store.changeJobState(firstNoOp));
            assertEquals(resumed, fixture.store.changeJobState(secondNoOp));
            var history = fixture.store.queryJobStateChanges(KEY, 0, 10);
            assertEquals(List.of(1L, 2L, 3L, 4L), history.stream().map(value -> value.sequence()).toList());
            assertEquals(List.of("pause", "resume", "noop-z", "noop-a"), history.stream().map(value -> value.request().requestId()).toList());
            assertEquals(resumed, history.get(2).before());
            assertEquals(resumed, history.get(2).after());
            assertEquals(history.subList(2, 3), fixture.store.queryJobStateChanges(KEY, 2, 1));
            assertEquals(history.subList(3, 4), fixture.store.queryJobStateChanges(KEY, 3, 1));
            assertTrue(fixture.store.queryJobStateChanges(KEY, 4, 1).isEmpty());
            assertTrue(fixture.store.queryJobStateChanges(new JobKey("other", KEY.name()), 0, 10).isEmpty());
            assertThrows(UnsupportedOperationException.class, history::clear);
            fixture.reopen();
            assertEquals(history, fixture.store.queryJobStateChanges(KEY, 0, 10));
            assertEquals(paused, fixture.store.changeJobState(pause));
            assertEquals(resumed, fixture.store.findJob(KEY));
        }
    }

    /** 两个实际改变状态的请求竞争同一版本，只提交一个结果及其审计；失败者不占用序号。 */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testConcurrentStateChangesCommitOneWinner(boolean embedded) throws Exception {
        try (Fixture fixture = new Fixture(embedded); var pool = Executors.newFixedThreadPool(2)) {
            JobDefinition initial = create(fixture.store, KEY, 1);
            var pause = state(KEY, initial.version(), "pause", JobDefinitionState.PAUSED);
            var retire = state(KEY, initial.version(), "retire", JobDefinitionState.RETIRED);
            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch go = new CountDownLatch(1);
            var first = pool.submit(() -> compete(fixture.store, pause, ready, go));
            var second = pool.submit(() -> compete(fixture.peer(), retire, ready, go));
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            go.countDown();
            boolean pauseWon = first.get(10, TimeUnit.SECONDS);
            boolean retireWon = second.get(10, TimeUnit.SECONDS);
            assertTrue(pauseWon != retireWon);
            var history = fixture.store.queryJobStateChanges(KEY, 0, 10);
            assertEquals(1, history.size());
            assertEquals(1, history.getFirst().sequence());
            assertEquals(pauseWon ? pause : retire, history.getFirst().request());
            assertEquals(fixture.store.findJob(KEY), history.getFirst().after());
        }
    }

    /** 取消只保存意图；已确认成功和后来成功均保留，终态的新操作审计不改版本，未知结果也不被抹除。 */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCancellationReplayPreservesSuccessAndUnknown(boolean embedded) {
        try (Fixture fixture = new Fixture(embedded)) {
            create(fixture.store, KEY, 2);
            JobRun run = fixture.store.acceptShardRun(KEY, 1, "run", Instant.EPOCH, null);
            var assignments = fixture.store.claimShards(claim("claim", 2), LEASE);
            for (var assignment : assignments) {
                fixture.store.startAttempt(assignment.context().attemptId(), "worker", "start-" + assignment.context().attemptId());
            }
            fixture.store.reportAttempt(new ReportExecutionRequest(assignments.getFirst().context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, "first", false));
            var request = cancel(run, "cancel");
            JobRun accepted = fixture.store.requestCancellation(request);
            fixture.store.reportAttempt(new ReportExecutionRequest(assignments.getLast().context().attemptId(), "worker", ExecutionOutcome.SUCCEEDED, "second", false));
            assertTrue(fixture.store.closeRun(run.runId(), accepted.version()));
            JobRun finished = fixture.store.findRun(run.runId());
            assertEquals(JobRunState.SUCCEEDED, finished.state());
            assertEquals(accepted, fixture.store.requestCancellation(request));
            assertEquals(finished, fixture.store.findRun(run.runId()));
            assertEquals(finished, fixture.store.requestCancellation(cancel(finished, "terminal-z")));
            assertEquals(finished, fixture.store.requestCancellation(cancel(finished, "terminal-a")));
            var history = fixture.store.queryRunCancellations(run.runId(), 0, 10);
            assertEquals(List.of(1L, 2L, 3L), history.stream().map(value -> value.sequence()).toList());
            assertEquals(accepted, history.getFirst().after());
            assertEquals(finished, history.get(1).before());
            assertEquals(finished, history.get(1).after());
            assertEquals(history.subList(1, 2), fixture.store.queryRunCancellations(run.runId(), 1, 1));
            assertEquals(history.subList(2, 3), fixture.store.queryRunCancellations(run.runId(), 2, 1));
            assertError(SchedulerError.STATE_CONFLICT, () -> fixture.store.requestCancellation(cancel(run, "stale")));
            assertError(SchedulerError.REQUEST_CONFLICT, () -> fixture.store.requestCancellation(
                    new CancelJobRunRequest(run.runId(), request.expectedVersion(), request.requestId(), "operator", "different reason")));
            fixture.reopen();
            assertEquals(history, fixture.store.queryRunCancellations(run.runId(), 0, 10));
            assertEquals(accepted, fixture.store.requestCancellation(request));

            JobRun unknown = fixture.store.acceptShardRun(KEY, 1, "unknown", Instant.EPOCH, null);
            var unknownAssignments = fixture.store.claimShards(claim("unknown-claim", 2), LEASE);
            for (var assignment : unknownAssignments) {
                fixture.store.startAttempt(assignment.context().attemptId(), "worker", "start-" + assignment.context().attemptId());
                fixture.store.reportAttempt(new ReportExecutionRequest(assignment.context().attemptId(), "worker", ExecutionOutcome.UNCONFIRMED, "unknown", false));
            }
            assertTrue(fixture.store.closeRun(unknown.runId(), unknown.version()));
            JobRun unknownFinished = fixture.store.findRun(unknown.runId());
            assertEquals(JobRunState.UNKNOWN, unknownFinished.state());
            assertEquals(unknownFinished, fixture.store.requestCancellation(cancel(unknownFinished, "inspect-unknown")));
            assertNull(fixture.store.findRun(unknown.runId()).cancelRequestedAt());
            assertTrue(fixture.store.queryWorkItems(unknown.runId(), null, 10).stream().allMatch(work -> work.unresolvedExecution()));
            assertEquals(1, fixture.store.queryRunCancellations(unknown.runId(), 0, 10).size());
        }
    }

    /** 回执写入被真实SQL约束拒绝时，对象和审计一同回滚；重新打开后原请求仍可完整提交。 */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAuditWriteFailureRollsBackStateAndCancellation(boolean embedded) {
        try (Fixture fixture = new Fixture(embedded)) {
            JobDefinition initial = create(fixture.store, KEY, 1);
            JobRun run = fixture.store.acceptShardRun(KEY, initial.version(), "run", Instant.EPOCH, null);
            var pause = state(KEY, initial.version(), "pause", JobDefinitionState.PAUSED);
            fixture.reject("job_state_change");
            try {
                assertError(SchedulerError.UNAVAILABLE, () -> fixture.store.changeJobState(pause));
            } finally {
                fixture.allow();
            }
            fixture.reopen();
            assertEquals(initial, fixture.store.findJob(KEY));
            assertTrue(fixture.store.queryJobStateChanges(KEY, 0, 10).isEmpty());
            assertEquals(JobDefinitionState.PAUSED, fixture.store.changeJobState(pause).state());
            assertEquals(1, fixture.store.queryJobStateChanges(KEY, 0, 10).size());

            var cancellation = cancel(run, "cancel");
            fixture.reject("run_cancellation");
            try {
                assertError(SchedulerError.UNAVAILABLE, () -> fixture.store.requestCancellation(cancellation));
            } finally {
                fixture.allow();
            }
            fixture.reopen();
            assertEquals(run, fixture.store.findRun(run.runId()));
            assertTrue(fixture.store.queryRunCancellations(run.runId(), 0, 10).isEmpty());
            fixture.store.requestCancellation(cancellation);
            assertEquals(1, fixture.store.queryRunCancellations(run.runId(), 0, 10).size());
        }
    }

    /** 旧入口保持原版本判断和幂等返回，不为没有操作者/请求身份的历史调用生成虚构审计。 */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testLegacyEntrypointsDoNotInventAudits(boolean embedded) {
        try (Fixture fixture = new Fixture(embedded)) {
            JobDefinition initial = create(fixture.store, KEY, 1);
            JobRun run = fixture.store.acceptShardRun(KEY, initial.version(), "run", Instant.EPOCH, null);
            JobDefinition paused = fixture.store.changeJobState(KEY, initial.version(), JobDefinitionState.PAUSED);
            assertError(SchedulerError.STATE_CONFLICT, () -> fixture.store.changeJobState(KEY, initial.version(), JobDefinitionState.PAUSED));
            assertEquals(paused, fixture.store.changeJobState(KEY, paused.version(), JobDefinitionState.PAUSED));
            assertTrue(fixture.store.queryJobStateChanges(KEY, 0, 10).isEmpty());
            JobRun cancelled = fixture.store.requestCancellation(run.runId());
            assertEquals(cancelled, fixture.store.requestCancellation(run.runId()));
            assertTrue(fixture.store.queryRunCancellations(run.runId(), 0, 10).isEmpty());
            fixture.store.changeJobState(state(KEY, paused.version(), "record-existing", JobDefinitionState.PAUSED));
            fixture.store.requestCancellation(cancel(cancelled, "record-existing"));
            assertEquals(1, fixture.store.queryJobStateChanges(KEY, 0, 10).getFirst().sequence());
            assertEquals(1, fixture.store.queryRunCancellations(run.runId(), 0, 10).getFirst().sequence());
            assertEquals(paused, fixture.store.findJob(KEY));
            assertEquals(cancelled, fixture.store.findRun(run.runId()));
        }
    }

    private static JobDefinition create(SchedulerStore store, JobKey key, int count) {
        store.declareHandler(key.application(), "scan", CAPABILITY);
        return store.createJob(key, "scan", "old-input", POLICY, JobDefinitionState.ENABLED, new Sharding(count, Map.of()));
    }

    private static ChangeJobStateRequest state(JobKey key, long version, String request, JobDefinitionState next) {
        return new ChangeJobStateRequest(key, version, request, next, "operator", "routine control");
    }

    private static CancelJobRunRequest cancel(JobRun run, String request) {
        return new CancelJobRunRequest(run.runId(), run.version(), request, "operator", "routine cancellation");
    }

    private static ClaimWorkRequest claim(String request, int count) {
        return new ClaimWorkRequest(KEY.application(), "worker", request, Map.of("scan", CAPABILITY), count, true);
    }

    private static boolean compete(SchedulerStore store, ChangeJobStateRequest request, CountDownLatch ready, CountDownLatch go) throws Exception {
        ready.countDown();
        assertTrue(go.await(5, TimeUnit.SECONDS));
        try {
            store.changeJobState(request);
            return true;
        } catch (SchedulerException error) {
            assertEquals(SchedulerError.STATE_CONFLICT, error.getError());
            return false;
        }
    }

    private static void assertError(SchedulerError expected, Runnable action) {
        assertEquals(expected, assertThrows(SchedulerException.class, action::run).getError());
    }

    /** 数据库约束仅注入外部持久化故障；被测规则与真实事务保持不变。 */
    private final class Fixture implements AutoCloseable {
        private final boolean embedded;
        private final Path data;
        private SchedulerStore store;
        private JdbcTemplate sql;

        private Fixture(boolean embedded) {
            this.embedded = embedded;
            data = directory.resolve("scheduler");
            if (embedded) {
                store = EmbeddedSchedulerStore.create(data, mapper, new SpringCronScheduleCalculator());
                sql = new JdbcTemplate(new DriverManagerDataSource("jdbc:h2:file:" + data.resolve("scheduler") + ";IFEXISTS=TRUE", "sa", ""));
            } else {
                store = JobGovernanceTests.this.store;
                sql = jdbc;
            }
        }

        private SchedulerStore peer() {
            return embedded ? store : JobGovernanceTests.this.peer;
        }

        private void reopen() {
            if (embedded) {
                close();
                store = EmbeddedSchedulerStore.open(data, mapper, new SpringCronScheduleCalculator());
            } else {
                store = JobGovernanceTests.this.peer;
            }
        }

        private void reject(String operation) {
            if (embedded) {
                sql.execute("ALTER TABLE t_tianshu_request ADD CONSTRAINT reject_governance CHECK (operation <> '" + operation + "')");
            } else {
                sql.execute("ALTER TABLE simulation_record ADD CONSTRAINT reject_governance CHECK (record_kind <> '" + operation + "')");
            }
        }

        private void allow() {
            String table = embedded ? "t_tianshu_request" : "simulation_record";
            sql.execute("ALTER TABLE " + table + " DROP CONSTRAINT reject_governance");
        }

        @Override
        public void close() {
            if (embedded) {
                ((EmbeddedSchedulerStore) store).close();
            }
        }
    }
}
