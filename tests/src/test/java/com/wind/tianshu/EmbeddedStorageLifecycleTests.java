package com.wind.tianshu;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.support.EmbeddedStorageProcess;
import com.wind.tianshu.support.EmbeddedStorageProcess.Snapshot;
import com.wind.tianshu.support.EmbeddedStorageProcess.Reply;
import org.h2.api.ErrorCode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 内嵌文件候选的真实子 JVM 实验；只验证 H2 文件、进程边界及测试 Store 的既有规则。
 * 未提交故障用外层事务包住测试 Store，不代表正式 Store 可加入业务事务。
 * 注入时钟、JSON 模拟表和全局行锁仍是实验条件；不证明生产适配、PVC 或断电可靠性。
 *
 * @author wuxp
 * @since 2026-11-02
 */
class EmbeddedStorageLifecycleTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    @TempDir
    Path directory;

    /** 正常关闭后新 JVM 能读取原 Run、完整分片、授权和领取回执，相同请求不新增 Attempt。 */
    @Test
    void testGracefulReopenPreservesFactsAndClaimReplay() throws Exception {
        Path database = initializedDatabase();
        Reply granted = runToClose("grant", database);

        Reply replay = runToClose("replay", database);
        Snapshot reopened = replay.snapshot();

        assertEquals(granted.snapshot(), reopened);
        assertEquals(2, replay.assignments().size());
        assertEquals(granted.assignments(), replay.assignments());
        assertEquals(1, reopened.runs().size());
        assertEquals(2, reopened.works().size());
        assertEquals(2, reopened.attempts().size());
        assertEquals(1, reopened.claimReceipts());
    }

    /** 提交并同步后的握手不是业务响应；响应未交付即强杀进程，原请求仍应重放同一授权。 */
    @Test
    void testCommittedClaimSurvivesProcessDeathBeforeResponse() throws Exception {
        Path database = initializedDatabase();
        Reply committed;
        try (Child child = start("grant", database)) {
            committed = child.reply("SYNCED ");
            child.kill();
        }

        Reply replay = runToClose("replay", database);

        assertEquals(committed, replay);
        assertEquals(2, replay.assignments().size());
        assertEquals(2, replay.snapshot().attempts().size());
        assertEquals(1, replay.snapshot().claimReceipts());
    }

    /** Run、分片、授权和回执已写入但尚未提交时强杀，旧定义保留且新事实整体回滚。 */
    @Test
    void testUncommittedAdmissionAndClaimLeaveNoPartialFactsAfterCrash() throws Exception {
        Path database = initializedDatabase();
        Snapshot before = runToClose("read", database).snapshot();
        try (Child child = start("uncommitted", database)) {
            Snapshot pending = child.reply("UNCOMMITTED ").snapshot();
            assertEquals(1, pending.runs().size());
            assertEquals(2, pending.works().size());
            assertEquals(2, pending.attempts().size());
            assertEquals(1, pending.claimReceipts());
            child.kill();
        }

        Snapshot recovered = runToClose("read", database).snapshot();

        assertEquals(before, recovered);
        assertEquals(1, recovered.jobs().size());
        assertTrue(recovered.runs().isEmpty());
        assertTrue(recovered.works().isEmpty());
        assertTrue(recovered.attempts().isEmpty());
        assertEquals(0, recovered.claimReceipts());
        assertEquals(0, recovered.persistedWorks());
        assertEquals(0, recovered.persistedAttempts());
        assertEquals(2, runToClose("grant", database).snapshot().attempts().size());
    }

    /** 空闲 keeper 仍持有文件所有权，第二 JVM 被拒绝；原进程终止后文件可重新打开。 */
    @Test
    void testIdleOwnerRejectsSecondProcessAndCrashReleasesOwnership() throws Exception {
        Path database = initializedDatabase();
        Snapshot original;
        try (Child owner = start("hold", database)) {
            original = owner.reply("SYNCED ").snapshot();
            try (Child competing = start("hold", database)) {
                assertEquals("SQL_ERROR " + ErrorCode.DATABASE_ALREADY_OPEN_1, competing.event());
                competing.awaitExit();
            }
            assertTrue(owner.isAlive());
            owner.kill();
        }

        assertEquals(original, runToClose("read", database).snapshot());
    }

    /** 恢复入口拒绝不存在的文件且不建空库；显式初始化也不能覆盖已经持久化的任务。 */
    @Test
    void testRecoveryRequiresExistingDatabaseAndInitializationPreservesData() throws Exception {
        Path missing = directory.resolve("wrong-path");
        try (Child child = start("read", missing)) {
            assertEquals("SQL_ERROR " + ErrorCode.DATABASE_NOT_FOUND_WITH_IF_EXISTS_1, child.event());
            child.awaitExit();
        }
        assertFalse(Files.exists(Path.of(missing + ".mv.db")));
        Path database = initializedDatabase();
        Snapshot before = runToClose("grant", database).snapshot();
        try (Child child = start("initialize", database)) {
            assertEquals("INITIALIZATION_REFUSED", child.event());
            child.awaitExit();
        }

        assertEquals(before, runToClose("read", database).snapshot());
    }

    /** 固定时钟模拟重启后的到期：旧 GRANTED 不能开始；按未开始规则回收后可重新领取。 */
    @Test
    void testExpiredGrantedAttemptsRemainHistoricalAndCanBeReassigned() throws Exception {
        Path database = initializedDatabase();
        Snapshot granted = runToClose("grant", database).snapshot();
        assertTrue(granted.attempts().stream().allMatch(attempt -> attempt.state() == ExecutionAttemptState.GRANTED));

        Snapshot recovered = runToClose("recover-granted", database).snapshot();

        assertEquals(granted.runs(), recovered.runs());
        assertEquals(4, recovered.attempts().size());
        assertEquals(2, recovered.attempts().stream().filter(attempt -> attempt.state() == ExecutionAttemptState.REJECTED).count());
        assertEquals(2, recovered.attempts().stream().filter(attempt -> attempt.state() == ExecutionAttemptState.GRANTED).count());
        for (var original : granted.attempts()) {
            var historical = recovered.attempts().stream().filter(attempt -> attempt.attemptId().equals(original.attemptId())).findFirst().orElseThrow();
            assertEquals(ExecutionAttemptState.REJECTED, historical.state());
        }
        assertFalse(recovered.works().stream().anyMatch(work -> work.unresolvedExecution()));
        assertEquals(2, recovered.claimReceipts());
    }

    /** ACTIVE 和开始身份跨重启保留；到期后 NONE 策略保持未知事实，不把旧执行当成未开始。 */
    @Test
    void testActiveRestartPreservesStartIdentityAndClosesExpiredRunAsUnknown() throws Exception {
        Path database = initializedDatabase();
        runToClose("grant", database);
        Snapshot active = runToClose("start", database).snapshot();
        assertTrue(active.attempts().stream().allMatch(attempt -> attempt.state() == ExecutionAttemptState.ACTIVE));
        for (var attempt : active.attempts()) {
            assertNotNull(attempt.startRequestId());
        }
        assertEquals(active, runToClose("start", database).snapshot());

        Snapshot recovered = runToClose("recover-active", database).snapshot();

        assertEquals(active.runs().getFirst().runId(), recovered.runs().getFirst().runId());
        assertEquals(JobRunState.UNKNOWN, recovered.runs().getFirst().state());
        assertEquals(2, recovered.attempts().size());
        assertTrue(recovered.attempts().stream().allMatch(attempt -> attempt.state() == ExecutionAttemptState.EXPIRED));
        for (var original : active.attempts()) {
            var historical = recovered.attempts().stream().filter(attempt -> attempt.attemptId().equals(original.attemptId())).findFirst().orElseThrow();
            assertEquals(original.startRequestId(), historical.startRequestId());
        }
        assertTrue(recovered.works().stream().allMatch(work -> work.state() == JobWorkItemState.UNKNOWN));
        assertTrue(recovered.works().stream().allMatch(work -> work.unresolvedExecution()));
        assertEquals(1, recovered.claimReceipts());
    }

    private Path initializedDatabase() throws Exception {
        Path database = directory.resolve("scheduler");
        Snapshot initialized = runToClose("initialize", database).snapshot();
        assertEquals(1, initialized.jobs().size());
        assertTrue(initialized.runs().isEmpty());
        return database;
    }

    private static Reply runToClose(String operation, Path database) throws Exception {
        try (Child child = start(operation, database)) {
            Reply result = child.reply("SYNCED ");
            child.finish();
            return result;
        }
    }

    private static Child start(String operation, Path database) throws IOException {
        String executable = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        Process process = new ProcessBuilder(executable, "-cp", classpath, EmbeddedStorageProcess.class.getName(),
                operation, database.toString()).redirectErrorStream(true).start();
        return new Child(process);
    }

    private static final class Child implements AutoCloseable {

        private static final Duration TIMEOUT = Duration.ofSeconds(20);

        private final Process process;

        private final BlockingQueue<String> events = new LinkedBlockingQueue<>();

        private final StringBuffer output = new StringBuffer();

        private final ExecutorService reader = Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon(true).factory());

        private Child(Process process) {
            this.process = process;
            reader.submit(() -> {
                try (var lines = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = lines.readLine()) != null) {
                        output.append(line).append('\n');
                        if (line.startsWith("PROBE ")) {
                            events.add(line.substring("PROBE ".length()));
                        }
                    }
                } catch (IOException failure) {
                    output.append(failure).append('\n');
                } finally {
                    events.add("PROCESS_OUTPUT_CLOSED");
                }
            });
        }

        private String event() throws InterruptedException {
            String event = events.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertNotNull(event, () -> "等待子进程握手超时:\n" + output);
            assertFalse(event.equals("PROCESS_OUTPUT_CLOSED"), () -> "子进程提前结束:\n" + output);
            return event;
        }

        private Reply reply(String prefix) throws InterruptedException {
            String event = event();
            assertTrue(event.startsWith(prefix), () -> "未收到预期阶段 " + prefix + ":\n" + output);
            return MAPPER.readValue(event.substring(prefix.length()), Reply.class);
        }

        private void finish() throws Exception {
            process.getOutputStream().write("STOP\n".getBytes(StandardCharsets.UTF_8));
            process.getOutputStream().flush();
            awaitExit();
        }

        private void awaitExit() throws InterruptedException {
            assertTrue(process.waitFor(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS), () -> "子进程未按时退出:\n" + output);
            assertEquals(0, process.exitValue(), () -> "子进程执行失败:\n" + output);
        }

        private boolean isAlive() {
            return process.isAlive();
        }

        private void kill() throws InterruptedException {
            process.destroyForcibly();
            assertTrue(process.waitFor(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS), () -> "子进程强制退出失败:\n" + output);
        }

        @Override
        public void close() throws InterruptedException {
            if (process.isAlive()) {
                kill();
            }
            reader.shutdown();
            boolean stopped = reader.awaitTermination(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            if (!stopped) {
                reader.shutdownNow();
            }
            assertTrue(stopped, "子进程输出读取线程未退出");
        }
    }
}
