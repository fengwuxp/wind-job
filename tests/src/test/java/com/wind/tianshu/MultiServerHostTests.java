package com.wind.tianshu;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.MisfirePolicy;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.CancelJobRunRequest;
import com.wind.tianshu.server.WindJobRuntime;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.bootstrap.WindJobServerHost;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.ShardedJobStore;
import com.wind.tianshu.spi.WorkerOperations;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.jdbc.JdbcSchedulerStore;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * 两个正式宿主经稳定测试转发入口接入独立共享 JDBC Store 和 DataSource。
 * 使用正式共享适配与 H2 MySQL 模式验证跨节点协议、事务及宿主资源边界；
 * 不证明真实 MySQL、数据库高可用或生产负载均衡。
 *
 * @author wuxp
 * @since 2026-11-10
 */
@Timeout(40)
class MultiServerHostTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final JobKey KEY = new JobKey("billing", "multi-server");
    private static final HandlerCapability CAPABILITY = new HandlerCapability("ha-v1", RecoveryMode.NONE);
    private static final ExecutionPolicy POLICY = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null);
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final String TRIGGER = "/management/v1/applications/billing/jobs/multi-server/runs";

    /** 直接组装时，管理端创建普通任务，Worker 仅依赖分片协议，观察端仅凭查询能力确认结果。 */
    @Test
    void testWorkerUsesOnlyShardedOperations() throws Exception {
        try (Database data = new Database()) {
            var runtime = new WindJobRuntime(mock(ShardedJobStore.class, delegatesTo(data.first)), Clock.systemUTC(), Duration.ofSeconds(30));
            WindJobManagement management = runtime;
            WindJobQueries queries = runtime;
            WorkerOperations operations = runtime;
            var processed = new CopyOnWriteArrayList<String>();
            var handler = new HandlerBinding<String>("scan", CAPABILITY, value -> value, (value, execution) -> processed.add(value));
            var worker = new WindJobWorker(operations, KEY.application(), "local", List.of(handler), 1,
                    Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(50));
            try {
                worker.start();
                management.createJob(KEY, "scan", "default", POLICY, JobDefinitionState.ENABLED);
                var run = management.triggerJob(KEY, "batch", "2026-12-21");
                await(() -> queries.findRun(run.runId()).state() == JobRunState.SUCCEEDED);
                assertEquals(List.of("2026-12-21"), processed);
                assertEquals(1, queries.queryWorkItems(run.runId(), null, 10).size());
            } finally {
                worker.shutdown();
                assertTrue(worker.awaitTermination(WAIT));
            }
        }
    }

    /** 正式提供者只暴露分片契约。调用真实共享 JDBC，跨节点重放、回报和恢复不依赖旧 Java 入口。 */
    @Test
    void testShardedProviderServesManagementAndWorkersWithoutLegacyOperations() throws Exception {
        try (Database data = new Database(); HttpClient http = HttpClient.newHttpClient()) {
            ShardedJobStore provider = mock(ShardedJobStore.class, delegatesTo(data.first));
            try (var first = WindJobServerHost.start(provider, new InetSocketAddress("127.0.0.1", 0), 4, Duration.ofSeconds(2));
                 var second = host(data.second);
                 var client = new HttpSchedulerClient(root(first).resolve("worker/v2/"), KEY.application(), Duration.ofSeconds(3))) {
                client.declareHandler(KEY.application(), "scan", CAPABILITY);
                provider.createJob(KEY, new JobSpec("scan", "input", POLICY, new Sharding(1, Map.of()), null), JobDefinitionState.ENABLED);
                JsonNode accepted = trigger(http, first);
                assertEquals(accepted, trigger(http, second));
                var request = ClaimWorkRequest.withStartPermit(KEY.application(), client.workerId(), "claim", Map.of("scan", CAPABILITY), 1);
                var grant = client.claimShards(request).getFirst().context();
                assertEquals(accepted.required("runId").asString(), grant.runId());
                assertEquals(grant, client.claimShards(request).getFirst().context());
                client.startAttempt(grant.attemptId(), client.workerId(), "start");
                var report = new ReportExecutionRequest(grant.attemptId(), client.workerId(), ExecutionOutcome.SUCCEEDED, "done");
                client.report(report);
                client.report(report);
                assertEquals(JobRunState.SUCCEEDED, data.second.findRun(grant.runId()).state());
                assertEquals(1, provider.queryAttempts(grant.shardRunId(), 0, 10).size());
                second.close();
                var pending = provider.acceptShardRun(KEY, 1, "next", Instant.EPOCH, null);
                provider.requestCancellation(new CancelJobRunRequest(pending.runId(), pending.version(), "cancel", "operator", "停止待执行任务"));
                await(() -> data.second.findRun(pending.runId()).state() == JobRunState.CANCELLED);
                assertEquals(1, provider.queryRunCancellations(pending.runId(), 0, 10).size());
            }
            assertEquals(2, provider.queryRuns(KEY, null, 10).size());
        }
    }

    /** A 已提交领取但回执被截断；同一 Client 到 B 重放原授权，之后续租和回报仍属于原尝试。 */
    @Test
    void testClaimLostAtFirstNodeReplaysAtSecondWithoutNewAttempt() throws Exception {
        try (Database data = new Database(); WindJobServerHost first = host(data.first); WindJobServerHost second = host(data.second);
             SwitchProxy proxy = new SwitchProxy(first, second, "claims");
             HttpSchedulerClient client = new HttpSchedulerClient(proxy.workerEndpoint(), KEY.application(), Duration.ofSeconds(3))) {
            client.declareHandler(KEY.application(), "scan", CAPABILITY);
            data.create(1, null);
            var run = data.first.acceptShardRun(KEY, 1, "trigger", Instant.now(), null);
            var request = new ClaimWorkRequest(KEY.application(), client.workerId(), "original-claim", Map.of("scan", CAPABILITY), 1, true);
            assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class, () -> client.claimShards(request)).getError());
            assertTrue(proxy.lost.await(WAIT.toSeconds(), TimeUnit.SECONDS));
            var work = data.second.queryWorkItems(run.runId(), null, 10).getFirst();
            var original = data.second.queryAttempts(work.workItemId(), 0, 10).getFirst();
            var replay = client.claimShards(request).getFirst();
            assertEquals(original.attemptId(), replay.context().attemptId());
            assertEquals(original.leaseExpiresAt(), replay.leaseExpiresAt());
            assertEquals(original.deadlineAt(), replay.deadlineAt());
            assertEquals(1, data.second.queryAttempts(work.workItemId(), 0, 10).size());
            client.startAttempt(original.attemptId(), client.workerId(), "start");
            assertNotNull(client.renew(original.attemptId(), client.workerId()));
            client.report(new ReportExecutionRequest(original.attemptId(), client.workerId(), ExecutionOutcome.SUCCEEDED, "done"));
            await(() -> data.second.findRun(run.runId()).state() == JobRunState.SUCCEEDED);
            assertEquals(original.workerId(), data.second.findAttempt(original.attemptId()).workerId());
            assertEquals(ExecutionAttemptState.SUCCEEDED, data.second.findAttempt(original.attemptId()).state());
            assertSameRequestAcrossNodes(proxy);
            assertEquals(run.runId(), data.first.findRun(run.runId()).runId(), "关闭 A 不能关闭借入 Store");
        }
    }

    /** Worker 正常执行一次，A 的成功回报响应丢失且 A 退出后，经 B 原文重放并完成收尾。 */
    @Test
    void testWorkerReportLostAtFirstNodeDoesNotRepeatBusiness() throws Exception {
        try (Database data = new Database(); WindJobServerHost first = host(data.first); WindJobServerHost second = host(data.second);
             SwitchProxy proxy = new SwitchProxy(first, second, "reports");
             HttpSchedulerClient client = new HttpSchedulerClient(proxy.workerEndpoint(), KEY.application(), Duration.ofSeconds(3))) {
            data.jdbc.execute("CREATE TABLE business_result(id INT PRIMARY KEY, executions INT NOT NULL)");
            data.jdbc.update("INSERT INTO business_result VALUES(1,0)");
            HandlerBinding<String> binding = new HandlerBinding<>("scan", CAPABILITY, value -> value,
                    (value, execution) -> data.jdbc.update("UPDATE business_result SET executions=executions+1 WHERE id=1"));
            WindJobWorker worker = new WindJobWorker(client, KEY.application(), client.workerId(), List.of(binding), 1,
                    Duration.ofMillis(25), Duration.ofMillis(200), Duration.ofMillis(50));
            try {
                worker.start();
                data.create(1, null);
                var run = data.first.acceptShardRun(KEY, 1, "trigger", Instant.now(), null);
                assertTrue(proxy.replayed.await(WAIT.toSeconds(), TimeUnit.SECONDS), "必须经 B 确认原回报");
                await(() -> data.second.findRun(run.runId()).state() == JobRunState.SUCCEEDED);
                assertEquals(1, data.jdbc.queryForObject("SELECT executions FROM business_result WHERE id=1", Integer.class));
                var work = data.second.queryWorkItems(run.runId(), null, 10).getFirst();
                var attempts = data.second.queryAttempts(work.workItemId(), 0, 10);
                assertEquals(1, attempts.size());
                assertEquals(ExecutionAttemptState.SUCCEEDED, attempts.getFirst().state());
                assertSameRequestAcrossNodes(proxy);
            } finally {
                worker.shutdown(Duration.ofSeconds(2));
                assertTrue(worker.awaitTermination(WAIT));
            }
        }
    }

    /** 两个不同监听端口同时受理同一管理请求，仅提交一轮及完整四片，随后仍能跨节点读取。 */
    @Test
    void testConcurrentTriggerHasOneRunAcrossIndependentHosts() throws Exception {
        try (Database data = new Database(); WindJobServerHost first = host(data.first); WindJobServerHost second = host(data.second);
             HttpClient http = HttpClient.newHttpClient(); ExecutorService calls = Executors.newFixedThreadPool(2)) {
            data.first.declareHandler(KEY.application(), "scan", CAPABILITY);
            data.create(4, null);
            CountDownLatch start = new CountDownLatch(1);
            var a = calls.submit(() -> { start.await(); return trigger(http, first); });
            var b = calls.submit(() -> { start.await(); return trigger(http, second); });
            start.countDown();
            JsonNode firstRun = a.get(10, TimeUnit.SECONDS);
            JsonNode secondRun = b.get(10, TimeUnit.SECONDS);
            assertEquals(firstRun, secondRun);
            var runs = data.second.queryRuns(KEY, null, 10);
            assertEquals(1, runs.size());
            var works = data.second.queryWorkItems(runs.getFirst().runId(), null, 10);
            assertEquals(4, works.size());
            assertEquals(List.of(0, 1, 2, 3), works.stream().map(value -> value.shard().index()).sorted().toList());
            first.close();
            assertEquals(firstRun, trigger(http, second));
            assertEquals(4, data.first.queryWorkItems(runs.getFirst().runId(), null, 10).size());
        }
    }

    /** 两个实际扫描宿主消费同一到期计划，开放运行阻止后续轮；关闭 A 后 B 继续受理新任务。 */
    @Test
    void testBothHostsScanWithoutDuplicatingScheduledRun() throws Exception {
        try (Database data = new Database(); WindJobServerHost first = host(data.first); WindJobServerHost second = host(data.second);
             HttpClient http = HttpClient.newHttpClient()) {
            data.first.declareHandler(KEY.application(), "scan", CAPABILITY);
            data.create(3, new JobSchedule("* * * * * *", "UTC", MisfirePolicy.FIRE_ONCE));
            await(() -> data.first.queryRuns(KEY, null, 10).size() == 1);
            var run = data.second.queryRuns(KEY, null, 10).getFirst();
            assertEquals(3, data.second.queryWorkItems(run.runId(), null, 10).size());
            await(() -> scanned(http, first) && scanned(http, second));
            assertEquals(1, data.second.queryRuns(KEY, null, 10).size());
            first.close();
            JobKey next = new JobKey("billing", "after-node-exit");
            data.second.createJob(next, new JobSpec("scan", "next", POLICY, new Sharding(2, Map.of()),
                    new JobSchedule("* * * * * *", "UTC", MisfirePolicy.FIRE_ONCE)), JobDefinitionState.ENABLED);
            await(() -> data.second.queryRuns(next, null, 10).size() == 1);
            assertEquals(2, data.second.queryWorkItems(data.second.queryRuns(next, null, 10).getFirst().runId(), null, 10).size());
            assertEquals(run.runId(), data.first.findRun(run.runId()).runId());
        }
    }

    /** 首条开放运行损坏时，两台宿主都应能接流量、诊断坏行并收尾其他运行。修复后原运行可再次恢复。 */
    @Test
    void testDamagedRunDoesNotDisableBothHosts() throws Exception {
        try (Database data = new Database(); HttpClient http = HttpClient.newHttpClient()) {
            data.first.declareHandler(KEY.application(), "scan", CAPABILITY);
            data.create(1, null);
            data.first.acceptShardRun(KEY, 1, "one", Instant.EPOCH, null);
            JobKey other = new JobKey(KEY.application(), "other");
            data.first.createJob(other, "scan", "input", POLICY, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
            data.first.acceptShardRun(other, 1, "two", Instant.EPOCH, null);
            var runs = data.first.queryOpenRuns(null, 2);
            var broken = runs.getFirst();
            var healthy = runs.getLast();
            data.first.requestCancellation(broken.runId());
            data.second.requestCancellation(healthy.runId());
            byte[] key = broken.runId().getBytes(StandardCharsets.UTF_16BE);
            String original = data.jdbc.queryForObject("SELECT snapshot FROM t_tianshu_run WHERE run_id=?", String.class, key);
            assertEquals(1, data.jdbc.update("UPDATE t_tianshu_run SET snapshot='{' WHERE run_id=?", key));
            try (WindJobServerHost first = host(data.first); WindJobServerHost second = host(data.second)) {
                for (var node : List.of(first, second)) {
                    JsonNode observation = awaitReconciliation(http, node, "PARTIAL");
                    assertEquals(1, observation.required("rejected").asInt());
                    JsonNode failure = observation.required("failure");
                    assertEquals(broken.runId(), failure.required("runId").asString());
                    assertEquals("STATE_CONFLICT", failure.required("code").asString());
                    assertEquals(200, readiness(http, node));
                }
                await(() -> data.first.findRun(healthy.runId()).state() == JobRunState.CANCELLED);
                assertEquals("OPEN", data.jdbc.queryForObject("SELECT state FROM t_tianshu_run WHERE run_id=?", String.class, key));
                assertEquals(1, data.jdbc.update("UPDATE t_tianshu_run SET snapshot=? WHERE run_id=?", original, key));
                await(() -> data.second.findRun(broken.runId()).state() == JobRunState.CANCELLED);
                awaitReconciliation(http, first, "SUCCEEDED");
                data.first.close();
                await(() -> readiness(http, first) == 503);
                assertEquals("UNAVAILABLE", awaitReconciliation(http, first, "FAILED").required("failure").required("code").asString());
                assertEquals(200, readiness(http, second));
            }
        }
    }

    /** 整页只有坏快照也须返回物理游标。显式查询仍报告错误，不能把损坏伪装为空页或已完成。 */
    @ParameterizedTest
    @ValueSource(strings = {"null", "{}", "{"})
    void testRecoveryCursorAdvancesAcrossDamagedRun(String snapshot) throws Exception {
        try (Database data = new Database()) {
            data.first.declareHandler(KEY.application(), "scan", CAPABILITY);
            data.create(1, null);
            var run = data.first.acceptShardRun(KEY, 1, "one", Instant.EPOCH, null);
            assertEquals(1, data.jdbc.update("UPDATE t_tianshu_run SET snapshot=?", snapshot));
            var server = new WindJobServer(data.second, Clock.systemUTC(), Duration.ofSeconds(30));
            assertEquals(run.runId(), server.reconcileOpenRuns(null, 1));
            assertEquals(SchedulerError.STATE_CONFLICT, assertThrows(SchedulerException.class,
                    () -> data.first.queryOpenRuns(null, 1)).getError());
        }
    }

    /** 借入 Store 在正常关闭和端口占用启动失败后仍可用；共享组装没有悄悄提供本地日志副本。 */
    @Test
    void testBorrowedStoreRemainsUsableAfterCloseAndBindFailure() throws Exception {
        try (Database data = new Database(); HttpClient http = HttpClient.newHttpClient()) {
            try (WindJobServerHost host = host(data.first)) {
                assertEquals(404, http.send(HttpRequest.newBuilder(root(host).resolve("logs/v1/attempts/missing/batches/1")).GET().build(),
                        HttpResponse.BodyHandlers.discarding()).statusCode());
                assertEquals(404, http.send(HttpRequest.newBuilder(root(host).resolve("management/v1/applications/billing/attempt-logs/missing")).GET().build(),
                        HttpResponse.BodyHandlers.discarding()).statusCode());
            }
            data.first.declareHandler("billing", "scan", CAPABILITY);
            data.create(1, null);
            assertNotNull(data.second.findJob(KEY));
            try (ServerSocket occupied = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
                SchedulerException failure = assertThrows(SchedulerException.class,
                        () -> WindJobServerHost.start(data.first, new InetSocketAddress("127.0.0.1", occupied.getLocalPort()), 2, Duration.ofSeconds(2)));
                assertEquals(SchedulerError.UNAVAILABLE, failure.getError());
            }
            assertEquals(1, data.first.queryJobs("billing", null, 10).size());
        }
    }

    /** 初次可用性检查失败只释放 Host 资源；具备 close 的借入存储仍由调用方持有。 */
    @Test
    void testStartupCheckFailureDoesNotCloseBorrowedStore() throws Exception {
        try (Database data = new Database()) {
            data.first.declareHandler(KEY.application(), "scan", CAPABILITY);
            data.create(1, null);
            CloseableStore borrowed = closeable(data);
            doAnswer(invocation -> {
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "测试初次检查失败");
            }).when(borrowed).queryOpenRuns(nullable(String.class), anyInt());
            assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class,
                    () -> WindJobServerHost.start(borrowed, new InetSocketAddress("127.0.0.1", 0), 2, Duration.ofSeconds(1))).getError());
            assertEquals(KEY, data.first.findJob(KEY).key(), "启动失败不应关闭借入存储的实际数据库资源");
        }
    }

    /** 在途公开 Store 调用阻塞时关闭超时保持未退出，释放后重复关闭收敛且数据库仍可用。 */
    @Test
    void testCloseTimeoutWaitsForBorrowedStoreCallWithoutClosingIt() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean block = new AtomicBoolean();
        try (Database data = new Database()) {
            data.first.declareHandler(KEY.application(), "scan", CAPABILITY);
            data.create(1, null);
            CloseableStore borrowed = closeable(data);
            doAnswer(invocation -> {
                if (block.compareAndSet(true, false)) {
                    entered.countDown();
                    boolean interrupted = false;
                    while (release.getCount() != 0) {
                        try {
                            release.await();
                        } catch (InterruptedException interruption) {
                            interrupted = true;
                        }
                    }
                    if (interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
                return data.first.queryOpenRuns(invocation.getArgument(0), invocation.getArgument(1));
            }).when(borrowed).queryOpenRuns(nullable(String.class), anyInt());
            WindJobServerHost host = WindJobServerHost.start(borrowed, new InetSocketAddress("127.0.0.1", 0), 2, Duration.ofMillis(100));
            try {
                block.set(true);
                assertTrue(entered.await(WAIT.toSeconds(), TimeUnit.SECONDS));
                assertEquals(SchedulerError.UNAVAILABLE, assertThrows(SchedulerException.class, host::close).getError());
                assertEquals(KEY, data.first.findJob(KEY).key(), "关闭超时不能提前关闭借入数据库");
            } finally {
                release.countDown();
                long deadline = System.nanoTime() + WAIT.toNanos();
                while (true) {
                    try {
                        host.close();
                        break;
                    } catch (SchedulerException busy) {
                        assertTrue(System.nanoTime() < deadline, "释放在途调用后 Host 必须最终退出");
                        TimeUnit.MILLISECONDS.sleep(25);
                    }
                }
            }
            assertEquals(KEY, data.first.findJob(KEY).key(), "宿主正常退出也不接管调用方的数据库资源");
        }
    }

    /** 将真实共享 JDBC Store 作为外部端口，只有资源关闭和明确故障点使用替身。 */
    private static CloseableStore closeable(Database data) throws Exception {
        CloseableStore borrowed = mock(CloseableStore.class, delegatesTo(data.first));
        doAnswer(invocation -> {
            data.close();
            return null;
        }).when(borrowed).close();
        return borrowed;
    }

    private interface CloseableStore extends SchedulerStore, AutoCloseable {
        @Override
        void close() throws Exception;
    }

    private static WindJobServerHost host(SchedulerStore store) {
        return assertDoesNotThrow(() -> WindJobServerHost.start(store, new InetSocketAddress("127.0.0.1", 0), 4, Duration.ofSeconds(2)));
    }

    private static URI root(WindJobServerHost host) {
        return URI.create("http://127.0.0.1:" + host.address().getPort() + "/");
    }

    private static JsonNode trigger(HttpClient http, WindJobServerHost host) throws Exception {
        var response = http.send(HttpRequest.newBuilder(root(host).resolve(TRIGGER)).timeout(WAIT)
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString("{\"requestId\":\"same-request\",\"parameters\":null}")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(202, response.statusCode(), response.body());
        return MAPPER.readTree(response.body()).required("result");
    }

    private static int readiness(HttpClient http, WindJobServerHost host) {
        try {
            return http.send(HttpRequest.newBuilder(root(host).resolve("health/ready")).timeout(WAIT).GET().build(),
                    HttpResponse.BodyHandlers.discarding()).statusCode();
        } catch (IOException failure) {
            throw new IllegalStateException(failure);
        } catch (InterruptedException interruption) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interruption);
        }
    }

    private static JsonNode awaitReconciliation(HttpClient http, WindJobServerHost host, String state) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        JsonNode observation = scans(http, host).required("reconciliation");
        while (!state.equals(observation.required("state").asString())) {
            assertTrue(System.nanoTime() < deadline, "未观察到恢复状态 " + state + "，当前为 " + observation);
            TimeUnit.MILLISECONDS.sleep(25);
            observation = scans(http, host).required("reconciliation");
        }
        return observation;
    }

    private static boolean scanned(HttpClient http, WindJobServerHost host) {
        return scans(http, host).path("scheduling").path("finishedAt").isString();
    }

    private static JsonNode scans(HttpClient http, WindJobServerHost host) {
        try {
            var response = http.send(HttpRequest.newBuilder(root(host).resolve("management/v1/server/scans")).GET().timeout(WAIT).build(), HttpResponse.BodyHandlers.ofString());
            return MAPPER.readTree(response.body()).required("result");
        } catch (IOException failure) {
            throw new IllegalStateException(failure);
        } catch (InterruptedException interruption) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interruption);
        }
    }

    private static void assertSameRequestAcrossNodes(SwitchProxy proxy) {
        assertTrue(proxy.bodies.size() >= 2);
        assertTrue(Arrays.equals(proxy.bodies.getFirst(), proxy.bodies.getLast()), "重放请求正文必须原样保持");
        assertEquals(proxy.workers.getFirst(), proxy.workers.getLast());
        assertNotEquals(proxy.firstRoot, proxy.target);
        assertTrue(proxy.failures.isEmpty(), () -> "测试转发异常: " + proxy.failures);
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "双宿主预期状态未收敛");
            TimeUnit.MILLISECONDS.sleep(25);
        }
    }

    private static final class Database implements AutoCloseable {
        private final Connection keeper;
        private final JdbcTemplate jdbc;
        private final JdbcSchedulerStore first;
        private final JdbcSchedulerStore second;

        private Database() throws Exception {
            String url = "jdbc:h2:mem:ha_" + UUID.randomUUID() + ";MODE=MySQL;LOCK_TIMEOUT=5000";
            keeper = DriverManager.getConnection(url, "sa", "");
            try {
                ScriptUtils.executeSqlScript(keeper, new ClassPathResource("com/wind/tianshu/jdbc/shared-schema.sql"));
                var sourceA = new DriverManagerDataSource(url, "sa", "");
                var sourceB = new DriverManagerDataSource(url, "sa", "");
                jdbc = new JdbcTemplate(sourceA);
                first = JdbcSchedulerStore.open(sourceA, MAPPER, new SpringCronScheduleCalculator());
                second = JdbcSchedulerStore.open(sourceB, MAPPER, new SpringCronScheduleCalculator());
            } catch (Exception | Error failure) {
                keeper.close();
                throw failure;
            }
        }

        private void create(int shards, JobSchedule schedule) {
            first.createJob(KEY, new JobSpec("scan", "input", POLICY, new Sharding(shards, Map.of()), schedule), JobDefinitionState.ENABLED);
        }

        @Override
        public void close() throws Exception {
            first.close();
            second.close();
            keeper.close();
        }
    }

    /** 仅作为测试网络入口：原文转发；一次上游成功后截断下游响应并停止 A，再让原 Client 指向 B。 */
    private static final class SwitchProxy implements AutoCloseable {
        private final HttpServer listener;
        private final ExecutorService executor = Executors.newFixedThreadPool(4);
        private final HttpClient forward = HttpClient.newHttpClient();
        private final WindJobServerHost first;
        private final URI firstRoot;
        private final URI secondRoot;
        private final String operation;
        private final AtomicBoolean dropped = new AtomicBoolean();
        private final CountDownLatch lost = new CountDownLatch(1);
        private final CountDownLatch replayed = new CountDownLatch(1);
        private final List<byte[]> bodies = new CopyOnWriteArrayList<>();
        private final List<String> workers = new CopyOnWriteArrayList<>();
        private final List<Throwable> failures = new CopyOnWriteArrayList<>();
        private volatile URI target;

        private SwitchProxy(WindJobServerHost first, WindJobServerHost second, String operation) throws IOException {
            this.first = first;
            this.firstRoot = root(first);
            this.secondRoot = root(second);
            this.operation = "/worker/v2/" + operation;
            this.target = firstRoot;
            listener = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 16);
            listener.setExecutor(executor);
            listener.createContext("/", this::forward);
            listener.start();
        }

        private URI workerEndpoint() {
            return URI.create("http://127.0.0.1:" + listener.getAddress().getPort() + "/worker/v2/");
        }

        private void forward(HttpExchange exchange) throws IOException {
            try (exchange) {
                byte[] body = exchange.getRequestBody().readNBytes(1024 * 1024 + 1);
                if (body.length > 1024 * 1024) {
                    throw new IOException("测试请求超限");
                }
                String path = exchange.getRequestURI().getRawPath();
                boolean observed = path.equals(operation);
                if (observed) {
                    bodies.add(body);
                    workers.add(exchange.getRequestHeaders().getFirst("X-Wind-Worker"));
                }
                HttpRequest.Builder request = HttpRequest.newBuilder(target.resolve(exchange.getRequestURI())).timeout(WAIT)
                        .method(exchange.getRequestMethod(), HttpRequest.BodyPublishers.ofByteArray(body));
                for (String header : List.of("Content-Type", "X-Wind-Application", "X-Wind-Worker")) {
                    String value = exchange.getRequestHeaders().getFirst(header);
                    if (value != null) {
                        request.header(header, value);
                    }
                }
                HttpResponse<byte[]> response = forward.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
                if (observed && response.statusCode() == 200 && dropped.compareAndSet(false, true)) {
                    target = secondRoot;
                    first.close();
                    lost.countDown();
                    exchange.sendResponseHeaders(200, response.body().length + 1L);
                    exchange.getResponseBody().write('{');
                    return;
                }
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(response.statusCode(), response.body().length);
                exchange.getResponseBody().write(response.body());
                if (observed && dropped.get() && response.statusCode() == 200) {
                    replayed.countDown();
                }
            } catch (InterruptedException interruption) {
                Thread.currentThread().interrupt();
                failures.add(interruption);
            } catch (RuntimeException failure) {
                failures.add(failure);
            }
        }

        @Override
        public void close() throws InterruptedException {
            listener.stop(0);
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(WAIT.toSeconds(), TimeUnit.SECONDS));
            forward.shutdownNow();
            assertTrue(forward.awaitTermination(WAIT));
        }
    }
}
