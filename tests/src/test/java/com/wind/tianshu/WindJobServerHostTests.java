package com.wind.tianshu;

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
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.bootstrap.WindJobServerApplication;
import com.wind.tianshu.server.bootstrap.WindJobServerHost;
import com.wind.tianshu.server.bootstrap.WindJobServerOptions;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.support.WindJobServerHostProcess;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 独立 Server 宿主的文件、真实 HTTP 与进程生命周期验证。
 * 数据准备只使用正式 Store 的公开接口，不新增管理 HTTP，也不访问宿主私有状态。
 *
 * @author wuxp
 * @since 2026-11-02
 */
class WindJobServerHostTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final SpringCronScheduleCalculator CALCULATOR = new SpringCronScheduleCalculator();
    private static final JobKey KEY = new JobKey("billing", "host-scan");
    private static final HandlerCapability CAPABILITY = new HandlerCapability("host-v1", RecoveryMode.NONE);
    private static final ExecutionPolicy POLICY = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null);

    @TempDir
    Path directory;

    /** 环境配置解析在打开目录前拒绝非法值；显式端口0供操作系统选择可用端口。 */
    @Test
    void testOptionsValidateEnvironmentBeforeCreatingFiles() {
        Path missing = directory.resolve("never-created");
        var defaults = WindJobServerOptions.fromEnvironment(Map.of("TIANSHU_DATA_DIR", missing.toString()));
        assertEquals(missing, defaults.dataDirectory());
        assertEquals(8080, defaults.port());
        assertEquals("0.0.0.0", defaults.bindAddress());
        assertEquals(16, defaults.httpThreads());
        assertEquals(Duration.ofSeconds(30), defaults.shutdownTimeout());
        assertThrows(IllegalArgumentException.class, () -> WindJobServerOptions.fromEnvironment(Map.of("TIANSHU_PORT", "not-a-port")));
        assertThrows(IllegalArgumentException.class, () -> new WindJobServerOptions(missing, "127.0.0.1", 65536, 1, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> new WindJobServerOptions(missing, "127.0.0.1", 0, 0, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> new WindJobServerOptions(missing, "127.0.0.1", 0, 1, Duration.ZERO));
        assertFalse(Files.exists(missing));
    }

    /** init为独立命令，完成后释放目录；再次init拒绝覆盖已保存的任务。 */
    @Test
    void testMainInitializationCreatesOnceAndPreservesExistingData() throws Exception {
        Path data = directory.resolve("data");
        try (Child initializer = Child.application("init", data)) {
            assertEquals(0, initializer.awaitExit());
        }
        try (EmbeddedSchedulerStore store = open(data)) {
            store.declareHandler(KEY.application(), "scan", CAPABILITY);
            store.createJob(KEY, "scan", "preserved", POLICY, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        }
        try (Child initializer = Child.application("init", data)) {
            assertTrue(initializer.awaitExit() != 0, "重复初始化必须失败");
        }
        try (EmbeddedSchedulerStore store = open(data)) {
            assertEquals("preserved", store.findJob(KEY).parameters());
        }
    }

    /** serve缺库应直接失败，不把路径错误变成新的空调度系统。 */
    @Test
    void testMainServeRequiresExistingStore() throws Exception {
        Path missing = directory.resolve("missing");
        try (Child child = Child.application("serve", missing)) {
            assertTrue(child.awaitExit() != 0, "缺库不能进入服务状态");
        }
        assertFalse(Files.exists(missing.resolve("scheduler.mv.db")));
    }

    /** 启动后通过真实探针观察就绪，关闭后端口和数据所有权可复用。 */
    @Test
    void testHostHealthAndRepeatedCloseReleaseResources() throws Exception {
        Path data = initialized();
        WindJobServerHost host = WindJobServerHost.start(options(data, 0));
        int port = host.address().getPort();
        try (HttpClient http = http()) {
            awaitHealth(http, port, "/health/ready", 200);
            var live = get(http, port, "/health/live");
            assertEquals(200, live.statusCode());
            assertEquals("UP", MAPPER.readTree(live.body()).required("status").asString());
        } finally {
            host.close();
        }
        host.close();
        try (HttpClient http = http()) {
            assertThrows(IOException.class, () -> get(http, port, "/health/live"));
        }
        try (ServerSocket reused = new ServerSocket()) {
            reused.bind(new InetSocketAddress("127.0.0.1", port));
            assertEquals(port, reused.getLocalPort());
        }
        try (EmbeddedSchedulerStore store = open(data)) {
            assertTrue(store.queryJobs(KEY.application(), null, 10).isEmpty());
        }
    }

    /** 端口已被占用时启动失败，已打开的数据目录必须释放，之后仍可正常启动。 */
    @Test
    void testBindFailureReleasesOpenedStore() throws Exception {
        Path data = initialized();
        try (ServerSocket occupied = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            assertThrows(Exception.class, () -> WindJobServerHost.start(options(data, occupied.getLocalPort())));
            try (EmbeddedSchedulerStore store = open(data)) {
                assertTrue(store.queryOpenRuns(null, 1).isEmpty());
            }
        }
        try (WindJobServerHost host = WindJobServerHost.start(options(data, 0)); HttpClient http = http()) {
            awaitHealth(http, host.address().getPort(), "/health/ready", 200);
        }
    }

    /** 探针只接受指定GET路径，不把未知路由或写请求误报为存活。 */
    @Test
    void testHealthRejectsUnknownPathAndMethod() throws Exception {
        try (WindJobServerHost host = WindJobServerHost.start(options(initialized(), 0)); HttpClient http = http()) {
            int port = host.address().getPort();
            awaitHealth(http, port, "/health/ready", 200);
            assertEquals(404, get(http, port, "/health/live-extra").statusCode());
            assertEquals(404, get(http, port, "/unknown").statusCode());
            var request = HttpRequest.newBuilder(address(port, "/health/live")).timeout(Duration.ofSeconds(3))
                    .POST(HttpRequest.BodyPublishers.noBody()).build();
            var response = http.send(request, HttpResponse.BodyHandlers.ofString());
            assertEquals(405, response.statusCode());
            assertEquals("GET", response.headers().firstValue("Allow").orElseThrow());
        }
    }

    /** 正式宿主推进预存Cron，两个HTTP Worker实际写出四个业务分片，关闭重开后成功历史可查询。 */
    @Test
    void testScheduledJobRunsThroughHttpWorkersAndPersistsHistory() throws Exception {
        Path data = initialized();
        Path output = Files.createDirectory(directory.resolve("business"));
        try (EmbeddedSchedulerStore store = open(data)) {
            store.declareHandler(KEY.application(), "scan", CAPABILITY);
            store.createJob(KEY, new JobSpec("scan", "business", POLICY, new Sharding(4, Map.of()),
                    new JobSchedule("* * * * * *", "Asia/Shanghai", MisfirePolicy.FIRE_ONCE)), JobDefinitionState.ENABLED);
        }
        try (WindJobServerHost host = WindJobServerHost.start(options(data, 0));
             HttpSchedulerClient firstClient = client(host.address().getPort());
             HttpSchedulerClient secondClient = client(host.address().getPort())) {
            CountDownLatch entered = new CountDownLatch(2);
            CountDownLatch proceed = new CountDownLatch(1);
            HandlerBinding<String> binding = new HandlerBinding<>("scan", CAPABILITY, value -> value, (value, execution) -> {
                entered.countDown();
                if (!proceed.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("业务处理未在时限内放行");
                }
                execution.checkActive();
                var context = execution.context();
                Files.writeString(output.resolve("part-" + context.shardIndex()), value + ":" + context.shardCount());
            });
            WindJobWorker first = worker(firstClient, binding);
            WindJobWorker second = worker(secondClient, binding);
            try {
                first.start();
                second.start();
                assertTrue(entered.await(10, TimeUnit.SECONDS), "两个Worker均应领取一个逻辑片");
                proceed.countDown();
                await(() -> {
                    for (int i = 0; i < 4; i++) {
                        if (!Files.exists(output.resolve("part-" + i))) {
                            return false;
                        }
                    }
                    return true;
                });
            } finally {
                proceed.countDown();
                first.shutdown(Duration.ofSeconds(2));
                second.shutdown(Duration.ofSeconds(2));
                assertTrue(first.awaitTermination(Duration.ofSeconds(10)));
                assertTrue(second.awaitTermination(Duration.ofSeconds(10)));
            }
        }
        try (EmbeddedSchedulerStore store = open(data)) {
            var succeeded = store.queryRuns(KEY, null, 20).stream().filter(run -> run.state() == JobRunState.SUCCEEDED).toList();
            assertFalse(succeeded.isEmpty(), "宿主应完成计划受理与运行收尾");
            Set<String> owners = new HashSet<>();
            for (var work : store.queryWorkItems(succeeded.getFirst().runId(), null, 10)) {
                assertEquals(1, store.queryAttempts(work.workItemId(), 0, 10).size());
                owners.add(store.queryAttempts(work.workItemId(), 0, 10).getFirst().workerId());
            }
            assertEquals(2, owners.size());
            for (int i = 0; i < 4; i++) {
                assertEquals("business:4", Files.readString(output.resolve("part-" + i)));
            }
        }
    }

    /** Server关闭不代表远端Handler退出，已发开始许可和取消事实不能因宿主停止而被改写。 */
    @Test
    void testHostShutdownPreservesActiveRemoteAuthorization() throws Exception {
        Path data = initialized();
        String runId;
        try (EmbeddedSchedulerStore store = open(data)) {
            store.declareHandler(KEY.application(), "scan", CAPABILITY);
            store.createJob(KEY, "scan", "input", POLICY, JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
            runId = store.acceptShardRun(KEY, 1, "trigger", Instant.EPOCH, null).runId();
        }
        String attemptId;
        Instant lease;
        try (WindJobServerHost host = WindJobServerHost.start(options(data, 0)); HttpSchedulerClient remote = client(host.address().getPort())) {
            var assignment = remote.claimShards(new ClaimWorkRequest(KEY.application(), remote.workerId(), "claim", Map.of("scan", CAPABILITY), 1, true)).getFirst();
            attemptId = assignment.context().attemptId();
            lease = remote.startAttempt(attemptId, remote.workerId(), "start").leaseExpiresAt();
        }
        try (EmbeddedSchedulerStore store = open(data)) {
            assertEquals(ExecutionAttemptState.ACTIVE, store.findAttempt(attemptId).state());
            assertEquals(lease, store.findAttempt(attemptId).leaseExpiresAt());
            assertEquals(JobRunState.OPEN, store.findRun(runId).state());
            assertNull(store.findRun(runId).cancelRequestedAt());
        }
    }

    /** 未完整上传的请求不能让宿主关闭无界等待；关闭后目录仍可打开，原数据不丢失。 */
    @Test
    void testIncompleteHttpBodyCannotPreventShutdown() throws Exception {
        Path data = initialized();
        WindJobServerHost host = WindJobServerHost.start(new WindJobServerOptions(data, "127.0.0.1", 0, 2, Duration.ofSeconds(1)));
        try (Socket socket = new Socket("127.0.0.1", host.address().getPort())) {
            socket.setSoTimeout(4000);
            sendIncompleteRequest(socket);
            awaitContinue(socket);
            long start = System.nanoTime();
            host.close();
            assertTrue(Duration.ofNanos(System.nanoTime() - start).compareTo(Duration.ofSeconds(5)) < 0, "慢请求关闭超过预算及网络清理容差");
        } finally {
            host.close();
        }
        try (EmbeddedSchedulerStore store = open(data)) {
            assertTrue(store.queryOpenRuns(null, 1).isEmpty());
        }
    }

    /** main收到正常终止信号后退出，监听端口及文件所有权均归还，原库可继续使用。 */
    @Test
    void testMainSigtermClosesListenerAndReleasesDirectory() throws Exception {
        Path data = initialized();
        int port;
        try (Child child = Child.application("serve", data); HttpClient http = http()) {
            port = child.startedPort();
            awaitHealth(http, port, "/health/ready", 200);
            child.terminate();
        }
        try (EmbeddedSchedulerStore store = open(data); ServerSocket socket = new ServerSocket()) {
            socket.bind(new InetSocketAddress("127.0.0.1", port));
            assertTrue(store.queryOpenRuns(null, 1).isEmpty());
        }
    }

    /** 子JVM在HTTP初始化前设置JDK超时，缺少剩余请求体时连接会被有限时间关闭。 */
    @Test
    void testMainRequestDeadlineClosesIncompleteBody() throws Exception {
        try (Child child = Child.applicationWithShortHttpTimeout(initialized())) {
            int port = child.startedPort();
            try (Socket socket = new Socket("127.0.0.1", port)) {
                socket.setSoTimeout(6000);
                sendIncompleteRequest(socket);
                awaitContinue(socket);
                long start = System.nanoTime();
                int read = socket.getInputStream().read();
                assertEquals(-1, read, "不完整请求不能得到成功响应");
                assertTrue(Duration.ofNanos(System.nanoTime() - start).compareTo(Duration.ofSeconds(6)) < 0);
            }
            child.terminate();
        }
    }

    /** 存储真实JDBC调用失败后ready撤销，live仍可响应且返回不泄漏外部异常。 */
    @Test
    void testStoreFailureRevokesReadinessWithoutBreakingLiveness() throws Exception {
        try (Child child = Child.failureProbe(initialized()); HttpClient http = http()) {
            int port = child.startedPort();
            awaitHealth(http, port, "/health/ready", 200);
            child.command("FAIL");
            assertEquals("FAILURE_ARMED", child.event());
            awaitHealth(http, port, "/health/ready", 503);
            var response = get(http, port, "/health/ready");
            assertEquals("DOWN", MAPPER.readTree(response.body()).required("status").asString());
            assertFalse(response.body().contains("secret-database-error"));
            assertEquals(200, get(http, port, "/health/live").statusCode());
            child.command("STOP");
            assertEquals(0, child.awaitExit());
        }
    }

    /** 关闭超时必须保持在途存储的所有权；解除外部阻塞后再次关闭能归还目录。 */
    @Test
    void testShutdownTimeoutRetainsOwnershipUntilInFlightStorageExits() throws Exception {
        Path data = initialized();
        try (Child child = Child.closeBlockedProbe(data)) {
            assertTrue(child.startedPort() > 0);
            assertEquals("CLOSE_RETAINED", child.event());
            SchedulerException retained = assertThrows(SchedulerException.class, () -> open(data));
            assertEquals(SchedulerError.UNAVAILABLE, retained.getError());
            child.command("RELEASE");
            assertEquals("CLOSE_RECOVERED", child.event());
            try (EmbeddedSchedulerStore store = open(data)) {
                assertTrue(store.queryJobs(KEY.application(), null, 1).isEmpty());
            }
            child.command("STOP");
            assertEquals(0, child.awaitExit());
        }
    }

    private Path initialized() {
        Path data = directory.resolve("scheduler");
        try (EmbeddedSchedulerStore ignored = EmbeddedSchedulerStore.create(data, MAPPER, CALCULATOR)) {
            return data;
        }
    }

    private static EmbeddedSchedulerStore open(Path data) {
        return EmbeddedSchedulerStore.open(data, MAPPER, CALCULATOR);
    }

    private static WindJobServerOptions options(Path data, int port) {
        return new WindJobServerOptions(data, "127.0.0.1", port, 4, Duration.ofSeconds(3));
    }

    private static HttpClient http() {
        return HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    }

    private static URI address(int port, String path) {
        return URI.create("http://127.0.0.1:" + port + path);
    }

    private static HttpResponse<String> get(HttpClient http, int port, String path) throws IOException, InterruptedException {
        return http.send(HttpRequest.newBuilder(address(port, path)).timeout(Duration.ofSeconds(3)).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void awaitHealth(HttpClient http, int port, String path, int expected) throws Exception {
        await(() -> get(http, port, path).statusCode() == expected);
    }

    private static HttpSchedulerClient client(int port) {
        return new HttpSchedulerClient(address(port, "/worker/v2/"), KEY.application(), Duration.ofSeconds(3));
    }

    private static WindJobWorker worker(HttpSchedulerClient client, HandlerBinding<?> binding) {
        return new WindJobWorker(client, KEY.application(), client.workerId(), List.of(binding), 1,
                Duration.ofMillis(50), Duration.ofSeconds(5), Duration.ofMillis(100));
    }

    private static void sendIncompleteRequest(Socket socket) throws IOException {
        String headers = "POST /worker/v2/declarations HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
                + "X-Wind-Application: billing\r\nX-Wind-Worker: " + UUID.randomUUID() + "\r\nExpect: 100-continue\r\nContent-Length: 1024\r\n\r\n{";
        socket.getOutputStream().write(headers.getBytes(StandardCharsets.UTF_8));
        socket.getOutputStream().flush();
    }

    private static void awaitContinue(Socket socket) throws IOException {
        StringBuilder response = new StringBuilder();
        while (!response.toString().endsWith("\r\n\r\n")) {
            int next = socket.getInputStream().read();
            assertTrue(next >= 0, "等待请求体前连接意外关闭");
            response.append((char) next);
            assertTrue(response.length() < 1024, "临时响应过大");
        }
        assertTrue(response.toString().startsWith("HTTP/1.1 100"), response.toString());
    }

    /** 按公开HTTP或业务文件观察等待完成，不用固定睡眠推断线程执行顺序。 */
    private static void await(Condition condition) throws Exception {
        long end = System.nanoTime() + Duration.ofSeconds(12).toNanos();
        while (!condition.test()) {
            assertTrue(System.nanoTime() < end, "等待宿主外显结果超时");
            TimeUnit.MILLISECONDS.sleep(25);
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static final class Child implements AutoCloseable {

        private final Process process;
        private final ExecutorService reader = Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon(true).factory());
        private final BlockingQueue<String> events = new LinkedBlockingQueue<>();
        private final StringBuffer output = new StringBuffer();

        private Child(Path data, String main, List<String> arguments, boolean shortTimeout) throws IOException {
            var command = new ArrayList<String>();
            command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
            if (shortTimeout) {
                command.add("-Dsun.net.httpserver.maxReqTime=1");
                command.add("-Dsun.net.httpserver.maxRspTime=1");
            }
            command.add("-cp");
            command.add(System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")));
            command.add(main);
            command.addAll(arguments);
            ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
            Map<String, String> environment = builder.environment();
            environment.keySet().removeIf(key -> key.startsWith("TIANSHU_"));
            environment.putAll(Map.of("TIANSHU_DATA_DIR", data.toString(), "TIANSHU_BIND_ADDRESS", "127.0.0.1", "TIANSHU_PORT", "0",
                    "TIANSHU_HTTP_THREADS", "4", "TIANSHU_SHUTDOWN_SECONDS", "2"));
            process = builder.start();
            reader.submit(() -> {
                try (var lines = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = lines.readLine()) != null) {
                        output.append(line).append('\n');
                        if (line.startsWith("TIANSHU_SERVER_STARTED ") || line.startsWith("HOST_TEST ")) {
                            events.add(line);
                        }
                    }
                } catch (IOException failure) {
                    output.append(failure).append('\n');
                } finally {
                    events.add("CLOSED");
                }
            });
        }

        private static Child application(String command, Path data) throws IOException {
            return new Child(data, WindJobServerApplication.class.getName(), List.of(command), false);
        }

        private static Child applicationWithShortHttpTimeout(Path data) throws IOException {
            return new Child(data, WindJobServerApplication.class.getName(), List.of("serve"), true);
        }

        private static Child failureProbe(Path data) throws IOException {
            return new Child(data, WindJobServerHostProcess.class.getName(), List.of(data.toString()), false);
        }

        private static Child closeBlockedProbe(Path data) throws IOException {
            return new Child(data, WindJobServerHostProcess.class.getName(), List.of(data.toString(), "close-block"), false);
        }

        private String event() throws InterruptedException {
            String result = events.poll(15, TimeUnit.SECONDS);
            assertNotNull(result, () -> "子进程握手超时: " + output);
            assertFalse("CLOSED".equals(result), () -> "子进程提前退出: " + output);
            if (result.startsWith("HOST_TEST ")) {
                return result.substring("HOST_TEST ".length());
            }
            return result;
        }

        private int startedPort() throws InterruptedException {
            String result = event();
            assertTrue(result.startsWith("TIANSHU_SERVER_STARTED "), () -> "未收到启动结果: " + output);
            return Integer.parseInt(result.substring("TIANSHU_SERVER_STARTED ".length()));
        }

        private void command(String value) throws IOException {
            process.getOutputStream().write((value + "\n").getBytes(StandardCharsets.UTF_8));
            process.getOutputStream().flush();
        }

        private int awaitExit() throws InterruptedException {
            assertTrue(process.waitFor(15, TimeUnit.SECONDS), () -> "子进程未退出: " + output);
            return process.exitValue();
        }

        private void terminate() throws InterruptedException {
            process.destroy();
            assertTrue(process.waitFor(15, TimeUnit.SECONDS), () -> "正常终止未在时限内退出: " + output);
        }

        @Override
        public void close() throws InterruptedException {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertTrue(process.waitFor(15, TimeUnit.SECONDS), "清理子进程失败");
            }
            reader.shutdown();
            assertTrue(reader.awaitTermination(15, TimeUnit.SECONDS), "读取子进程输出未退出");
        }
    }
}
