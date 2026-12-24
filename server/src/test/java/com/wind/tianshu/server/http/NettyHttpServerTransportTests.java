package com.wind.tianshu.server.http;

import com.wind.tianshu.core.protocol.WindTransportAuthenticator;
import com.wind.tianshu.core.protocol.WorkerRegisterRequest;
import com.wind.tianshu.server.ServerOptions;
import com.wind.tianshu.server.service.Scheduler;
import com.wind.tianshu.server.service.SchedulerSettings;
import com.wind.tianshu.server.spi.WindJobTriggerStrategy;
import com.wind.tianshu.server.spi.WindShardAllocationStrategy;
import com.wind.tianshu.server.store.Store;
import com.wind.tianshu.server.store.StoreSchema;
import org.h2.jdbcx.JdbcDataSource;
import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 独占 H2 和真实 HTTP 端口，用单个请求许可验证挂起、断连、过载和停止行为。
 */
@NullMarked
class NettyHttpServerTransportTests {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final String ORIGIN = "https://console.example";
    private static final String APPS = "/tianshu/api/v1/apps";
    private static final String POLL = "/tianshu/worker/v1/poll";
    private static final String POLL_BODY = """
            {"appCode":"app","workerId":"worker","maxShards":1,"waitMillis":30000}
            """;

    private final Connection database;
    private final Scheduler scheduler;
    private final NettyHttpServerTransport server;
    private final HttpClient client = HttpClient.newHttpClient();
    private final BlockingAuthenticator auth = new BlockingAuthenticator();

    NettyHttpServerTransportTests() throws SQLException, IOException {
        JdbcDataSource dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:" + UUID.randomUUID());
        database = dataSource.getConnection();
        StoreSchema.initialize(dataSource);
        SchedulerSettings settings = SchedulerSettings.defaults();
        scheduler = Scheduler.create(Store.create(dataSource, JSON), Instant::now, settings,
                WindJobTriggerStrategy.withDefaults(),
                WindShardAllocationStrategy.fairLoad());
        scheduler.leases().register(new WorkerRegisterRequest("app", "worker", Set.of("handler"), 1, List.of()));
        ServerOptions options = new ServerOptions(0, dataSource.getURL(), null, null, settings);
        server = new NettyHttpServerTransport(options, scheduler, JSON, auth, dataSource, 1, ORIGIN);
        server.start();
    }

    @AfterEach
    void stop() throws SQLException {
        auth.resume.countDown();
        server.close();
        client.close();
        database.close();
    }

    @Test
    void testLongPollReleasesSlotAndShutdownFlushesEmptyResponse() throws Exception {
        HttpRequest poll = request(POLL).POST(HttpRequest.BodyPublishers.ofString(POLL_BODY)).build();
        CompletableFuture<HttpResponse<String>> pending = client.sendAsync(poll, HttpResponse.BodyHandlers.ofString());
        awaitPending(1);
        HttpResponse<String> health = client.send(request("/health").GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, health.statusCode());
        assertFalse(pending.isDone());
        server.close();

        HttpResponse<String> response = pending.get(3, TimeUnit.SECONDS);
        assertEquals(200, response.statusCode());
        assertEquals(JSON.readTree("{\"tasks\":[]}"), JSON.readTree(response.body()));
        assertEquals(0, scheduler.broker().pendingCount());
    }

    @Test
    void testDisconnectCancelsHeldPollBeforeItsTimeout() throws Exception {
        try (Socket connection = new Socket("127.0.0.1", server.getPort())) {
            String http = "POST " + POLL + " HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
                    + "Content-Length: " + POLL_BODY.length() + "\r\n\r\n" + POLL_BODY;
            connection.getOutputStream().write(http.getBytes(StandardCharsets.US_ASCII));
            awaitPending(1);
        }
        awaitPending(0);
        HttpResponse<String> health = client.send(request("/health").GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, health.statusCode());
    }

    @Test
    void testSlowAuthenticationRunsOnVirtualThreadAndExcessRequestGetsBusy() throws Exception {
        HttpRequest slow = request(APPS).header("X-Wait", "yes").GET().build();
        CompletableFuture<HttpResponse<String>> first = client.sendAsync(slow, HttpResponse.BodyHandlers.ofString());
        try {
            assertTrue(auth.entered.await(3, TimeUnit.SECONDS));
            assertTrue(auth.virtual.get());
            HttpResponse<String> excess = client.send(request(APPS).GET().build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(503, excess.statusCode());
            assertEquals("SERVER_BUSY", JSON.readTree(excess.body()).path("errorCode").asString());
        } finally {
            auth.resume.countDown();
        }
        assertEquals(200, first.get(3, TimeUnit.SECONDS).statusCode());
    }

    @Test
    void testOversizedChunkedAndExpectContinueRequestsUseProtocolErrorEnvelope() throws Exception {
        byte[] oversized = new byte[1024 * 1024 + 1];
        HttpRequest chunked = request(APPS).POST(HttpRequest.BodyPublishers.ofInputStream(
                () -> new ByteArrayInputStream(oversized))).build();
        HttpRequest expect = request(APPS).expectContinue(true)
                .POST(HttpRequest.BodyPublishers.ofByteArray(oversized)).build();
        for (HttpRequest request : List.of(chunked, expect)) {
            HttpResponse<String> rejected = client.send(request, HttpResponse.BodyHandlers.ofString());
            assertEquals(413, rejected.statusCode());
            assertEquals("PAYLOAD_TOO_LARGE", JSON.readTree(rejected.body()).path("errorCode").asString());
        }
    }

    @Test
    void testAllowedManagementPreflightBypassesAuthenticationButWorkerDoesNot() throws Exception {
        HttpResponse<String> approved = preflight(APPS, ORIGIN);
        assertEquals(204, approved.statusCode());
        assertEquals(ORIGIN, approved.headers().firstValue("Access-Control-Allow-Origin").orElseThrow());
        assertTrue(approved.headers().firstValue("Access-Control-Allow-Methods").orElseThrow().contains("POST"));
        assertTrue(approved.headers().firstValue("Access-Control-Allow-Headers").orElseThrow().contains("Authorization"));

        HttpResponse<String> foreign = preflight(APPS, "https://foreign.example");
        assertEquals(401, foreign.statusCode());
        assertTrue(foreign.headers().firstValue("Access-Control-Allow-Origin").isEmpty());
        HttpResponse<String> worker = preflight(POLL, ORIGIN);
        assertEquals(401, worker.statusCode());
        assertEquals("UNAUTHORIZED", JSON.readTree(worker.body()).path("errorCode").asString());
        assertTrue(worker.headers().firstValue("Access-Control-Allow-Origin").isEmpty());
    }

    private HttpResponse<String> preflight(String path, String origin) throws IOException, InterruptedException {
        HttpRequest options = request(path).header("Origin", origin).header("X-Reject", "yes")
                .method("OPTIONS", HttpRequest.BodyPublishers.noBody()).build();
        return client.send(options, HttpResponse.BodyHandlers.ofString());
    }

    private HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.getPort() + path))
                .timeout(Duration.ofSeconds(5));
    }

    private void awaitPending(int expected) throws InterruptedException {
        long start = System.nanoTime();
        while (scheduler.broker().pendingCount() != expected && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(3)) {
            Thread.sleep(10);
        }
        assertEquals(expected, scheduler.broker().pendingCount());
    }

    /**
     * 用一次可控的阻塞模拟慢鉴权，观察调度线程和背压响应。
     */
    private static final class BlockingAuthenticator implements WindTransportAuthenticator {

        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch resume = new CountDownLatch(1);
        private final AtomicBoolean virtual = new AtomicBoolean();

        @Override
        public void apply(Map<String, String> headers) {
            // 测试使用原始 HTTP 请求直接指定请求头。
        }

        @Override
        public boolean verify(Map<String, String> headers) {
            if (headers.containsKey("x-wait")) {
                virtual.set(Thread.currentThread().isVirtual());
                entered.countDown();
                try {
                    return resume.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return !headers.containsKey("x-reject");
        }
    }
}
