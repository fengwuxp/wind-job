package com.wind.tianshu;

import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.bootstrap.WindJobServerHost;
import com.wind.tianshu.server.bootstrap.WindJobServerOptions;
import com.wind.tianshu.server.http.WindJobManagementHttpHandler;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.SchedulerStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * 扫描观察的实际 HTTP 消费；正式宿主接线与故障中的内存读取分别验证。
 *
 * @author wuxp
 * @since 2026-11-06
 */
class ServerScanHttpTests extends AbstractJdbcTests {

    private static final String PATH = "/management/v1/server/scans";
    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    @TempDir
    Path directory;

    /** 正式宿主提供只读观察，空轮可完整成功；管理查询不改变存活/就绪含义。 */
    @Test
    void testHostPublishesReadOnlyScanObservations() throws Exception {
        try (var created = EmbeddedSchedulerStore.create(directory, MAPPER, new SpringCronScheduleCalculator())) {
            created.queryOpenRuns(null, 1);
        }
        try (var host = WindJobServerHost.start(new WindJobServerOptions(directory, "127.0.0.1", 0, 4, Duration.ofSeconds(5)));
             HttpClient http = HttpClient.newHttpClient()) {
            JsonNode observations = result(request(http, host.address().getPort(), PATH, "GET"));
            assertEquals(Set.of("scheduling", "reconciliation"), Set.copyOf(observations.propertyNames()));
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (!observations.required("scheduling").required("state").asString().equals("SUCCEEDED")
                    || !observations.required("reconciliation").required("state").asString().equals("SUCCEEDED")) {
                assertTrue(System.nanoTime() < deadline);
                TimeUnit.MILLISECONDS.sleep(10);
                observations = result(request(http, host.address().getPort(), PATH, "GET"));
            }
            assertEquals(0, observations.required("scheduling").required("examined").asLong());
            assertEquals(200, request(http, host.address().getPort(), "/health/live", "GET").statusCode());
            assertEquals(200, request(http, host.address().getPort(), "/health/ready", "GET").statusCode());
            assertEquals(400, request(http, host.address().getPort(), PATH + "?unexpected=1", "GET").statusCode());
            assertEquals(404, request(http, host.address().getPort(), PATH + "/child", "GET").statusCode());
            HttpResponse<String> rejected = request(http, host.address().getPort(), PATH, "POST");
            assertEquals(405, rejected.statusCode());
            assertEquals("GET", rejected.headers().firstValue("Allow").orElseThrow());
        }
    }

    /** 存储查询阻塞时HTTP仍能读到RUNNING；停止超时不伪报结束，释放后才观察INTERRUPTED。 */
    @Test
    void testObservationReadDoesNotWaitForInFlightStore() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        SchedulerStore blocked = mock(SchedulerStore.class, delegatesTo(store));
        doAnswer(invocation -> {
            entered.countDown();
            assertTrue(release.await(10, TimeUnit.SECONDS));
            return store.queryOpenRuns(invocation.getArgument(0), invocation.getArgument(1));
        }).when(blocked).queryOpenRuns(any(), anyInt());
        WindJobServer server = new WindJobServer(blocked, clock, Duration.ofSeconds(30));
        try (Session session = new Session(server)) {
            server.startReconciliation(Duration.ofHours(1), 1);
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            try {
                JsonNode running = result(session.get()).required("reconciliation");
                assertEquals("RUNNING", running.required("state").asString());
                assertTrue(running.required("finishedAt").isNull());
                server.shutdownReconciliation();
                assertFalse(server.awaitReconciliationTermination(Duration.ofMillis(30)));
                assertEquals("RUNNING", result(session.get()).required("reconciliation").required("state").asString());
            } finally {
                release.countDown();
                server.shutdownReconciliation();
                assertTrue(server.awaitReconciliationTermination(Duration.ofSeconds(5)));
            }
            JsonNode stopped = result(session.get()).required("reconciliation");
            assertEquals("INTERRUPTED", stopped.required("state").asString());
            assertTrue(stopped.required("lastSucceededAt").isNull());
        }
    }

    /** 存储不可用时查询返回明确失败快照且不泄露原始原因，不把扫描失败改成HTTP查询失败。 */
    @Test
    void testFailedScanHasSafeHttpDetail() throws Exception {
        SchedulerStore unavailable = mock(SchedulerStore.class, delegatesTo(store));
        doAnswer(invocation -> {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "sensitive-db-password", new IllegalStateException("sensitive-cause"));
        }).when(unavailable).queryOpenRuns(any(), anyInt());
        WindJobServer server = new WindJobServer(unavailable, clock, Duration.ofSeconds(30));
        try (Session session = new Session(server)) {
            server.startReconciliation(Duration.ofHours(1), 1);
            try {
                JsonNode observation = result(session.get()).required("reconciliation");
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (!observation.required("state").asString().equals("FAILED")) {
                    assertTrue(System.nanoTime() < deadline);
                    TimeUnit.MILLISECONDS.sleep(10);
                    observation = result(session.get()).required("reconciliation");
                }
                assertEquals("UNAVAILABLE", observation.required("failure").required("code").asString());
                assertFalse(observation.toString().contains("sensitive"));
                assertEquals("NOT_STARTED", result(session.get()).required("scheduling").required("state").asString());
            } finally {
                server.shutdownReconciliation();
                assertTrue(server.awaitReconciliationTermination(Duration.ofSeconds(5)));
            }
        }
    }

    private static JsonNode result(HttpResponse<String> response) {
        assertEquals(200, response.statusCode(), response.body());
        JsonNode envelope = MAPPER.readTree(response.body());
        assertEquals(1, envelope.required("version").asInt());
        return envelope.required("result");
    }

    private static HttpResponse<String> request(HttpClient client, int port, String path, String method) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).timeout(Duration.ofSeconds(2))
                .method(method, HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static final class Session implements AutoCloseable {
        private final HttpServer listener;
        private final HttpClient client = HttpClient.newHttpClient();
        private final ExecutorService executor = Executors.newFixedThreadPool(2);

        private Session(WindJobServer server) throws Exception {
            listener = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
            listener.setExecutor(executor);
            listener.createContext("/management/v1/", new WindJobManagementHttpHandler(server, server::queryScanObservations));
            listener.start();
        }

        private HttpResponse<String> get() throws Exception {
            return request(client, listener.getAddress().getPort(), PATH, "GET");
        }

        @Override
        public void close() {
            listener.stop(0);
            client.close();
            executor.close();
        }
    }
}
