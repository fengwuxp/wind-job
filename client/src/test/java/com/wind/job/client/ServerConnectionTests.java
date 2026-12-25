package com.wind.job.client;

import com.wind.job.core.enums.AttemptStatus;
import com.wind.job.core.protocol.ShardAttemptId;
import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.core.protocol.WindTransportAuthenticator;
import com.wind.job.core.protocol.WorkerCompleteRequest;
import com.wind.job.core.protocol.WorkerPollRequest;
import com.wind.job.core.protocol.enums.ProtocolErrorCode;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 通过回环连接观察连接池轮换、故障切换和协议回执，不读取客户端内部状态。
 */
class ServerConnectionTests {

    private static final WindTransportAuthenticator AUTHENTICATOR = new WindTransportAuthenticator.Noop();

    /**
     * 保持第一个请求未完成，第二次发送触发轮换。旧池须允许首个响应正常到达，之后主动释放连接。
     */
    @Test
    void testRotationDrainsExistingExchangeAndClosesOldConnection() throws Exception {
        try (ServerSocket server = listen();
             ServerConnection connection = new ServerConnection(url(server), AUTHENTICATOR, Duration.ofNanos(1));
             ExecutorService calls = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<HttpResponse<byte[]>> first = calls.submit(() -> get(connection));
            try (Socket old = receive(server)) {
                Future<HttpResponse<byte[]>> second = calls.submit(() -> get(connection));
                try (Socket replacement = receive(server)) {
                    respond(replacement, 200, "new");
                    assertEquals("new", new String(second.get(3, TimeUnit.SECONDS).body(), StandardCharsets.UTF_8));
                }
                respond(old, 200, "old");
                assertEquals("old", new String(first.get(3, TimeUnit.SECONDS).body(), StandardCharsets.UTF_8));
                assertEquals(-1, old.getInputStream().read());
            }
        }
    }

    @Test
    void testUnavailableResponseAndConnectionFailureSwitchNextRequest() throws Exception {
        try (ServerSocket first = listen(); ServerSocket second = listen();
             ServerConnection connection = new ServerConnection(url(first) + "," + url(second), AUTHENTICATOR);
             ExecutorService calls = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<HttpResponse<byte[]>> response = calls.submit(() -> get(connection));
            try (Socket peer = receive(first)) {
                respond(peer, 503, "offline");
                assertEquals(503, response.get(3, TimeUnit.SECONDS).statusCode());
            }
            second.close();
            assertThrows(IOException.class, () -> get(connection));
            Future<HttpResponse<byte[]>> recovered = calls.submit(() -> get(connection));
            try (Socket peer = receive(first)) {
                respond(peer, 200, "available");
                assertEquals(200, recovered.get(3, TimeUnit.SECONDS).statusCode());
            }
        }
    }

    @Test
    void testWorkerDistinguishesUnregisteredFromMissingRouteAndFencedCompletion() throws Exception {
        try (ServerSocket server = listen();
             WindWorkerTransport transport = new HttpWorkerTransport(url(server), AUTHENTICATOR);
             ExecutorService calls = Executors.newVirtualThreadPerTaskExecutor()) {
            WorkerPollRequest poll = new WorkerPollRequest("app", "worker", 1, 0);
            for (ProtocolErrorCode code : List.of(ProtocolErrorCode.NOT_FOUND, ProtocolErrorCode.WORKER_UNREGISTERED)) {
                Future<WindProtocolException> failure = calls.submit(() ->
                        assertThrows(WindProtocolException.class, () -> transport.poll(poll)));
                try (Socket peer = receive(server)) {
                    respond(peer, 404, "{\"success\":false,\"errorCode\":\"" + code + "\",\"errorMessage\":\"missing\"}");
                    WindProtocolException error = failure.get(3, TimeUnit.SECONDS);
                    assertEquals(404, error.getHttpStatus());
                    assertEquals(code, error.getProtocolErrorCode());
                    assertEquals("missing", error.getMessage());
                }
            }
            WorkerCompleteRequest result = new WorkerCompleteRequest("app", "worker", new ShardAttemptId("run", 0, 1),
                    AttemptStatus.SUCCEEDED, false, null, List.of());
            Future<Boolean> accepted = calls.submit(() -> transport.complete(result));
            try (Socket peer = receive(server)) {
                respond(peer, 204, "");
                assertTrue(accepted.get(3, TimeUnit.SECONDS));
            }
            Future<Boolean> replay = calls.submit(() -> transport.complete(result));
            try (Socket peer = receive(server)) {
                respond(peer, 409, "{\"success\":false,\"errorCode\":\"LEASE_FENCED\"}");
                assertFalse(replay.get(3, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void testStalledResponseBodyTimesOutAndSwitchesReplica() throws Exception {
        CountDownLatch releasePeer = new CountDownLatch(1);
        try (ServerSocket stalledServer = listen(); ServerSocket healthyServer = listen();
             ServerConnection connection = new ServerConnection(url(stalledServer) + "," + url(healthyServer), AUTHENTICATOR);
             ExecutorService peers = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<?> stallTask = peers.submit(() -> {
                try (Socket peer = receive(stalledServer)) {
                    String partial = "HTTP/1.1 200 OK\r\nContent-Length: 64\r\n\r\nhalf";
                    peer.getOutputStream().write(partial.getBytes(StandardCharsets.US_ASCII));
                    peer.getOutputStream().flush();
                    releasePeer.await(5, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                    Thread.currentThread().interrupt();
                }
            });
            try {
                assertThrows(HttpTimeoutException.class,
                        () -> connection.send("GET", "/health", null, Duration.ofMillis(200)));

                Future<HttpResponse<byte[]>> nextCall = peers.submit(() -> get(connection));
                try (Socket healthy = receive(healthyServer)) {
                    respond(healthy, 200, "recovered");
                    assertEquals("recovered", new String(nextCall.get(3, TimeUnit.SECONDS).body(), StandardCharsets.UTF_8));
                }
            } finally {
                releasePeer.countDown();
                stallTask.get(3, TimeUnit.SECONDS);
            }
        }
    }

    private static HttpResponse<byte[]> get(ServerConnection connection) throws IOException, InterruptedException {
        return connection.send("GET", "/health", null, Duration.ofSeconds(5));
    }

    private static String url(ServerSocket server) {
        return "http://127.0.0.1:" + server.getLocalPort();
    }

    private static ServerSocket listen() throws IOException {
        ServerSocket server = new ServerSocket(0, 5, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(3000);
        return server;
    }

    private static Socket receive(ServerSocket server) throws IOException {
        Socket client = server.accept();
        client.setSoTimeout(3000);
        BufferedReader request = new BufferedReader(new InputStreamReader(client.getInputStream(), StandardCharsets.ISO_8859_1));
        int length = 0;
        String header;
        while ((header = request.readLine()) != null && !header.isEmpty()) {
            if (header.startsWith("Content-Length:")) {
                length = Integer.parseInt(header.substring("Content-Length:".length()).trim());
            }
        }
        assertEquals(length, request.skip(length));
        return client;
    }

    private static void respond(Socket peer, int status, String body) throws IOException {
        String connection = status == 200 ? "keep-alive" : "close";
        String response = "HTTP/1.1 " + status + " Response\r\nConnection: " + connection
                + "\r\nContent-Length: " + body.length() + "\r\n\r\n" + body;
        peer.getOutputStream().write(response.getBytes(StandardCharsets.US_ASCII));
    }
}
