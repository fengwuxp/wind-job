package com.wind.tianshu.client;

import com.wind.tianshu.core.protocol.WindTransportAuthenticator;
import com.wind.tianshu.core.protocol.WorkerCompleteRequest;
import com.wind.tianshu.core.protocol.WorkerHeartbeatRequest;
import com.wind.tianshu.core.protocol.WorkerHeartbeatResponse;
import com.wind.tianshu.core.protocol.WorkerPollRequest;
import com.wind.tianshu.core.protocol.WorkerPollResponse;
import com.wind.tianshu.core.protocol.WorkerRegisterRequest;
import com.wind.tianshu.core.protocol.WorkerRegisterResponse;
import org.jspecify.annotations.NullMarked;

import java.io.IOException;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Worker 四原语的 HTTP 实现。长轮询的传输超时额外预留网络窗口，围栏拒绝结束本次回报。
 */
@NullMarked
final class HttpWorkerTransport implements WindWorkerTransport {

    private static final String BASE = "/tianshu/worker/v1/";

    private final ServerConnection server;

    HttpWorkerTransport(String serverUrls, WindTransportAuthenticator authenticator) {
        this(serverUrls, authenticator, ServerConnection.DEFAULT_ROTATION);
    }

    HttpWorkerTransport(String serverUrls, WindTransportAuthenticator authenticator, Duration rotation) {
        this.server = new ServerConnection(serverUrls, authenticator, rotation);
    }

    @Override
    public WorkerRegisterResponse register(WorkerRegisterRequest request) throws IOException, InterruptedException {
        return call("register", request, WorkerRegisterResponse.class, ServerConnection.REQUEST_TIMEOUT);
    }

    @Override
    public WorkerPollResponse poll(WorkerPollRequest request) throws IOException, InterruptedException {
        Duration timeout = ServerConnection.REQUEST_TIMEOUT.plusMillis(request.waitMillis());
        return call("poll", request, WorkerPollResponse.class, timeout);
    }

    @Override
    public WorkerHeartbeatResponse heartbeat(WorkerHeartbeatRequest request) throws IOException, InterruptedException {
        return call("heartbeat", request, WorkerHeartbeatResponse.class, ServerConnection.REQUEST_TIMEOUT);
    }

    @Override
    public boolean complete(WorkerCompleteRequest request) throws IOException, InterruptedException {
        HttpResponse<byte[]> response = server.send("POST", BASE + "complete", request, ServerConnection.REQUEST_TIMEOUT);
        return switch (response.statusCode()) {
            case 204 -> true;
            case 409 -> false;
            default -> throw ServerConnection.rejection(response, null, request.attemptId().runId());
        };
    }

    private <T> T call(String path, Object body, Class<T> type, Duration timeout)
            throws IOException, InterruptedException {
        HttpResponse<byte[]> response = server.send("POST", BASE + path, body, timeout);
        if (response.statusCode() != 200) {
            throw ServerConnection.rejection(response, null, null);
        }
        return ServerConnection.JSON.readValue(response.body(), type);
    }

    @Override
    public void close() {
        server.close();
    }
}
