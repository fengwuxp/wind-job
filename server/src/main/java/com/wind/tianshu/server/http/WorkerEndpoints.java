package com.wind.tianshu.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.wind.tianshu.protocol.CompleteRequest;
import com.wind.tianshu.protocol.HeartbeatRequest;
import com.wind.tianshu.protocol.PollRequest;
import com.wind.tianshu.protocol.PollResponse;
import com.wind.tianshu.protocol.WorkerApi;
import com.wind.tianshu.server.service.WorkerService;
import org.jspecify.annotations.NullMarked;

/**
 * Worker 协议的 HTTP 入口，路径见 {@link WorkerApi}。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
final class WorkerEndpoints implements HttpHandler {

    private final WorkerService workers;

    private final HttpJson json;

    WorkerEndpoints(WorkerService workers, HttpJson json) {
        this.workers = workers;
        this.json = json;
    }

    @Override
    public void handle(HttpExchange exchange) {
        json.handle(exchange, () -> {
            if (!"POST".equals(exchange.getRequestMethod())) {
                json.empty(exchange, 405);
                return;
            }
            switch (exchange.getRequestURI().getPath()) {
                case WorkerApi.POLL -> {
                    PollRequest request = json.read(exchange, PollRequest.class);
                    json.write(exchange, 200, new PollResponse(workers.poll(request)));
                }
                case WorkerApi.HEARTBEAT -> {
                    HeartbeatRequest request = json.read(exchange, HeartbeatRequest.class);
                    json.write(exchange, 200, workers.heartbeat(request));
                }
                case WorkerApi.COMPLETE -> {
                    CompleteRequest request = json.read(exchange, CompleteRequest.class);
                    json.empty(exchange, workers.complete(request) ? 204 : 409);
                }
                default -> json.empty(exchange, 404);
            }
        });
    }
}
