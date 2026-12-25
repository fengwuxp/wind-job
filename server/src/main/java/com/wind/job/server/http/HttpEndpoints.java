package com.wind.job.server.http;

import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.core.protocol.WindTransportAuthenticator;
import com.wind.job.core.protocol.WorkerPollResponse;
import com.wind.job.core.protocol.enums.ProtocolErrorCode;
import com.wind.job.server.ServerOptions;
import com.wind.job.server.clock.WindAuthoritativeClock;
import com.wind.job.server.observability.ServerMetrics;
import com.wind.job.server.service.Scheduler;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.IntSupplier;

/**
 * 在请求虚拟线程中进行鉴权、路由和业务调用。挂起的领取只保留写回句柄，不持有请求缓冲区。
 */
@NullMarked
final class HttpEndpoints {

    private static final String PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8";
    private static final int HEALTH_QUERY_TIMEOUT_SECONDS = 2;

    private final WorkerEndpoints worker;
    private final ManagementEndpoints management;
    private final ConsoleSessionManager sessions;
    private final Scheduler scheduler;
    private final DataSource dataSource;
    private final JdbcOperations jdbc;
    private final HttpJson json;
    private final WindTransportAuthenticator authenticator;
    private final WindTransportAuthenticator metricsAuthenticator;
    private final @Nullable String allowedOrigin;
    private final IntSupplier inflightRequests;

    HttpEndpoints(ServerOptions options, Scheduler scheduler, HttpJson json,
                  WindTransportAuthenticator authenticator, WindTransportAuthenticator metricsAuthenticator,
                  DataSource dataSource, @Nullable String allowedOrigin, IntSupplier inflightRequests) {
        this(options, scheduler, json, authenticator, metricsAuthenticator, dataSource, allowedOrigin,
                inflightRequests, Instant::now);
    }

    HttpEndpoints(ServerOptions options, Scheduler scheduler, HttpJson json,
                  WindTransportAuthenticator authenticator, WindTransportAuthenticator metricsAuthenticator,
                  DataSource dataSource, @Nullable String allowedOrigin, IntSupplier inflightRequests,
                  WindAuthoritativeClock sessionClock) {
        this.scheduler = scheduler;
        this.dataSource = dataSource;
        this.json = json;
        this.authenticator = authenticator;
        this.metricsAuthenticator = metricsAuthenticator;
        this.allowedOrigin = allowedOrigin;
        this.inflightRequests = inflightRequests;
        JdbcTemplate healthTemplate = new JdbcTemplate(dataSource);
        healthTemplate.setQueryTimeout(HEALTH_QUERY_TIMEOUT_SECONDS);
        this.jdbc = healthTemplate;
        this.worker = new WorkerEndpoints(scheduler, json);
        this.management = new ManagementEndpoints(scheduler.governance(), json);
        this.sessions = new ConsoleSessionManager(options, authenticator, sessionClock);
    }

    /**
     * 请求获得唯一写回句柄。异步领取只绑定完成回调，其他操作直接交付响应。
     *
     * @param request 聚合后的请求
     * @param reply   写回完成或连接断开时结清
     */
    void handle(FullHttpRequest request, ChannelPromise reply) {
        FullHttpResponse response;
        try {
            if (!request.decoderResult().isSuccess()) {
                throw new WindProtocolException(ProtocolErrorCode.INVALID_ARGUMENT, "HTTP 请求格式无效");
            }
            URI uri = URI.create(request.uri());
            String path = uri.getRawPath();
            if ("/health".equals(path)) {
                response = health();
            } else if ("/metrics".equals(path)) {
                response = metrics(request);
            } else if (request.uri().startsWith(ManagementEndpoints.PREFIX)) {
                response = manage(request, uri);
            } else if (request.uri().startsWith(WorkerEndpoints.PREFIX)) {
                authenticate(request, authenticator);
                if (!HttpMethod.POST.equals(request.method())) {
                    throw new WindProtocolException(ProtocolErrorCode.METHOD_NOT_ALLOWED, "Worker 只支持 POST");
                }
                if (WorkerEndpoints.POLL.equals(path)) {
                    bindPoll(worker.poll(request), reply, HttpUtil.isKeepAlive(request));
                    return;
                }
                Object data = worker.route(request, path);
                if (data == null) {
                    response = noContent();
                } else {
                    response = json.write(HttpResponseStatus.OK, data);
                }
            } else {
                response = json.error(ProtocolErrorCode.NOT_FOUND, "请求的接口不存在");
            }
        } catch (RuntimeException failure) {
            response = json.error(failure);
        }
        applyCors(request, response);
        send(reply, response, request.decoderResult().isSuccess() && HttpUtil.isKeepAlive(request));
    }

    /**
     * 断连取消原始等待项，每次完成都移除断连监听，避免长连接积累已经结束的轮询。
     *
     * @param poll      本次领取句柄
     * @param reply     对应连接的写回承诺
     * @param keepAlive 写回完成后是否允许复用连接
     */
    private void bindPoll(CompletableFuture<WorkerPollResponse> poll, ChannelPromise reply, boolean keepAlive) {
        ChannelFutureListener disconnect = ignored -> poll.cancel(false);
        reply.channel().closeFuture().addListener(disconnect);
        poll.whenComplete((result, failure) -> {
            reply.channel().closeFuture().removeListener(disconnect);
            if (poll.isCancelled()) {
                reply.cancel(false);
                return;
            }
            FullHttpResponse response;
            try {
                if (failure == null) {
                    response = json.write(HttpResponseStatus.OK, result);
                } else {
                    response = json.error(failure);
                }
            } catch (RuntimeException encodingFailure) {
                response = json.error(encodingFailure);
            }
            send(reply, response, keepAlive);
        });
    }

    private FullHttpResponse health() {
        try {
            jdbc.queryForObject("SELECT 1", Integer.class);
            return json.write(HttpResponseStatus.OK, Map.of("status", "UP"));
        } catch (DataAccessException unavailable) {
            return json.write(HttpResponseStatus.SERVICE_UNAVAILABLE, Map.of("status", "DOWN"));
        }
    }

    private FullHttpResponse metrics(FullHttpRequest request) {
        authenticate(request, metricsAuthenticator);
        if (!HttpMethod.GET.equals(request.method())) {
            throw new WindProtocolException(ProtocolErrorCode.METHOD_NOT_ALLOWED, "指标端点只支持 GET");
        }
        String text = scheduler.metrics().renderPrometheus(dataSource, scheduler.broker().pendingCount(),
                inflightRequests.getAsInt());
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK,
                Unpooled.wrappedBuffer(bytes));
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE);
        response.headers().set(HttpHeaderNames.CACHE_CONTROL, "no-store");
        response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, bytes.length);
        return response;
    }

    private FullHttpResponse manage(FullHttpRequest request, URI uri) {
        if (HttpMethod.OPTIONS.equals(request.method()) && originAllowed(request)) {
            return noContent();
        }
        String rawPath = uri.getRawPath();
        Map<String, String> headers = collectHeaders(request);
        if (ConsoleSessionManager.SESSION_PATH.equals(rawPath)) {
            if (!HttpMethod.GET.equals(request.method())) {
                throw new WindProtocolException(ProtocolErrorCode.METHOD_NOT_ALLOWED, "会话探测端点只支持 GET");
            }
            return okEnvelope(sessions.inspect(request, headers));
        }
        if (ConsoleSessionManager.LOGIN_PATH.equals(rawPath)) {
            if (!HttpMethod.POST.equals(request.method())) {
                throw new WindProtocolException(ProtocolErrorCode.METHOD_NOT_ALLOWED, "会话登录端点只支持 POST");
            }
            ConsoleSessionManager.LoginRequest credentials = json.read(request, ConsoleSessionManager.LoginRequest.class);
            try {
                return okEnvelope(sessions.login(credentials));
            } catch (WindProtocolException unauthorized) {
                if (unauthorized.getProtocolErrorCode() == ProtocolErrorCode.UNAUTHORIZED) {
                    scheduler.metrics().recordHttpRejected(ServerMetrics.RejectReason.UNAUTHORIZED);
                }
                throw unauthorized;
            }
        }
        String verifiedOperator;
        try {
            verifiedOperator = sessions.authenticateManagement(headers);
        } catch (WindProtocolException unauthorized) {
            scheduler.metrics().recordHttpRejected(ServerMetrics.RejectReason.UNAUTHORIZED);
            throw unauthorized;
        }
        Object data = management.route(request, ManagementRequest.parse(request, uri, verifiedOperator));
        return okEnvelope(data);
    }

    private FullHttpResponse okEnvelope(@Nullable Object data) {
        String traceId = UUID.randomUUID().toString().replace("-", "");
        return json.write(HttpResponseStatus.OK, new ApiResponse<>(true, data, null, null, traceId));
    }

    private void authenticate(HttpRequest request, WindTransportAuthenticator guard) {
        if (!guard.verify(collectHeaders(request))) {
            scheduler.metrics().recordHttpRejected(ServerMetrics.RejectReason.UNAUTHORIZED);
            throw new WindProtocolException(ProtocolErrorCode.UNAUTHORIZED, "传输凭证无效");
        }
    }

    private static Map<String, String> collectHeaders(HttpRequest request) {
        Map<String, String> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        request.headers().iteratorAsString().forEachRemaining(entry ->
                headers.merge(entry.getKey(), entry.getValue(), (left, right) -> left + "," + right));
        return headers;
    }

    private boolean originAllowed(HttpRequest request) {
        return allowedOrigin != null && !allowedOrigin.isBlank()
                && allowedOrigin.equals(request.headers().get(HttpHeaderNames.ORIGIN));
    }

    /**
     * 管理接口的响应和传输层提前拒绝的请求都应向已配置来源返回跨域头。
     *
     * @param request  原始请求头
     * @param response 待写回的响应
     */
    void applyCors(HttpRequest request, FullHttpResponse response) {
        if (request.uri().startsWith(ManagementEndpoints.PREFIX)) {
            response.headers().set(HttpHeaderNames.VARY, "Origin");
            if (originAllowed(request)) {
                response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, allowedOrigin);
                response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_METHODS, "GET, POST, PUT, DELETE, OPTIONS");
                response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_HEADERS, "Content-Type, X-Operator, Authorization");
            }
        }
    }

    private static FullHttpResponse noContent() {
        return new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.NO_CONTENT, Unpooled.EMPTY_BUFFER);
    }

    /**
     * 异步交给连接所属的事件循环写回，短连接仅在写回结束后关闭。
     *
     * @param reply     本次请求的写回句柄
     * @param response  转交给 Netty 释放的响应
     * @param keepAlive 是否允许复用连接
     */
    static void send(ChannelPromise reply, FullHttpResponse response, boolean keepAlive) {
        HttpUtil.setKeepAlive(response, keepAlive);
        if (!keepAlive) {
            reply.addListener(ChannelFutureListener.CLOSE);
        }
        reply.channel().writeAndFlush(response, reply);
    }
}
