package com.wind.job.client;

import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.core.protocol.WindTransportAuthenticator;
import com.wind.job.core.protocol.enums.ProtocolErrorCode;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 同一 Worker 或管理客户端并发共享的连接池。轮换时允许在途请求正常结束，
 * 通信失败只改变下一次请求的去向，不自动重放结果未知的写操作。
 */
@NullMarked
final class ServerConnection implements AutoCloseable {

    static final JsonMapper JSON = JsonMapper.builder().build();
    static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);
    static final Duration DEFAULT_ROTATION = Duration.ofMinutes(3);

    private final List<URI> servers;
    private final WindTransportAuthenticator authenticator;
    private final long rotationNanos;

    private HttpClient http;
    private long openedAt;
    private int current;
    private boolean closed;

    ServerConnection(String serverUrls, WindTransportAuthenticator authenticator) {
        this(serverUrls, authenticator, DEFAULT_ROTATION);
    }

    ServerConnection(String serverUrls, WindTransportAuthenticator authenticator, Duration rotation) {
        this.servers = Arrays.stream(serverUrls.split(","))
                .map(String::trim)
                .filter(url -> !url.isEmpty())
                .map(URI::create)
                .toList();
        if (servers.isEmpty()) {
            throw new IllegalArgumentException("至少配置一个 Server 地址");
        }
        for (URI server : servers) {
            if (server.getHost() == null || !("http".equals(server.getScheme()) || "https".equals(server.getScheme()))
                    || server.getPort() > 65_535 || server.getPort() == 0) {
                throw new IllegalArgumentException("请使用有效的 HTTP 或 HTTPS 地址");
            }
        }
        if (rotation.isNegative() || rotation.isZero()) {
            throw new IllegalArgumentException("连接轮换周期必须为正");
        }
        this.rotationNanos = rotation.toNanos();
        this.authenticator = authenticator;
        this.http = open();
    }

    /**
     * 在同一把锁下选定副本并提交请求，避免并发轮换提前关闭刚选中的连接池。网络等待在锁外完成。
     *
     * @param method HTTP 方法
     * @param path 应用或 Worker 路径
     * @param body 请求体，空值表示无请求体
     * @param timeout 单次传输超时
     * @return 原始 HTTP 响应
     * @throws IOException 连接已关闭或传输失败
     * @throws InterruptedException 等待响应时线程被中断，取消在途请求
     */
    HttpResponse<byte[]> send(String method, String path, @Nullable Object body, Duration timeout)
            throws IOException, InterruptedException {
        HttpRequest.Builder request = HttpRequest.newBuilder().timeout(timeout);
        Map<String, String> headers = new HashMap<>();
        authenticator.apply(headers);
        headers.forEach(request::header);
        if (body == null) {
            request.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            request.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(body)));
        }
        HttpClient selected;
        CompletableFuture<HttpResponse<byte[]>> exchange;
        synchronized (this) {
            if (closed) {
                throw new IOException("Server 连接已关闭");
            }
            if (System.nanoTime() - openedAt >= rotationNanos) {
                rotate();
            }
            selected = http;
            request.uri(servers.get(current).resolve(path));
            exchange = selected.sendAsync(request.build(), HttpResponse.BodyHandlers.ofByteArray());
        }
        long deadlineMillis = Math.max(1L, timeout.toMillis());
        try {
            HttpResponse<byte[]> response = exchange.get(deadlineMillis, TimeUnit.MILLISECONDS);
            if (response.statusCode() >= 500) {
                failover(selected);
            }
            return response;
        } catch (TimeoutException ex) {
            exchange.cancel(true);
            failover(selected);
            HttpTimeoutException timeoutFailure = new HttpTimeoutException("Server 响应读取超时");
            timeoutFailure.initCause(ex);
            throw timeoutFailure;
        } catch (InterruptedException ex) {
            exchange.cancel(true);
            throw ex;
        } catch (ExecutionException ex) {
            failover(selected);
            throw new IOException("Server 通信失败", ex.getCause());
        }
    }

    private HttpClient open() {
        openedAt = System.nanoTime();
        return HttpClient.newBuilder().connectTimeout(REQUEST_TIMEOUT).build();
    }

    /**
     * 在连接锁内发布新客户端。旧池只停止接受请求，由 JDK 在已提交请求完成后异步释放。
     */
    private void rotate() {
        HttpClient previous = http;
        http = open();
        previous.shutdown();
    }

    /**
     * 并发失败只切一次，旧长轮询迟到的失败不能再轮换当前连接池。
     *
     * @param failed 实际发送请求的客户端
     */
    private synchronized void failover(HttpClient failed) {
        if (!closed && http == failed) {
            current = (current + 1) % servers.size();
            rotate();
        }
    }

    /**
     * 从错误信封取出协议码。网关可能返回纯文本或 HTML，此时仍保留实际状态和重试边界。
     *
     * @param response 非成功响应
     * @param jobCode 管理请求关联的作业编码
     * @param runId 管理请求关联的运行标识
     * @return 含传输状态和协议分类的异常
     */
    static WindProtocolException rejection(HttpResponse<byte[]> response, @Nullable String jobCode, @Nullable String runId) {
        int status = response.statusCode();
        String message = "请求失败，HTTP " + status;
        ProtocolErrorCode code;
        try {
            JsonNode envelope = JSON.readTree(response.body());
            message = envelope.path("errorMessage").asString(message);
            code = ProtocolErrorCode.valueOf(envelope.path("errorCode").asString(""));
        } catch (JacksonException | IllegalArgumentException ex) {
            code = switch (status) {
                case 400 -> ProtocolErrorCode.INVALID_ARGUMENT;
                case 401 -> ProtocolErrorCode.UNAUTHORIZED;
                case 404 -> ProtocolErrorCode.NOT_FOUND;
                case 405 -> ProtocolErrorCode.METHOD_NOT_ALLOWED;
                case 409 -> ProtocolErrorCode.CONFLICT;
                case 413 -> ProtocolErrorCode.PAYLOAD_TOO_LARGE;
                case 500 -> ProtocolErrorCode.INTERNAL_ERROR;
                default -> ProtocolErrorCode.UNAVAILABLE;
            };
        }
        return new WindProtocolException(code, status, message, jobCode, runId);
    }

    @Override
    public synchronized void close() {
        closed = true;
        http.shutdownNow();
    }
}
