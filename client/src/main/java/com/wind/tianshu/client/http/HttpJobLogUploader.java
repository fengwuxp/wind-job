package com.wind.tianshu.client.http;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 执行日志专用 HTTP 连接，独立于领取、续租和执行回报。
 *
 * @author wuxp
 * @since 2026-11-07
 */
public final class HttpJobLogUploader implements AutoCloseable {

    private final URI serverRoot;
    private final String application;
    private final String workerId;
    private final Duration timeout;
    private final HttpClient client;
    private final JsonMapper mapper = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();

    /**
     * @param serverRoot 根服务地址，不含凭据、查询、片段或 Worker 路径
     * @param application 声明应用范围，不构成认证
     * @param workerId 原 Worker 的规范 UUID，上传重试不能更换
     * @param timeout 覆盖完整响应的正数超时
     */
    public HttpJobLogUploader(URI serverRoot, String application, String workerId, Duration timeout) {
        if (!("http".equals(serverRoot.getScheme()) || "https".equals(serverRoot.getScheme()))
                || serverRoot.getHost() == null || serverRoot.getUserInfo() != null || serverRoot.getRawQuery() != null
                || serverRoot.getRawFragment() != null || !(serverRoot.getPath().isEmpty() || serverRoot.getPath().equals("/"))
                || application.isBlank() || !UUID.fromString(workerId).toString().equals(workerId)
                || timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("日志上传地址、应用、Worker 或超时不合法");
        }
        timeout.toNanos();
        this.serverRoot = serverRoot;
        this.application = application;
        this.workerId = workerId;
        this.timeout = timeout;
        this.client = HttpClient.newBuilder().connectTimeout(timeout).followRedirects(HttpClient.Redirect.NEVER)
                .version(HttpClient.Version.HTTP_1_1).build();
    }

    /**
     * 上传已冻结正文；200 必须匹配原批次回执，4xx 返回明确拒绝，未知结果抛 UNAVAILABLE。
     *
     * @param attemptId 原执行尝试
     * @param batchSequence 连续批号，从一开始
     * @param frozenBody 已脱敏且固定的 JSON 字节，同一批重试必须复用
     * @return HTTP 200 或明确的 4xx 拒绝
     */
    public int upload(String attemptId, long batchSequence, byte[] frozenBody) {
        if (attemptId.isBlank() || batchSequence < 1 || frozenBody.length > 65536) {
            throw new IllegalArgumentException("日志批次身份或正文大小不合法");
        }
        String segment = URLEncoder.encode(attemptId, StandardCharsets.UTF_8).replace("+", "%20");
        HttpRequest request = HttpRequest.newBuilder(serverRoot.resolve("/logs/v1/attempts/" + segment + "/batches/" + batchSequence))
                .timeout(timeout).header("Content-Type", "application/json").header("Accept", "application/json")
                .header("X-Wind-Application", application).header("X-Wind-Worker", workerId)
                .PUT(HttpRequest.BodyPublishers.ofByteArray(frozenBody)).build();
        CompletableFuture<HttpResponse<byte[]>> pending = null;
        long startedAt = System.nanoTime();
        try {
            pending = client.sendAsync(request, info -> new HttpSchedulerClient.BoundedBody());
            long remaining = Math.max(0, timeout.toNanos() - (System.nanoTime() - startedAt));
            HttpResponse<byte[]> response = pending.get(remaining, TimeUnit.NANOSECONDS);
            int status = response.statusCode();
            if (status >= 400 && status < 500) {
                return status;
            }
            String type = response.headers().firstValue("Content-Type").orElse("").split(";", 2)[0].trim();
            if (status != 200 || !type.equalsIgnoreCase("application/json")) {
                throw new IllegalArgumentException("日志回执状态或类型未确认");
            }
            JsonNode body = mapper.readTree(response.body());
            if (body == null || !body.path("version").isIntegralNumber() || !body.path("version").canConvertToInt()
                    || body.path("version").asInt(-1) != 1 || body.has("error")
                    || !body.path("result").path("attemptId").asString().equals(attemptId)
                    || !body.path("result").path("batchSequence").isIntegralNumber()
                    || !body.path("result").path("batchSequence").canConvertToLong()
                    || body.path("result").path("batchSequence").asLong(-1) != batchSequence) {
                throw new IllegalArgumentException("日志回执与原批次不符");
            }
            return 200;
        } catch (InterruptedException interrupted) {
            if (pending != null) {
                pending.cancel(true);
            }
            Thread.currentThread().interrupt();
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "日志上传结果未确认", interrupted);
        } catch (ExecutionException | TimeoutException | RuntimeException failure) {
            if (pending != null) {
                pending.cancel(true);
            }
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "日志上传结果未确认", failure);
        }
    }

    @Override
    public void close() {
        client.shutdownNow();
    }

    /**
     * 等待本上传器的 HTTP 操作及连接资源真实退出；关闭请求本身不能证明退出。
     *
     * @param timeout 本次等待的剩余预算，零表示立即查询
     * @return 客户端是否已经终止；超时返回 false，调用方不能提前宣告资源关闭完成
     * @throws InterruptedException 等待线程被中断，调用方决定是否继续等待
     */
    public boolean awaitTermination(Duration timeout) throws InterruptedException {
        return client.awaitTermination(timeout);
    }
}
