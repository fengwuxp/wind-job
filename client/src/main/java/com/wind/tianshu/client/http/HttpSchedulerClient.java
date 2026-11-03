package com.wind.tianshu.client.http;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.spi.SchedulerClient;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow.Subscription;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Worker HTTP v2 客户端，缺省用于可信内网，不实现凭据、登录或认证会话。
 * 构造时生成本次进程身份，直接使用 workerId 组装 Worker，不依赖 Spring 或调度数据库。
 * 单次网络请求（含消息体）有总超时和 1 MiB 上限；普通响应未知不自动重发写操作，由 Worker 保留原请求重放。
 * 关闭顺序为先停止并等待 Worker，再关闭本客户端。应用和进程字段仅为声明身份，不构成认证。
 *
 * @author wuxp
 * @since 2026-10-30
 */
@NullMarked
public final class HttpSchedulerClient implements SchedulerClient, AutoCloseable {

    private static final int MAX_MESSAGE_BYTES = 1024 * 1024;

    private final URI endpoint;

    private final String application;

    private final long timeoutNanos;

    private final HttpClient dataClient;

    private final HttpClient controlClient;

    private final AtomicBoolean closed = new AtomicBoolean();

    private final String workerId = UUID.randomUUID().toString();

    private final JsonMapper mapper = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES, DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES,
                    DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();

    /**
     * @param endpoint 以 /worker/v2/ 结尾的服务地址，禁止 URI 内携带凭据、查询或片段
     * @param application 可信内网调用方声明的应用范围
     * @param timeout 单次连接和完整响应的正数超时
     */
    public HttpSchedulerClient(URI endpoint, String application, Duration timeout) {
        boolean http = "http".equals(endpoint.getScheme()) || "https".equals(endpoint.getScheme());
        if (!http || endpoint.getHost() == null || endpoint.getUserInfo() != null || endpoint.getRawQuery() != null
                || endpoint.getRawFragment() != null || !endpoint.getPath().equals("/worker/v2/")) {
            throw new IllegalArgumentException("Worker 服务地址不合法");
        }
        if (application.isBlank() || timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("应用和请求超时不合法");
        }
        this.endpoint = endpoint;
        this.application = application;
        this.timeoutNanos = timeout.toNanos();
        // 领取和回报不得占用续租的连接资源；不自动跟随重定向改变调度目的地。
        this.dataClient = newHttpClient(timeout);
        this.controlClient = newHttpClient(timeout);
    }

    /** @return 构造时生成的进程 ID；同一运行时重试保持不变，新的运行时使用新实例 */
    public String workerId() {
        return workerId;
    }

    @Override
    public void declareHandler(String application, String handlerKey, HandlerCapability capability) {
        requireApplication(application);
        ObjectNode request = request().put("handlerKey", handlerKey);
        request.set("capability", capabilityNode(capability));
        confirm(call("declarations", request, true));
    }

    @Override
    public void reportWorkerStatus(WorkerStatus status) {
        requireApplication(status.application());
        requireWorker(status.workerId());
        ObjectNode request = request().put("sequence", status.sequence()).put("phase", status.phase().name())
                .put("capacity", status.capacity()).put("occupiedCapacity", status.occupiedCapacity());
        request.set("handlerCapabilities", capabilitiesNode(status.handlerCapabilities()));
        confirm(call("status", request, false));
    }

    /** HTTP v2 不承接旧任意工作领取；不能隐式变成固定分片。 */
    @Override
    public List<ExecutionAssignment> claim(ClaimWorkRequest request) {
        throw new SchedulerException(SchedulerError.STATE_CONFLICT, "HTTP v2 仅支持固定分片开始许可协议");
    }

    @Override
    public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest claim) {
        requireApplication(claim.application());
        requireWorker(claim.workerId());
        if (!claim.startGated() || !claim.handlerKeys().equals(claim.handlerCapabilities().keySet())) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "HTTP v2 需要完整处理能力和开始许可");
        }
        ObjectNode request = request().put("requestId", claim.requestId()).put("capacity", claim.capacity());
        request.set("handlerCapabilities", capabilitiesNode(claim.handlerCapabilities()));
        JsonNode result = call("claims", request, false);
        try {
            if (!result.isArray() || result.size() > claim.capacity()) {
                throw new IllegalArgumentException("领取响应不合法");
            }
            List<ShardExecutionAssignment> assignments = new ArrayList<>();
            for (JsonNode item : result) {
                normalizeCapability(item.path("handlerCapability"));
                ShardExecutionAssignment assignment = mapper.treeToValue(item, ShardExecutionAssignment.class);
                var context = assignment.context();
                if (context == null || context.jobKey() == null || !application.equals(context.jobKey().application())) {
                    throw new IllegalArgumentException("分片响应应用不符");
                }
                if (context.runId() == null || context.shardRunId() == null || context.attemptId() == null
                        || context.scheduledAt() == null || assignment.parameters() == null) {
                    throw new IllegalArgumentException("分片响应身份或输入缺失");
                }
                if (context.shardCount() < 1 || context.shardIndex() < 0 || context.shardIndex() >= context.shardCount() || context.attemptNumber() < 1) {
                    throw new IllegalArgumentException("分片响应范围越界");
                }
                HandlerCapability expected = claim.handlerCapabilities().get(assignment.handlerKey());
                if (expected == null || !expected.equals(assignment.handlerCapability())) {
                    throw new IllegalArgumentException("响应处理器与请求不符");
                }
                assignments.add(assignment);
            }
            return List.copyOf(assignments);
        } catch (RuntimeException failure) {
            throw unavailable(failure);
        }
    }

    @Override
    public LeaseRenewal startAttempt(String attemptId, String workerId, String startRequestId) {
        requireWorker(workerId);
        return lease(call("starts", request().put("attemptId", attemptId).put("requestId", startRequestId), true));
    }

    @Override
    public void releaseNotStarted(String attemptId, String workerId, String releaseRequestId, String reason) {
        requireWorker(workerId);
        confirm(call("releases", request().put("attemptId", attemptId).put("requestId", releaseRequestId).put("reason", reason), true));
    }

    @Override
    public LeaseRenewal renew(String attemptId, String workerId) {
        requireWorker(workerId);
        return lease(call("renewals", request().put("attemptId", attemptId), true));
    }

    @Override
    public void report(ReportExecutionRequest report) {
        requireWorker(report.workerId());
        ObjectNode request = request().put("attemptId", report.attemptId()).put("outcome", report.outcome().name())
                .put("detail", report.detail()).put("retryable", report.retryable());
        if (report.yieldRequested()) {
            request.put("yieldRequested", true);
        }
        confirm(call("reports", request, false));
    }

    /** 缺省能力沿用旧报文；新能力必须由服务端明确接受，不能静默降级。 */
    private ObjectNode capabilityNode(HandlerCapability capability) {
        ObjectNode value = mapper.valueToTree(capability);
        if (!capability.safeYield()) {
            value.remove("safeYield");
        }
        return value;
    }

    private ObjectNode capabilitiesNode(Map<String, HandlerCapability> capabilities) {
        ObjectNode value = mapper.createObjectNode();
        capabilities.forEach((key, capability) -> value.set(key, capabilityNode(capability)));
        return value;
    }

    /** 仅允许旧能力缺少新增字段；其它必需字段仍由严格反序列化校验。 */
    private static void normalizeCapability(JsonNode value) {
        if (value instanceof ObjectNode capability) {
            if (!capability.has("safeYield")) {
                capability.put("safeYield", false);
            } else if (!capability.required("safeYield").isBoolean()) {
                throw new IllegalArgumentException("让出能力必须为布尔值");
            }
        }
    }

    private JsonNode call(String operation, ObjectNode request, boolean control) {
        long deadline = System.nanoTime() + timeoutNanos;
        HttpClient client = dataClient;
        if (control) {
            client = controlClient;
        }
        WireResponse response = send(client, operation, request, deadline);
        return result(response);
    }

    private WireResponse send(HttpClient client, String operation, ObjectNode body, long deadline) {
        if (closed.get()) {
            throw unavailable(null);
        }
        byte[] bytes = mapper.writeValueAsBytes(body);
        if (bytes.length > MAX_MESSAGE_BYTES) {
            throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "请求超过协议大小上限");
        }
        long requestDeadline = System.nanoTime() + Math.min(timeoutNanos, remaining(deadline));
        HttpRequest.Builder builder = HttpRequest.newBuilder(endpoint.resolve(operation)).timeout(Duration.ofNanos(remaining(requestDeadline)))
                .header("Content-Type", "application/json").header("Accept", "application/json")
                .header("X-Wind-Application", application).header("X-Wind-Worker", workerId)
                .POST(HttpRequest.BodyPublishers.ofByteArray(bytes));
        CompletableFuture<HttpResponse<byte[]>> pending = client.sendAsync(builder.build(), info -> new BoundedBody());
        try {
            HttpResponse<byte[]> response = pending.get(remaining(requestDeadline), TimeUnit.NANOSECONDS);
            String type = response.headers().firstValue("Content-Type").orElse("");
            if (!type.split(";", 2)[0].trim().equalsIgnoreCase("application/json")) {
                throw new IllegalArgumentException("响应类型不合法");
            }
            JsonNode value = mapper.readTree(response.body());
            if (value == null || !value.isObject()) {
                throw new IllegalArgumentException("响应必须为对象");
            }
            JsonNode version = value.path("version");
            if (!version.isIntegralNumber() || !version.canConvertToInt() || version.intValue() != 2) {
                throw new IllegalArgumentException("响应版本不受支持");
            }
            return new WireResponse(response.statusCode(), value);
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw unavailable(interrupted);
        } catch (ExecutionException | TimeoutException | RuntimeException failure) {
            pending.cancel(true);
            throw unavailable(failure);
        }
    }

    private JsonNode result(WireResponse response) {
        if (response.status() == 200 && response.body().has("result") && !response.body().has("error")) {
            return response.body().get("result");
        }
        if (response.status() == 401 || response.status() == 403) {
            throw new SchedulerException(SchedulerError.ACCESS_DENIED, "远程接入身份或权限无效");
        }
        SchedulerError error;
        try {
            error = SchedulerError.valueOf(response.body().required("error").stringValue());
        } catch (RuntimeException malformed) {
            throw unavailable(malformed);
        }
        if (response.status() >= 500) {
            throw unavailable(null);
        }
        if (response.status() < 400) {
            throw unavailable(null);
        }
        throw new SchedulerException(error, "远程请求被拒绝：" + error);
    }

    private LeaseRenewal lease(JsonNode value) {
        try {
            if (!value.isObject()) {
                throw new IllegalArgumentException("续租响应必须为对象");
            }
            return mapper.treeToValue(value, LeaseRenewal.class);
        } catch (RuntimeException invalid) {
            throw unavailable(invalid);
        }
    }

    private void confirm(JsonNode value) {
        if (!value.isNull()) {
            throw unavailable(null);
        }
    }

    private long remaining(long deadline) {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0 || closed.get()) {
            throw unavailable(null);
        }
        return remaining;
    }

    private ObjectNode request() {
        return mapper.createObjectNode().put("version", 2);
    }

    private void requireApplication(String value) {
        if (!application.equals(value)) {
            throw new SchedulerException(SchedulerError.ACCESS_DENIED, "请求应用与本地配置不符");
        }
    }

    private void requireWorker(String value) {
        if (!workerId().equals(value)) {
            throw new SchedulerException(SchedulerError.ACCESS_DENIED, "请求进程与本地身份不符");
        }
    }

    private static HttpClient newHttpClient(Duration timeout) {
        return HttpClient.newBuilder().connectTimeout(timeout).followRedirects(HttpClient.Redirect.NEVER)
                .version(HttpClient.Version.HTTP_1_1).build();
    }

    private static SchedulerException unavailable(@Nullable Throwable cause) {
        return new SchedulerException(SchedulerError.UNAVAILABLE, "HTTP 调度响应未确认", cause);
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            dataClient.shutdownNow();
            controlClient.shutdownNow();
        }
    }

    private record WireResponse(int status, JsonNode body) {
    }

    private static final class BoundedBody implements HttpResponse.BodySubscriber<byte[]> {

        private final CompletableFuture<byte[]> result = new CompletableFuture<>();

        private final ByteArrayOutputStream output = new ByteArrayOutputStream();

        private @Nullable Subscription subscription;

        @Override
        public CompletionStage<byte[]> getBody() {
            return result;
        }

        @Override
        public void onSubscribe(Subscription subscription) {
            this.subscription = subscription;
            subscription.request(Long.MAX_VALUE);
        }

        @Override
        public void onNext(List<ByteBuffer> buffers) {
            for (ByteBuffer buffer : buffers) {
                int length = buffer.remaining();
                if (length > MAX_MESSAGE_BYTES - output.size()) {
                    if (subscription != null) {
                        subscription.cancel();
                    }
                    result.completeExceptionally(new IOException("响应超过协议大小上限"));
                    return;
                }
                byte[] bytes = new byte[length];
                buffer.get(bytes);
                output.writeBytes(bytes);
            }
        }

        @Override
        public void onError(Throwable failure) {
            result.completeExceptionally(failure);
        }

        @Override
        public void onComplete() {
            result.complete(output.toByteArray());
        }
    }
}
