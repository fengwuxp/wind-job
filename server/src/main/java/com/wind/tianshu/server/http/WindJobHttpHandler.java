package com.wind.tianshu.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.WorkerPhase;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.spi.SchedulerClient;
import com.wind.tianshu.spi.WorkerOperations;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Worker HTTP v2 接入适配，缺省不鉴权；宿主提供可信网络边界、监听、超时、并发上限及关闭。
 * 只暴露固定分片的开始许可协议，不提供管理 API 或旧任意工作领取。
 * 消息上限为 1 MiB，单次领取至多 128 片，并受执行批次字节预算限制；失败响应仅含稳定错误码。
 *
 * @author wuxp
 * @since 2026-10-30
 */
@NullMarked
public final class WindJobHttpHandler implements HttpHandler {

    private static final int MAX_MESSAGE_BYTES = 1024 * 1024;

    private static final String PREFIX = "/worker/v2/";

    private final WorkerOperations scheduler;

    private final @Nullable WorkerRequestAuthenticator authenticator;

    private final JsonMapper mapper = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();

    /** @param scheduler 已组装的调度用例；所有执行授权仍由其持久存储复核 */
    public WindJobHttpHandler(SchedulerClient scheduler) {
        this(scheduler, null);
    }

    /** 保留已有 Java 构造签名，HTTP 只调用正式分片协议。 */
    public WindJobHttpHandler(SchedulerClient scheduler, @Nullable WorkerRequestAuthenticator authenticator) {
        this((WorkerOperations) scheduler, authenticator);
    }

    /** 使用正式分片协议，不需要配置旧 Java 调用能力。 */
    public WindJobHttpHandler(WorkerOperations scheduler) {
        this(scheduler, null);
    }

    /** @param authenticator 可选的宿主认证能力；null 表示使用可信内网的声明身份，不提供认证保证 */
    public WindJobHttpHandler(WorkerOperations scheduler, @Nullable WorkerRequestAuthenticator authenticator) {
        this.scheduler = scheduler;
        this.authenticator = authenticator;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            try {
                if (!"POST".equals(exchange.getRequestMethod())) {
                    exchange.getResponseHeaders().set("Allow", "POST");
                    throw new HttpFailure(405, SchedulerError.REQUEST_CONFLICT);
                }
                String operation = operation(exchange);
                String application = header(exchange, "X-Wind-Application");
                String workerId = header(exchange, "X-Wind-Worker");
                if (authenticator != null) {
                    authenticator.authenticate(exchange, application);
                }
                String owner = executionOwner(application, workerId);
                JsonNode body = readBody(exchange);
                Object result = dispatch(operation, application, owner, body);
                ObjectNode response = mapper.createObjectNode().put("version", 2);
                response.set("result", mapper.valueToTree(result));
                respond(exchange, 200, response);
            } catch (HttpFailure failure) {
                respondError(exchange, failure.status, failure.error);
            } catch (SchedulerException failure) {
                respondError(exchange, status(failure.getError()), failure.getError());
            } catch (IllegalArgumentException failure) {
                respondError(exchange, 400, SchedulerError.REQUEST_CONFLICT);
            } catch (RuntimeException failure) {
                respondError(exchange, 503, SchedulerError.UNAVAILABLE);
            }
        }
    }

    private @Nullable Object dispatch(String operation, String application, String workerId, JsonNode body) {
        return switch (operation) {
            case "status" -> {
                fields(body, "sequence", "phase", "capacity", "occupiedCapacity", "handlerCapabilities");
                JsonNode sequence = body.required("sequence");
                if (!sequence.isIntegralNumber() || !sequence.canConvertToLong()) {
                    throw new IllegalArgumentException("状态序号不合法");
                }
                scheduler.reportWorkerStatus(new WorkerStatus(application, workerId, sequence.longValue(),
                        WorkerPhase.valueOf(text(body, "phase")), integer(body, "capacity"), integer(body, "occupiedCapacity"),
                        handlerCapabilities(body.required("handlerCapabilities"))));
                yield null;
            }
            case "declarations" -> {
                fields(body, "handlerKey", "capability");
                scheduler.declareHandler(application, text(body, "handlerKey"), capability(body.required("capability")));
                yield null;
            }
            case "claims" -> {
                fields(body, "requestId", "capacity", "handlerCapabilities");
                int capacity = integer(body, "capacity");
                if (capacity < 1 || capacity > 128) {
                    throw new IllegalArgumentException("领取容量不合法");
                }
                Map<String, HandlerCapability> capabilities = handlerCapabilities(body.required("handlerCapabilities"));
                // Store 的批次文本预算最坏六倍转义，加上至多 128 份固定字段仍小于 1 MiB。
                yield scheduler.claimShards(ClaimWorkRequest.withStartPermit(application, workerId, text(body, "requestId"), capabilities, capacity));
            }
            case "starts" -> {
                fields(body, "attemptId", "requestId");
                yield scheduler.startAttempt(text(body, "attemptId"), workerId, text(body, "requestId"));
            }
            case "releases" -> {
                fields(body, "attemptId", "requestId", "reason");
                scheduler.releaseNotStarted(text(body, "attemptId"), workerId, text(body, "requestId"), text(body, "reason"));
                yield null;
            }
            case "renewals" -> {
                fields(body, "attemptId");
                yield scheduler.renew(text(body, "attemptId"), workerId);
            }
            case "reports" -> {
                if (body.has("yieldRequested")) {
                    fields(body, "attemptId", "outcome", "detail", "retryable", "yieldRequested");
                } else {
                    fields(body, "attemptId", "outcome", "detail", "retryable");
                }
                JsonNode retryable = body.required("retryable");
                JsonNode detail = body.required("detail");
                if (!retryable.isBoolean() || (!detail.isNull() && !detail.isString())) {
                    throw new IllegalArgumentException("回报内容不合法");
                }
                String summary = null;
                if (!detail.isNull()) {
                    summary = detail.stringValue();
                }
                scheduler.report(new ReportExecutionRequest(text(body, "attemptId"), workerId,
                        ExecutionOutcome.valueOf(text(body, "outcome")), summary, retryable.booleanValue(), optionalBoolean(body, "yieldRequested")));
                yield null;
            }
            default -> throw new HttpFailure(404, SchedulerError.NOT_FOUND);
        };
    }

    static String executionOwner(String application, String workerId) {
        if (!UUID.fromString(workerId).toString().equals(workerId)) {
            throw new IllegalArgumentException("进程 ID 必须为规范 UUID");
        }
        // 长度前缀避免应用名的分隔符歧义；该键只用于归属比较，不代表认证。
        return application.length() + ":" + application + ":" + workerId;
    }

    private JsonNode readBody(HttpExchange exchange) throws IOException {
        String type = exchange.getRequestHeaders().getFirst("Content-Type");
        if (type == null || !type.split(";", 2)[0].trim().equalsIgnoreCase("application/json")) {
            throw new HttpFailure(415, SchedulerError.REQUEST_CONFLICT);
        }
        byte[] bytes = exchange.getRequestBody().readNBytes(MAX_MESSAGE_BYTES + 1);
        if (bytes.length > MAX_MESSAGE_BYTES) {
            throw new HttpFailure(413, SchedulerError.REQUEST_CONFLICT);
        }
        try {
            JsonNode body = mapper.readTree(bytes);
            if (body == null || !body.isObject()) {
                throw new IllegalArgumentException("请求必须为对象");
            }
            if (integer(body, "version") != 2) {
                throw new HttpFailure(426, SchedulerError.STATE_CONFLICT);
            }
            return body;
        } catch (JacksonException failure) {
            throw new IllegalArgumentException("请求不是有效 JSON", failure);
        }
    }

    private HandlerCapability capability(JsonNode node) {
        Set<String> expected = Set.of("contractId", "maxRecovery");
        if (node.has("safeYield")) {
            expected = Set.of("contractId", "maxRecovery", "safeYield");
        }
        if (!node.isObject() || !Set.copyOf(node.propertyNames()).equals(expected)) {
            throw new IllegalArgumentException("能力字段不合法");
        }
        return new HandlerCapability(text(node, "contractId"), RecoveryMode.valueOf(text(node, "maxRecovery")), optionalBoolean(node, "safeYield"));
    }

    private static boolean optionalBoolean(JsonNode node, String name) {
        if (!node.has(name)) {
            return false;
        }
        JsonNode value = node.required(name);
        if (!value.isBoolean()) {
            throw new IllegalArgumentException("协议布尔值不合法");
        }
        return value.booleanValue();
    }

    private static String operation(HttpExchange exchange) {
        String path = exchange.getRequestURI().getPath();
        if (!path.startsWith(PREFIX) || exchange.getRequestURI().getRawQuery() != null) {
            throw new HttpFailure(404, SchedulerError.NOT_FOUND);
        }
        return path.substring(PREFIX.length());
    }

    private Map<String, HandlerCapability> handlerCapabilities(JsonNode node) {
        if (!node.isObject()) {
            throw new IllegalArgumentException("处理能力必须为对象");
        }
        Map<String, HandlerCapability> values = new HashMap<>();
        for (var entry : node.properties()) {
            if (entry.getKey().isBlank()) {
                throw new IllegalArgumentException("处理器身份不能为空");
            }
            values.put(entry.getKey(), capability(entry.getValue()));
        }
        return values;
    }

    private static void fields(JsonNode body, String... names) {
        Set<String> allowed = new HashSet<>(Set.of(names));
        allowed.add("version");
        if (!allowed.equals(Set.copyOf(body.propertyNames()))) {
            throw new IllegalArgumentException("请求字段缺失或不支持");
        }
    }

    private static String text(JsonNode body, String name) {
        JsonNode value = body.required(name);
        if (!value.isString() || value.stringValue().isBlank()) {
            throw new IllegalArgumentException("身份或协议字段为空");
        }
        return value.stringValue();
    }

    private static int integer(JsonNode body, String name) {
        JsonNode value = body.required(name);
        if (!value.isIntegralNumber() || !value.canConvertToInt()) {
            throw new IllegalArgumentException("协议整数不合法");
        }
        return value.intValue();
    }

    private static String header(HttpExchange exchange, String name) {
        var values = exchange.getRequestHeaders().get(name);
        if (values == null || values.size() != 1 || values.getFirst().isBlank()) {
            throw new HttpFailure(400, SchedulerError.REQUEST_CONFLICT);
        }
        return values.getFirst();
    }

    private static int status(SchedulerError error) {
        return switch (error) {
            case ACCESS_DENIED -> 403;
            case NOT_FOUND -> 404;
            case UNAVAILABLE -> 503;
            case STATE_CONFLICT, REQUEST_CONFLICT, EXECUTION_EXPIRED -> 409;
        };
    }

    private void respondError(HttpExchange exchange, int status, SchedulerError error) throws IOException {
        respond(exchange, status, mapper.createObjectNode().put("version", 2).put("error", error.name()));
    }

    private void respond(HttpExchange exchange, int status, JsonNode response) throws IOException {
        byte[] bytes = mapper.writeValueAsBytes(response);
        if (bytes.length > MAX_MESSAGE_BYTES) {
            bytes = mapper.writeValueAsBytes(mapper.createObjectNode().put("version", 2).put("error", SchedulerError.UNAVAILABLE.name()));
            status = 503;
        }
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private static final class HttpFailure extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private final int status;

        private final SchedulerError error;

        private HttpFailure(int status, SchedulerError error) {
            this.status = status;
            this.error = error;
        }
    }
}
