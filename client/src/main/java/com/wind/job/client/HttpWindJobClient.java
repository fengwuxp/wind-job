package com.wind.job.client;

import com.wind.job.core.client.WindJobClient;
import com.wind.job.core.client.WindJobRunView;
import com.wind.job.core.client.WindJobView;
import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.enums.RerunScope;
import com.wind.job.core.exception.WindJobException;
import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.core.protocol.WindTransportAuthenticator;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.MissingNode;

import java.io.IOException;
import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * 基于 JDK {@link java.net.http.HttpClient}（零 Netty 依赖）的线程安全任务管理客户端实现。
 *
 * <p>职责与容错边界：
 * <ul>
 *   <li>严格限定在构造绑定的单一命名空间与应用（{@code namespace + appCode}）作用域内访问管理契约；</li>
 *   <li>每次写操作仅发送单次同步请求，网络超时或连接中断绝不自动重放写请求，防止产生非预期的重复触发或重跑；调用方如需重试应显式传入稳定 {@code requestId}；</li>
 *   <li>内置多 Server 副本故障切换与默认 3 分钟 HTTP 连接池平滑轮换，适配 Kubernetes Service 四层长连接负载均衡；实例不再使用时由调用方或容器调用 {@link #close()} 释放连接。</li>
 * </ul>
 */
@NullMarked
public final class HttpWindJobClient implements WindJobClient, AutoCloseable {

    private final ServerConnection server;
    private final String namespace;
    private final String basePath;

    /**
     * 使用默认命名空间（{@code default}）与内网默认鉴权策略。
     *
     * @param serverUrls 逗号分隔的服务地址
     * @param appCode    应用编码
     */
    public HttpWindJobClient(String serverUrls, String appCode) {
        this(serverUrls, ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, WindTransportAuthenticator.noop(),
                ServerConnection.DEFAULT_ROTATION);
    }

    /**
     * 绑定指定命名空间与应用，使用内网默认鉴权策略。
     *
     * @param serverUrls 逗号分隔的服务地址
     * @param namespace  命名空间标识
     * @param appCode    应用编码
     */
    public HttpWindJobClient(String serverUrls, String namespace, String appCode) {
        this(serverUrls, namespace, appCode, WindTransportAuthenticator.noop(), ServerConnection.DEFAULT_ROTATION);
    }

    /**
     * 使用默认命名空间（{@code default}）绑定应用并为每次请求单独写入凭证。
     *
     * @param serverUrls    逗号分隔的服务地址
     * @param appCode       应用编码，最多 256 字符
     * @param authenticator 并发安全的凭证提供方
     */
    public HttpWindJobClient(String serverUrls, String appCode, WindTransportAuthenticator authenticator) {
        this(serverUrls, ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, authenticator,
                ServerConnection.DEFAULT_ROTATION);
    }

    /**
     * 绑定命名空间与应用并为每次请求单独写入凭证。
     *
     * @param serverUrls    逗号分隔的服务地址
     * @param namespace     命名空间标识
     * @param appCode       应用编码，最多 256 字符
     * @param authenticator 并发安全的凭证提供方
     */
    public HttpWindJobClient(String serverUrls, String namespace, String appCode,
                             WindTransportAuthenticator authenticator) {
        this(serverUrls, namespace, appCode, authenticator, ServerConnection.DEFAULT_ROTATION);
    }

    /**
     * 使用默认命名空间（{@code default}）并按指定周期轮换管理请求的连接池。
     *
     * @param serverUrls       逗号分隔的服务地址
     * @param appCode          应用编码，最多 256 字符
     * @param authenticator    并发安全的凭证提供方
     * @param rotationInterval 连接池轮换周期
     */
    public HttpWindJobClient(String serverUrls, String appCode, WindTransportAuthenticator authenticator,
                             Duration rotationInterval) {
        this(serverUrls, ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, authenticator, rotationInterval);
    }

    /**
     * 绑定命名空间与应用并按指定周期轮换管理请求的连接池，在途请求仍使用原连接完成。
     *
     * @param serverUrls       逗号分隔的服务地址
     * @param namespace        命名空间标识，1..64 个 {@code [A-Za-z0-9._-]} 字符
     * @param appCode          应用编码，最多 256 字符
     * @param authenticator    并发安全的凭证提供方
     * @param rotationInterval 连接池轮换周期
     * @throws IllegalArgumentException 服务地址、命名空间、应用编码无效或轮换周期非正
     */
    public HttpWindJobClient(String serverUrls, String namespace, String appCode,
                             WindTransportAuthenticator authenticator, Duration rotationInterval) {
        this.namespace = ProtocolPreconditions.requireNamespace(namespace);
        String encodedApp = segment(appCode);
        this.basePath = ProtocolPreconditions.DEFAULT_NAMESPACE.equals(this.namespace)
                ? "/wind-job/api/v1/apps/" + encodedApp
                : "/wind-job/api/v1/namespaces/" + segment(this.namespace) + "/apps/" + encodedApp;
        this.server = new ServerConnection(serverUrls, authenticator, rotationInterval);
    }

    /**
     * 获取当前管理客户端绑定的命名空间标识。
     *
     * @return 命名空间标识
     */
    public String getNamespace() {
        return namespace;
    }

    @Override
    public WindJobView saveJob(WindJobDefinition definition, boolean overwrite) {
        JsonNode data = call("POST", "/jobs?overwrite=" + overwrite, definition, definition.jobCode(), null);
        return decode(data, WindJobView.class, definition.jobCode(), null);
    }

    @Override
    public void enableJob(String jobCode) {
        call("POST", "/jobs/" + segment(jobCode) + "/enable", null, jobCode, null);
    }

    @Override
    public void disableJob(String jobCode) {
        call("POST", "/jobs/" + segment(jobCode) + "/disable", null, jobCode, null);
    }

    @Override
    public void deleteJob(String jobCode) {
        call("DELETE", "/jobs/" + segment(jobCode), null, jobCode, null);
    }

    @Override
    public String triggerJob(String jobCode, Map<String, Object> parameters, @Nullable Duration delay,
                             @Nullable String requestId) {
        if (requestId != null && (requestId.isBlank() || requestId.codePointCount(0, requestId.length()) > 256)) {
            throw new IllegalArgumentException("requestId 不能为空白或超过 256 字符");
        }
        if (delay != null && delay.isNegative()) {
            throw new IllegalArgumentException("delay 不能为负数");
        }
        Map<String, Object> body = new LinkedHashMap<>();
        if (!parameters.isEmpty()) {
            body.put("parameters", Map.copyOf(parameters));
        }
        if (delay != null) {
            body.put("delay", delay);
        }
        if (requestId != null) {
            body.put("requestId", requestId);
        }
        String path = "/jobs/" + segment(jobCode) + "/trigger";
        return call("POST", path, body.isEmpty() ? null : body, jobCode, null).asString();
    }

    @Override
    public void cancelRun(String runId, @Nullable String reason) {
        Object body = reason == null ? null : Map.of("reason", reason);
        call("POST", "/runs/" + segment(runId) + "/cancel", body, null, runId);
    }

    @Override
    public String rerun(String runId, RerunScope scope, @Nullable String requestId) {
        Map<String, Object> body = requestId == null
                ? Map.of("scope", scope)
                : Map.of("scope", scope, "requestId", requestId);
        return call("POST", "/runs/" + segment(runId) + "/rerun", body, null, runId).asString();
    }

    @Override
    public Optional<WindJobView> findJob(String jobCode) {
        JsonNode data = call("GET", "/jobs/" + segment(jobCode), null, jobCode, null);
        if (data.isMissingNode()) {
            return Optional.empty();
        }
        return Optional.of(decode(data, WindJobView.class, jobCode, null));
    }

    @Override
    public Optional<WindJobRunView> findRun(String runId) {
        JsonNode data = call("GET", "/runs/" + segment(runId), null, null, runId);
        if (data.isMissingNode()) {
            return Optional.empty();
        }
        return Optional.of(decode(data, WindJobRunView.class, null, runId));
    }

    private JsonNode call(String method, String path, @Nullable Object body,
                          @Nullable String jobCode, @Nullable String runId) {
        try {
            HttpResponse<byte[]> response = server.send(method, basePath + path, body, ServerConnection.REQUEST_TIMEOUT);
            if (response.statusCode() == 404 && "GET".equals(method)) {
                return MissingNode.getInstance();
            }
            if (response.statusCode() >= 400) {
                throw ServerConnection.rejection(response, jobCode, runId);
            }
            JsonNode envelope = ServerConnection.JSON.readTree(response.body());
            if (!envelope.path("success").asBoolean(false)) {
                throw ServerConnection.rejection(response, jobCode, runId);
            }
            return envelope.path("data");
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new WindJobException("管理请求被中断", ex, "INTERRUPTED", jobCode, runId);
        } catch (IOException | JacksonException ex) {
            throw new WindJobException("管理请求未获有效响应", ex, "TRANSPORT_ERROR", jobCode, runId);
        }
    }

    private static <T> T decode(JsonNode data, Class<T> type, @Nullable String jobCode, @Nullable String runId) {
        try {
            return ServerConnection.JSON.treeToValue(data, type);
        } catch (JacksonException ex) {
            throw new WindJobException("无法解析管理响应", ex, "INVALID_RESPONSE", jobCode, runId);
        }
    }

    private static String segment(String value) {
        if (value.isBlank() || value.codePointCount(0, value.length()) > 256) {
            throw new IllegalArgumentException("资源标识不能为空白或超过 256 字符");
        }
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    @Override
    public void close() {
        server.close();
    }
}
