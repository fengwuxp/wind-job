package com.wind.job.server.http;

import com.wind.job.core.enums.JobRunStatus;
import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.core.protocol.enums.ProtocolErrorCode;
import io.netty.handler.codec.http.HttpRequest;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 一次管理请求的路由与条件。路径按段解码，编码过的斜杠与加号始终属于原标识。
 */
@NullMarked
record ManagementRequest(String method, List<String> path, Map<String, String> query, String operator) {

    static ManagementRequest parse(HttpRequest exchange, URI uri) {
        return parse(exchange, uri, null);
    }

    /**
     * 独立解码每个路径段，防止标识中的斜杠被当作子资源；已登录控制台会话票据的 {@code authenticatedOperator} 优先于请求头。
     *
     * @param exchange              管理请求头和方法
     * @param uri                   未经解码的请求地址
     * @param authenticatedOperator 会话票据已认证的操作人，非会话票据放行时为空
     * @return 管理路由参数
     */
    static ManagementRequest parse(HttpRequest exchange, URI uri, @Nullable String authenticatedOperator) {
        String raw = uri.getRawPath();
        if (!raw.startsWith(ManagementEndpoints.PREFIX)) {
            throw missing();
        }
        String[] parts = raw.substring(ManagementEndpoints.PREFIX.length()).split("/", -1);
        List<String> path = Arrays.stream(parts)
                .map(part -> URLDecoder.decode(part.replace("+", "%2B"), StandardCharsets.UTF_8))
                .toList();
        if (path.stream().anyMatch(String::isBlank)) {
            throw new IllegalArgumentException("路径段不能为空");
        }
        String operator = authenticatedOperator != null
                ? authenticatedOperator
                : resolveHeaderOperator(exchange, "client");
        return new ManagementRequest(exchange.method().name(), path, parameters(uri.getRawQuery()), operator);
    }

    static String resolveHeaderOperator(HttpRequest exchange, String fallback) {
        String declared = exchange.headers().get("X-Operator");
        if (declared != null && !declared.isBlank()) {
            return validateHeaderOperator(declared, "X-Operator");
        }
        String ssoUser = exchange.headers().get("X-Forwarded-User");
        if (ssoUser != null && !ssoUser.isBlank()) {
            return validateHeaderOperator(ssoUser, "X-Forwarded-User");
        }
        return fallback;
    }

    private static String validateHeaderOperator(String raw, String headerName) {
        String trimmed = raw.trim();
        if (trimmed.codePointCount(0, trimmed.length()) > 256
                || trimmed.chars().anyMatch(ch -> ch < 0x20 || ch == 0x7f)) {
            throw new IllegalArgumentException(headerName + " 不能包含控制字符或超过 256 字符");
        }
        return trimmed;
    }

    static WindProtocolException missing() {
        return new WindProtocolException(ProtocolErrorCode.NOT_FOUND, "管理接口不存在");
    }

    void requireMethod(String expected) {
        if (!method.equals(expected)) {
            throw new WindProtocolException(ProtocolErrorCode.METHOD_NOT_ALLOWED, "不支持此请求方法");
        }
    }

    int page() {
        int value = Integer.parseInt(query.getOrDefault("page", "1"));
        if (value < 1) {
            throw new IllegalArgumentException("页号从 1 开始");
        }
        return value;
    }

    int size() {
        int value = Integer.parseInt(query.getOrDefault("size", "20"));
        if (value < 1 || value > 200) {
            throw new IllegalArgumentException("每页条数需在 1 到 200 之间");
        }
        return value;
    }

    @Nullable String keyword() {
        String value = query.get("keyword");
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    @Nullable Boolean enabledFilter() {
        String value = query.get("enabled");
        if (value == null) {
            return null;
        }
        return switch (value) {
            case "true" -> Boolean.TRUE;
            case "false" -> Boolean.FALSE;
            default -> throw new IllegalArgumentException("enabled 必须为 true 或 false");
        };
    }

    @Nullable String triggerTypeFilter() {
        String value = query.get("triggerType");
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("triggerType 不能为空白");
        }
        return trimmed;
    }

    /**
     * 只有省略状态时才查询全部运行，避免错误的筛选条件静默放宽查询范围。
     */
    @Nullable JobRunStatus runStatus() {
        String value = query.get("status");
        if (value == null) {
            return null;
        }
        try {
            return JobRunStatus.valueOf(value);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("status 必须为 " + Arrays.toString(JobRunStatus.values()), invalid);
        }
    }

    boolean overwrite() {
        return switch (query.getOrDefault("overwrite", "false")) {
            case "false" -> false;
            case "true" -> true;
            default -> throw new IllegalArgumentException("overwrite 必须为 true 或 false");
        };
    }

    @Nullable Long expectedVersion() {
        String value = query.get("expectedVersion");
        Long version = value == null ? null : Long.valueOf(value);
        if (method.equals("PUT")) {
            if (version == null || version < 1) {
                throw new IllegalArgumentException("编辑任务需要有效的 expectedVersion");
            }
        } else if (version != null && version != 0) {
            throw new IllegalArgumentException("新建任务时 expectedVersion 只能是 0");
        }
        return version;
    }

    private static Map<String, String> parameters(@Nullable String rawQuery) {
        if (rawQuery == null || rawQuery.isEmpty()) {
            return Map.of();
        }
        Map<String, String> params = new HashMap<>();
        for (String pair : rawQuery.split("&")) {
            int equals = pair.indexOf('=');
            if (equals <= 0) {
                throw new IllegalArgumentException("查询参数需要指定名称和值");
            }
            String name = URLDecoder.decode(pair.substring(0, equals), StandardCharsets.UTF_8);
            String value = URLDecoder.decode(pair.substring(equals + 1), StandardCharsets.UTF_8);
            if (params.putIfAbsent(name, value) != null) {
                throw new IllegalArgumentException("查询参数不能重复");
            }
        }
        return Map.copyOf(params);
    }
}
