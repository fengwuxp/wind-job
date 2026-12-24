package com.wind.tianshu.core.protocol;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * Worker 协议报文构造期边界校验辅助器（在代码构造与 HTTP JSON 反序列化入口统一拦截缺失或越界标识）。
 */
@NullMarked
final class ProtocolPreconditions {

    private ProtocolPreconditions() {
    }

    static String requireIdentifier(@Nullable String value, String field, int maxCodePoints) {
        if (value == null || value.isBlank() || value.codePointCount(0, value.length()) > maxCodePoints) {
            throw new IllegalArgumentException(field + " 不能为空白或超过 " + maxCodePoints + " 字符");
        }
        return value;
    }

    static void requireWorkerIdentity(@Nullable String appCode, @Nullable String workerId) {
        requireIdentifier(appCode, "appCode", 256);
        requireIdentifier(workerId, "workerId", 512);
    }

    static <T> T requirePresent(@Nullable T value, String field) {
        if (value == null) {
            throw new IllegalArgumentException("缺少必填协议字段 " + field);
        }
        return value;
    }
}
