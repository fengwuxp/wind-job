package com.wind.job.core.protocol;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * 协议与跨模块标识边界校验辅助器（统一命名空间、应用、处理器与节点身份约束）。
 */
@NullMarked
public final class ProtocolPreconditions {

    /**
     * 未显式指定命名空间时采用的缺省隔离空间标识。
     */
    public static final String DEFAULT_NAMESPACE = "default";

    /**
     * 节点标识允许的最大 Unicode 码点长度（保证 {@code (namespace + app_code + worker_id) * 4 = 3072} 字节以内，契合 MySQL 8 InnoDB utf8mb4 主键上限）。
     */
    public static final int MAX_WORKER_ID_LENGTH = 448;

    private static final int MAX_NAMESPACE_LENGTH = 64;

    private ProtocolPreconditions() {
    }

    /**
     * 归一化并校验命名空间：为 {@code null} 时回退至 {@link #DEFAULT_NAMESPACE}，非空时严格校验格式。
     *
     * @param namespace 可空的命名空间输入
     * @return 校验通过的非空命名空间标识
     * @throws IllegalArgumentException 显式传入空白、越界、路径点段或包含非法字符的命名空间
     */
    public static String normalizeNamespace(@Nullable String namespace) {
        if (namespace == null) {
            return DEFAULT_NAMESPACE;
        }
        return requireNamespace(namespace);
    }

    /**
     * 严格校验显式指定的命名空间标识（长度 1..64，仅允许 ASCII 字母、数字、点、下划线与短横线，且禁止 {@code .} 与 {@code ..}）。
     *
     * @param namespace 待校验的命名空间标识
     * @return 校验通过的命名空间标识
     * @throws IllegalArgumentException 命名空间为空、超长或包含非法字符
     */
    public static String requireNamespace(@Nullable String namespace) {
        if (!isValidNamespace(namespace)) {
            throw new IllegalArgumentException("namespace 必须为 1..64 个 [A-Za-z0-9._-] 字符，且不能为 '.' 或 '..'");
        }
        return namespace;
    }

    /**
     * 判断候选字符串（如 Spring Profile 名称）是否满足命名空间标识字符集与长度约束。
     *
     * @param candidate 待检测字符串，可空
     * @return 合法时返回 {@code true}
     */
    public static boolean isValidNamespace(@Nullable String candidate) {
        if (candidate == null || candidate.isEmpty() || candidate.length() > MAX_NAMESPACE_LENGTH) {
            return false;
        }
        if (".".equals(candidate) || "..".equals(candidate)) {
            return false;
        }
        for (int i = 0; i < candidate.length(); i++) {
            char ch = candidate.charAt(i);
            boolean allowed = (ch >= 'a' && ch <= 'z')
                    || (ch >= 'A' && ch <= 'Z')
                    || (ch >= '0' && ch <= '9')
                    || ch == '.' || ch == '_' || ch == '-';
            if (!allowed) {
                return false;
            }
        }
        return true;
    }

    static String requireIdentifier(@Nullable String value, String field, int maxCodePoints) {
        if (value == null || value.isBlank() || value.codePointCount(0, value.length()) > maxCodePoints) {
            throw new IllegalArgumentException(field + " 不能为空白或超过 " + maxCodePoints + " 字符");
        }
        return value;
    }

    static void requireWorkerIdentity(@Nullable String appCode, @Nullable String workerId) {
        requireIdentifier(appCode, "appCode", 256);
        requireIdentifier(workerId, "workerId", MAX_WORKER_ID_LENGTH);
    }

    static <T> T requirePresent(@Nullable T value, String field) {
        if (value == null) {
            throw new IllegalArgumentException("缺少必填协议字段 " + field);
        }
        return value;
    }
}
