package com.wind.job.server.domain;

import com.wind.job.core.protocol.ProtocolPreconditions;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * 命名空间下的应用治理元数据。
 *
 * <p>应用身份由 {@code (namespace, appCode)} 唯一界定；节点注册或保存任务时若记录尚未存在可按默认名称无感补齐，
 * 人工治理时可维护展示名称、负责人与职责说明，不阻塞业务节点的自动发现与扩容。
 *
 * @param namespace   所属命名空间
 * @param appCode     命名空间内唯一的应用编码
 * @param appName     业务可读的应用展示名称
 * @param owner       应用负责人或承责团队，可空
 * @param description 应用职责说明，可空
 * @param createdAt   首次登记时刻
 * @param updatedAt   最近元数据更新时刻
 */
@NullMarked
public record JobApp(String namespace, String appCode, String appName, @Nullable String owner,
                     @Nullable String description, Instant createdAt, Instant updatedAt) {

    public static final int MAX_NAME_LENGTH = 256;
    public static final int MAX_OWNER_LENGTH = 256;
    public static final int MAX_DESCRIPTION_LENGTH = 512;

    public JobApp {
        namespace = ProtocolPreconditions.requireNamespace(namespace);
        JobKey.validate(appCode, "appCode");
        appName = validateSingleLine(appName, "appName", MAX_NAME_LENGTH);
        owner = normalizeOptionalSingleLine(owner, "owner", MAX_OWNER_LENGTH);
        description = normalizeDescription(description);
        if (updatedAt.isBefore(createdAt)) {
            updatedAt = createdAt;
        }
    }

    /**
     * 构造节点注册或任务保存时自动发现的默认应用记录（展示名称默认等于应用编码）。
     *
     * @param namespace 所属命名空间
     * @param appCode   应用编码
     * @param now       发现时刻
     * @return 默认应用元数据
     */
    public static JobApp discovered(String namespace, String appCode, Instant now) {
        return new JobApp(namespace, appCode, appCode, null, null, now, now);
    }

    /**
     * 构造人工新建的应用元数据；未提供展示名称时回退为应用编码。
     *
     * @param namespace   所属命名空间
     * @param appCode     应用编码
     * @param appName     可选应用名称
     * @param owner       可选负责人
     * @param description 可选职责说明
     * @param now         登记时刻
     * @return 新建的应用元数据
     */
    public static JobApp create(String namespace, String appCode, @Nullable String appName,
                                @Nullable String owner, @Nullable String description, Instant now) {
        String resolvedName = resolveAppName(appCode, appName);
        return new JobApp(namespace, appCode, resolvedName, owner, description, now, now);
    }

    /**
     * 在保留首次登记时刻的前提下更新应用展示名称、负责人与职责说明。
     *
     * @param nextName        新的应用名称，空白时回退为应用编码
     * @param nextOwner       新的负责人，空白时清空
     * @param nextDescription 新的职责说明，空白时清空
     * @param now             更新时刻
     * @return 更新后的不可变应用元数据
     */
    public JobApp update(@Nullable String nextName, @Nullable String nextOwner,
                         @Nullable String nextDescription, Instant now) {
        Instant effectiveUpdated = now.isBefore(createdAt) ? createdAt : now;
        return new JobApp(namespace, appCode, resolveAppName(appCode, nextName),
                nextOwner, nextDescription, createdAt, effectiveUpdated);
    }

    private static String resolveAppName(String appCode, @Nullable String candidate) {
        if (candidate == null || candidate.isBlank()) {
            return appCode;
        }
        return candidate.trim();
    }

    private static String validateSingleLine(String raw, String field, int maxCodePoints) {
        String trimmed = raw.trim();
        if (trimmed.isEmpty() || trimmed.codePointCount(0, trimmed.length()) > maxCodePoints) {
            throw new IllegalArgumentException(field + " 不能为空白或超过 " + maxCodePoints + " 字符");
        }
        if (containsControlChar(trimmed)) {
            throw new IllegalArgumentException(field + " 不能包含控制字符");
        }
        return trimmed;
    }

    private static @Nullable String normalizeOptionalSingleLine(@Nullable String raw, String field, int maxCodePoints) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        if (trimmed.codePointCount(0, trimmed.length()) > maxCodePoints) {
            throw new IllegalArgumentException(field + " 不能超过 " + maxCodePoints + " 字符");
        }
        if (containsControlChar(trimmed)) {
            throw new IllegalArgumentException(field + " 不能包含控制字符");
        }
        return trimmed;
    }

    private static @Nullable String normalizeDescription(@Nullable String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        if (trimmed.codePointCount(0, trimmed.length()) > MAX_DESCRIPTION_LENGTH) {
            throw new IllegalArgumentException("description 不能超过 " + MAX_DESCRIPTION_LENGTH + " 字符");
        }
        if (trimmed.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("description 不能包含空字符");
        }
        return trimmed;
    }

    private static boolean containsControlChar(String text) {
        return text.chars().anyMatch(ch -> ch < 0x20 || ch == 0x7f);
    }
}
