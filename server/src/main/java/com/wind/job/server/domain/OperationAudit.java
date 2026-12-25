package com.wind.job.server.domain;

import com.wind.job.core.protocol.ProtocolPreconditions;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * 已受理的人工操作，与对应变更一起提交。自动计划和节点注册不生成此记录。
 *
 * @param namespace 所属命名空间（为空时自动归一化为 {@code default}）
 * @param appCode   所属应用编码
 * @param jobCode   目标任务编码
 * @param runId     运行级操作关联的运行，定义操作为空
 * @param action    操作类型编码
 * @param operator  已认证或请求声明的操作者
 * @param reason    取消或重跑等操作的补充说明
 * @param createdAt 审计记录写入时刻
 */
@NullMarked
public record OperationAudit(@Nullable String namespace, String appCode, String jobCode, @Nullable String runId,
                             String action, String operator, @Nullable String reason, Instant createdAt) {
    public static final int MAX_REASON_LENGTH = 2048;

    public OperationAudit {
        namespace = ProtocolPreconditions.normalizeNamespace(namespace);
        JobKey.validate(operator, "operator");
        if (reason != null && reason.codePointCount(0, reason.length()) > MAX_REASON_LENGTH) {
            throw new IllegalArgumentException("操作原因不能超过 " + MAX_REASON_LENGTH + " 字符");
        }
    }

    public OperationAudit(String appCode, String jobCode, @Nullable String runId, String action,
                          String operator, @Nullable String reason, Instant createdAt) {
        this(ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, jobCode, runId, action, operator, reason, createdAt);
    }

    @Override
    public String namespace() {
        return namespace == null ? ProtocolPreconditions.DEFAULT_NAMESPACE : namespace;
    }
}
