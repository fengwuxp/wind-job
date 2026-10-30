package com.wind.tianshu.model;

import com.wind.tianshu.enums.RecoveryMode;
import org.jspecify.annotations.NullMarked;

import java.util.Objects;

/**
 * 应用处理器的稳定契约标识及自动恢复安全上限。
 *
 * @param contractId 处理器及其参数和安全承诺的稳定版本
 * @param maxRecovery 业务声明可承受的最大自动恢复范围
 * @author wuxp
 * @since 2026-10-29
 */
@NullMarked
public record HandlerCapability(String contractId, RecoveryMode maxRecovery) {

    public HandlerCapability {
        Objects.requireNonNull(contractId, "处理器契约标识不能为空");
        Objects.requireNonNull(maxRecovery, "恢复能力不能为空");
        if (contractId.isBlank()) {
            throw new IllegalArgumentException("处理器契约标识不能为空");
        }
    }

    public boolean supports(RecoveryMode requested) {
        return switch (requested) {
            case NONE -> true;
            case AFTER_FAILURE -> maxRecovery != RecoveryMode.NONE;
            case INCLUDING_UNCONFIRMED -> maxRecovery == RecoveryMode.INCLUDING_UNCONFIRMED;
        };
    }

    public boolean permits(HandlerCapability local) {
        return contractId.equals(local.contractId()) && supports(local.maxRecovery());
    }
}
