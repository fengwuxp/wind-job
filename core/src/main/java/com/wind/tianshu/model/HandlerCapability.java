package com.wind.tianshu.model;

import com.wind.tianshu.enums.RecoveryMode;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.Objects;

/**
 * 应用处理器的稳定契约标识及自动恢复安全上限。
 *
 * @param contractId 处理器及其参数和安全承诺的稳定版本
 * @param maxRecovery 业务声明可承受的最大自动恢复范围
 * @param safeYield 是否能在协作停止后，依据业务持久进度安全续做；不表示可容忍未知执行重叠
 * @author wuxp
 * @since 2026-10-29
 */
@NullMarked
public record HandlerCapability(String contractId, RecoveryMode maxRecovery, @Nullable Boolean safeYield) {

    /** 旧绑定不自动获得安全让出能力。 */
    public HandlerCapability(String contractId, RecoveryMode maxRecovery) {
        this(contractId, maxRecovery, false);
    }

    public HandlerCapability {
        safeYield = Boolean.TRUE.equals(safeYield);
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
        return contractId.equals(local.contractId()) && supports(local.maxRecovery()) && (!local.safeYield() || safeYield);
    }

    /** 旧持久化数据缺省为 false；构造完成后该值不会为 null。 */
    public Boolean safeYield() {
        return safeYield;
    }
}
