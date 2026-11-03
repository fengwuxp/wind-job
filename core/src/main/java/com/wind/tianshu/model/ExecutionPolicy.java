package com.wind.tianshu.model;

import com.wind.tianshu.enums.RecoveryMode;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;

/**
 * 已确定的单轮执行与恢复参数；不承载工作生成、漏触发或运行重叠策略。
 * 正式分片不再继续本轮的未知结果记为 UNKNOWN，历史未知不默认阻止正常后续周期。
 *
 * @param maxAttempts    尝试预算，包含旧协议的领取及执行准备；已确认未开始的 REJECTED 与安全让出的 YIELDED 不计入，历史代次仍递增
 * @param replaySafe     业务是否保证重复及旧执行短暂并行时仍可安全处理
 * @param retryDelay     失败后再次领取的等待时长
 * @param attemptTimeout 从领取提交开始计算的执行期限，包含准备时间
 * @param runTimeout     整轮运行期限；null 表示未设置，不隐式补默认值
 * @param recoveryMode 恢复范围；旧数据缺省时根据 replaySafe 保守映射
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record ExecutionPolicy(int maxAttempts, boolean replaySafe, Duration retryDelay, Duration attemptTimeout, @Nullable Duration runTimeout,
                              @Nullable RecoveryMode recoveryMode) {

    public ExecutionPolicy(int maxAttempts, boolean replaySafe, Duration retryDelay, Duration attemptTimeout, @Nullable Duration runTimeout) {
        this(maxAttempts, replaySafe, retryDelay, attemptTimeout, runTimeout, null);
    }

    public ExecutionPolicy(int maxAttempts, RecoveryMode recoveryMode, Duration retryDelay, Duration attemptTimeout, @Nullable Duration runTimeout) {
        this(maxAttempts, recoveryMode == RecoveryMode.INCLUDING_UNCONFIRMED, retryDelay, attemptTimeout, runTimeout, recoveryMode);
    }

    public ExecutionPolicy {
        if (recoveryMode == null) {
            recoveryMode = replaySafe ? RecoveryMode.INCLUDING_UNCONFIRMED : RecoveryMode.NONE;
        }
        if (replaySafe != (recoveryMode == RecoveryMode.INCLUDING_UNCONFIRMED)) {
            throw new IllegalArgumentException("旧安全声明与恢复范围不一致");
        }
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts 必须包含至少一次尝试");
        }
        if (retryDelay.isNegative()) {
            throw new IllegalArgumentException("retryDelay 不能为负数");
        }
        if (attemptTimeout.isNegative() || attemptTimeout.isZero()) {
            throw new IllegalArgumentException("attemptTimeout 必须为正时长");
        }
        if (runTimeout != null && (runTimeout.isNegative() || runTimeout.isZero())) {
            throw new IllegalArgumentException("runTimeout 必须为正时长");
        }

    }

    public boolean allowsFailureRetry() {
        return recoveryMode != RecoveryMode.NONE;
    }

    public boolean allowsUnconfirmedRecovery() {
        return recoveryMode == RecoveryMode.INCLUDING_UNCONFIRMED;
    }
}
