package com.wind.tianshu.model;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;

/**
 * 已确定的执行与恢复参数；不承载工作生成、漏触发或运行重叠策略。
 *
 * @param maxAttempts    总尝试预算，包含首次领取及执行准备阶段
 * @param replaySafe     业务是否保证重复及旧执行短暂并行时仍可安全处理
 * @param retryDelay     失败后再次领取的等待时长
 * @param attemptTimeout 从领取提交开始计算的执行期限，包含准备时间
 * @param runTimeout     整轮运行期限；null 表示未设置，不隐式补默认值
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record ExecutionPolicy(int maxAttempts, boolean replaySafe, Duration retryDelay, Duration attemptTimeout, @Nullable Duration runTimeout) {

    public ExecutionPolicy {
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
}
