package com.wind.job.core.definition;

import org.jspecify.annotations.NullMarked;

import java.time.Duration;

/**
 * 分片级业务失败重试与节点失联故障转移策略（声明式治理方针 Policy）。
 *
 * <p>双预算正交隔离原则：
 * <ul>
 *   <li><b>业务失败预算（{@code maxRetries} + {@code backoff}）</b>：仅针对普通业务异常与单次执行超时（{@code TIMED_OUT}）扣减，
 *       显式抛出 {@code WindJobNonRetryableException} 或 {@link Error} 时直接终止，不进入重试；</li>
 *   <li><b>失联转移预算（{@code failover}）</b>：针对 Worker 宕机租约过期（{@code LOST}，受服务端 {@code maxFailovers} 兜底限制）
 *       或滚动发版优雅停机归还（{@code WORKER_SHUTDOWN}，不扣转移次数），与业务失败预算彼此独立计数，且广播模式永不跨节点转移。</li>
 * </ul>
 *
 * @param maxRetries 首次尝试失败后允许自动重试的最大次数（0 表示业务失败不自动重试）
 * @param backoff    相邻两次业务失败重试之间的非负退避等待时长
 * @param failover   是否允许非广播分片在原持有节点失联或停机归还后改派给其他在线节点
 */
@NullMarked
public record WindJobRetryPolicy(
        int maxRetries,
        Duration backoff,
        boolean failover
) {

    public static final Duration MAX_BACKOFF = Duration.ofDays(365);

    public WindJobRetryPolicy {
        if (maxRetries < 0) {
            throw new IllegalArgumentException("重试次数不能为负");
        }
        if (backoff.isNegative() || backoff.compareTo(MAX_BACKOFF) > 0) {
            throw new IllegalArgumentException("重试等待时间必须在 0 到 365 天之间");
        }
    }

    /**
     * 采用默认转移策略，不因业务失败重试。
     *
     * @return 仅允许故障转移的策略
     */
    public static WindJobRetryPolicy defaultFailover() {
        return new WindJobRetryPolicy(0, Duration.ZERO, true);
    }

    /**
     * 关闭所有自动重试与故障转移。
     *
     * @return 单次执行策略
     */
    public static WindJobRetryPolicy noRetryNoFailover() {
        return new WindJobRetryPolicy(0, Duration.ZERO, false);
    }

    /**
     * 配置业务重试与故障转移。
     *
     * @param maxRetries 首次执行之外的重试次数
     * @param backoff 各次重试间隔
     * @param failover 是否允许非广播任务转移
     * @return 指定策略
     * @throws IllegalArgumentException 次数或间隔为负
     */
    public static WindJobRetryPolicy of(int maxRetries, Duration backoff, boolean failover) {
        return new WindJobRetryPolicy(maxRetries, backoff, failover);
    }

    /**
     * 保留业务重试配置，仅切换转移开关。
     *
     * @param enableFailover 是否启用故障转移
     * @return 更新后的策略
     */
    public WindJobRetryPolicy withFailover(boolean enableFailover) {
        return new WindJobRetryPolicy(maxRetries, backoff, enableFailover);
    }

    /**
     * 使用包含本次失败在内的累计次数判断业务重试。
     *
     * @param failureCount 分片累计失败次数，从 1 起
     * @param retryableException 本次失败是否允许重试
     * @return 可重试且仍有额度时为 true
     */
    public boolean canRetryOnFailure(int failureCount, boolean retryableException) {
        return retryableException && failureCount <= maxRetries;
    }

    /**
     * 使用包含本次失联在内的累计次数判断是否转移。
     *
     * @param failoverCount 累计失联次数，从 1 起
     * @param serverMaxFailovers 服务端允许的最大转移次数
     * @param dispatchSupportsFailover 当前分发模式是否允许改派
     * @return 开关、拓扑和转移额度均允许时为 true
     */
    public boolean canFailover(int failoverCount, int serverMaxFailovers, boolean dispatchSupportsFailover) {
        return failover && dispatchSupportsFailover && failoverCount <= serverMaxFailovers;
    }
}
