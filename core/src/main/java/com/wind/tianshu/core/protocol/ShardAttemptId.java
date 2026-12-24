package com.wind.tianshu.core.protocol;

import org.jspecify.annotations.NullMarked;

/**
 * 单次分片执行尝试的全局唯一复合身份标识（兼作单调代次围栏凭证）。
 *
 * <p>职责与边界：
 * <ul>
 *   <li>精确标识四层运行模型（{@code Job → JobRun → ShardTask → TaskAttempt}）最末端的单次尝试实例；</li>
 *   <li>服务端每次重新发放分片租约时将 {@code attemptEpoch} 单调递增，续租、增量日志上报与完成结算必须原样携带本标识，
 *       确保失联或延迟的旧代次无法覆盖新代次状态。</li>
 * </ul>
 *
 * @param runId        所属运行全局唯一标识
 * @param shardIndex   零基逻辑分片序号
 * @param attemptEpoch 从 1 递增的分片领取代次（每次重领递增，独立于业务失败重试计数）
 */
@NullMarked
public record ShardAttemptId(String runId, int shardIndex, long attemptEpoch) {

    public ShardAttemptId {
        if (runId == null || runId.isBlank() || shardIndex < 0 || attemptEpoch < 1) {
            throw new IllegalArgumentException("分片尝试标识无效");
        }
    }
}
