package com.wind.tianshu.core.enums;

/**
 * 历史运行重跑的分片选取范围。
 */
public enum RerunScope {

    /**
     * 全量重跑：按原运行输入重新执行全部分片（广播模式重新采样当前在线节点）。
     */
    ALL,

    /**
     * 未成功分片重跑：仅重跑状态不为 {@link ShardStatus#SUCCEEDED}（即包含 {@code FAILED} 与 {@code CANCELLED}）的分片，
     * 保留原分片序号、总片数与分片映射参数。
     */
    UNSUCCEEDED
}
