package com.wind.tianshu.enums;

import org.jspecify.annotations.NullMarked;

import java.util.Collection;

/**
 * 运行结果由完整工作集合汇总；控制请求和展示进度不混入运行终态。
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public enum JobRunState {

    OPEN,
    SUCCEEDED,
    FAILED,
    CANCELLED,
    ABANDONED,

    /** 本轮收尾时至少一个分片结果未确认；后验业务核实不改写该历史终态，也不表示旧执行风险已经解除。 */
    UNKNOWN;

    /**
     * 从同一事实快照汇总运行结果，不执行持久化或状态推进。
     * 集合未完整建立或任一工作未结束时保持 OPEN；空且明确完整的集合表示无需工作。
     * 数据库关闭运行时仍须在原子边界内复核这些前提。
     *
     * @param states 工作集合的状态快照
     * @param workSetComplete 是否确认工作集合已经完整建立
     * @return 保留未知、放弃、失败、取消及成功含义的汇总状态
     */
    public static JobRunState aggregate(Collection<JobWorkItemState> states, boolean workSetComplete) {
        if (!workSetComplete) {
            return OPEN;
        }
        boolean unknown = false;
        boolean abandoned = false;
        boolean failed = false;
        boolean cancelled = false;
        for (JobWorkItemState state : states) {
            if (!state.isTerminal()) {
                return OPEN;
            }
            unknown |= state == JobWorkItemState.UNKNOWN;
            abandoned |= state == JobWorkItemState.ABANDONED;
            failed |= state == JobWorkItemState.FAILED;
            cancelled |= state == JobWorkItemState.CANCELLED;
        }
        if (unknown) {
            return UNKNOWN;
        }
        if (abandoned) {
            return ABANDONED;
        }
        if (failed) {
            return FAILED;
        }
        if (cancelled) {
            return CANCELLED;
        }
        return SUCCEEDED;
    }
}
