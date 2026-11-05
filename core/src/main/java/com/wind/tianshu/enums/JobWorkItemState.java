package com.wind.tianshu.enums;

/**
 * 工作单元状态；READY 也可能包含历史结果尚未确认的重试等待。
 *
 * @author wuxp
 * @since 2026-10-13
 */
public enum JobWorkItemState {

    /**
     * 等待首次领取或到达重试时间。
     */
    READY,

    /**
     * 已有有效执行授权，不等同于业务方法已经开始。
     */
    CLAIMED,

    /**
     * 执行结果或恢复条件待核实。
     */
    BLOCKED,

    /**
     * 工作目标已确认完成。
     */
    SUCCEEDED,

    /**
     * 处理未完成且不再重试，不表示没有发生部分业务操作。
     */
    FAILED,

    /**
     * 后续执行已取消，相关在途执行已确认退出。
     */
    CANCELLED,

    /**
     * 明确放弃继续处理，业务结果可能仍未确认。
     */
    ABANDONED,

    /** 本轮收尾时业务结果未确认；后验业务核实见处置记录，业务或风险核实均不改写此历史终态。 */
    UNKNOWN;

    /**
     * 判断工作是否已经结束调度处理。
     *
     * @return 待领取、已分配和待核实均返回 false
     */
    public boolean isTerminal() {
        return switch (this) {
            case SUCCEEDED, FAILED, CANCELLED, ABANDONED, UNKNOWN -> true;
            default -> false;
        };
    }

}
