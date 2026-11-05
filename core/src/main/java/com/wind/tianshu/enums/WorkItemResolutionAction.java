package com.wind.tianshu.enums;

/**
 * 对待核实工作的明确处置；每次操作都须保留依据和操作者。
 *
 * @author wuxp
 * @since 2026-10-13
 */
public enum WorkItemResolutionAction {

    /**
     * 依据可靠证据确认工作完成；正式 UNKNOWN 追加后验确认而不改写历史调度终态。
     */
    CONFIRM_SUCCEEDED,

    /**
     * 确认工作未完成且决定不再重试；正式 UNKNOWN 追加后验确认而不改写历史调度终态。
     */
    CONFIRM_FAILED,

    /**
     * 确认可安全重试，仍受运行停止状态、期限与原预算限制。
     */
    RETRY,

    /**
     * 已核实所有未确认尝试及迟到下游副作用不会产生冲突，不改变业务结果。
     */
    CONFIRM_EXECUTION_SAFE,

    /**
     * 明确放弃继续处理，不声明业务未发生或旧进程已经退出。
     */
    ABANDON;

}
