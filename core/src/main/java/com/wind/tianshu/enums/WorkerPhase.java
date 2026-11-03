package com.wind.tianshu.enums;

/**
 * 实例报告的生命周期阶段；不表达在线时效、业务结果或执行授权。
 *
 * @author wuxp
 * @since 2026-10-30
 */
public enum WorkerPhase {

    STARTING,
    RUNNING,
    DRAINING,
    STOPPED;

    /** 允许观察跳过中间阶段，但同一进程不能回退或停止后复活。 */
    public boolean allows(WorkerPhase next) {
        return switch (this) {
            case STARTING -> true;
            case RUNNING -> next == RUNNING || next == DRAINING || next == STOPPED;
            case DRAINING -> next == DRAINING || next == STOPPED;
            case STOPPED -> next == STOPPED;
        };
    }
}
