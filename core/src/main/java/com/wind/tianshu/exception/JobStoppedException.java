package com.wind.tianshu.exception;

/**
 * 业务在安全边界响应协作停止，不表示业务副作用已经回滚。
 *
 * @author wuxp
 * @since 2026-10-29
 */
public final class JobStoppedException extends WindJobException {

    private static final long serialVersionUID = 1L;

    public JobStoppedException() {
        super("业务在安全边界协作退出");
    }
}
