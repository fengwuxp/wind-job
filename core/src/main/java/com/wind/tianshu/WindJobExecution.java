package com.wind.tianshu;

import com.wind.tianshu.exception.JobStoppedException;
import com.wind.tianshu.model.JobContext;
import org.jspecify.annotations.NullMarked;

/**
 * 本地执行控制，不作为持久化或通信载荷；停止检查不能强制中断业务操作。
 *
 * @author wuxp
 * @since 2026-10-29
 */
@NullMarked
public interface WindJobExecution {

    JobContext context();

    /**
     * 查询是否已请求协作停止。执行授权失效或无法确认时必须抛出异常，不能返回 false。
     * 控制检查异常应交由运行时按授权失效或状态未知处理，不作为普通业务失败。
     *
     * @return 已请求停止时为 true
     */
    boolean isStopRequested();

    /**
     * 在业务安全边界响应停止请求；不能用于保存业务进度。
     *
     * @throws JobStoppedException 已要求协作停止
     */
    default void checkActive() {
        if (isStopRequested()) {
            throw new JobStoppedException();
        }
    }
}
