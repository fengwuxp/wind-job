package com.wind.tianshu.exception;

import org.jspecify.annotations.NullMarked;

import java.io.Serial;

/**
 * 处理器响应取消或超时而退出。Worker 将本次执行回报为取消，不触发重试。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public class WindJobCancelledException extends WindJobException {

    @Serial
    private static final long serialVersionUID = 1L;

    public WindJobCancelledException() {
        super("任务执行已被取消");
    }
}
