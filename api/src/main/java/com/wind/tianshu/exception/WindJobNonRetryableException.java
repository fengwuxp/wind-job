package com.wind.tianshu.exception;

import org.jspecify.annotations.NullMarked;

import java.io.Serial;

/**
 * 业务确认重试也不会成功的失败，例如输入数据非法。Worker 将本次执行回报为不可重试的失败。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public class WindJobNonRetryableException extends WindJobException {

    @Serial
    private static final long serialVersionUID = 1L;

    public WindJobNonRetryableException(String message) {
        super(message);
    }

    public WindJobNonRetryableException(String message, Throwable cause) {
        super(message, cause);
    }
}
