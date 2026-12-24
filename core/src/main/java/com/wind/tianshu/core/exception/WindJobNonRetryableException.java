package com.wind.tianshu.core.exception;

import org.jspecify.annotations.NullMarked;

import java.io.Serial;

/**
 * 处理器确认继续重试无法修复的业务错误。当前分片直接失败，保留原有执行历史。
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
