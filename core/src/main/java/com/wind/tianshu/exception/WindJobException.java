package com.wind.tianshu.exception;

import org.jspecify.annotations.NullMarked;

import java.io.Serial;

/**
 * 天枢异常和协作控制信号的共同基类。
 *
 * @author wuxp
 * @since 2026-10-29
 */
@NullMarked
public abstract class WindJobException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    protected WindJobException(String message) {
        super(message);
    }

    protected WindJobException(String message, Throwable cause) {
        super(message, cause);
    }
}
