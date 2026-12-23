package com.wind.tianshu.exception;

import org.jspecify.annotations.NullMarked;

import java.io.Serial;

/**
 * 天枢异常的共同基类。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public class WindJobException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    public WindJobException(String message) {
        super(message);
    }

    public WindJobException(String message, Throwable cause) {
        super(message, cause);
    }
}
