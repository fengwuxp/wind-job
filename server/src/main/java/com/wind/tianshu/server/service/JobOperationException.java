package com.wind.tianshu.server.service;

import com.wind.tianshu.exception.WindJobException;
import org.jspecify.annotations.NullMarked;

import java.io.Serial;

/**
 * 管理操作无法执行：对象不存在，或与当前状态、版本冲突。参数错误使用 {@link IllegalArgumentException}。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public class JobOperationException extends WindJobException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final Reason reason;

    public JobOperationException(Reason reason, String message) {
        super(message);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }

    static JobOperationException notFound(String message) {
        return new JobOperationException(Reason.NOT_FOUND, message);
    }

    static JobOperationException conflict(String message) {
        return new JobOperationException(Reason.CONFLICT, message);
    }

    /**
     * 失败原因。
     */
    public enum Reason {

        /**
         * 对象不存在。
         */
        NOT_FOUND,

        /**
         * 版本不一致或当前状态不允许该操作。
         */
        CONFLICT
    }
}
