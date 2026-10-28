package com.wind.tianshu.exception;

import com.wind.tianshu.enums.SchedulerError;
import org.jspecify.annotations.NullMarked;

import java.io.Serial;

/**
 * 调度能力的可判别失败；UNAVAILABLE 不能解释为空结果或持久化成功。
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public class SchedulerException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final SchedulerError error;

    public SchedulerException(SchedulerError error, String message) {
        super(message);
        this.error = error;
    }

    public SchedulerException(SchedulerError error, String message, Throwable cause) {
        super(message, cause);
        this.error = error;
    }

    public SchedulerError getError() {
        return error;
    }
}
