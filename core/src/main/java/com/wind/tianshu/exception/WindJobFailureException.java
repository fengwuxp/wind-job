package com.wind.tianshu.exception;

import org.jspecify.annotations.NullMarked;

import java.io.Serial;
import java.util.Objects;

/**
 * 业务明确声明不可重试或结果未确认；运行时根据该事实和任务策略决定后继。
 * 异常消息和原因可能包含敏感信息，不能直接作为持久化回报或远端响应。
 *
 * @author wuxp
 * @since 2026-10-29
 */
@NullMarked
public final class WindJobFailureException extends WindJobException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final Kind kind;

    public WindJobFailureException(Kind kind, String message) {
        super(message);
        this.kind = Objects.requireNonNull(kind, "失败类型不能为空");
    }

    public WindJobFailureException(Kind kind, String message, Throwable cause) {
        super(message, cause);
        this.kind = Objects.requireNonNull(kind, "失败类型不能为空");
    }

    public Kind getKind() {
        return kind;
    }

    /**
     * 业务明确知道的失败事实。
     */
    public enum Kind {

        /** 不允许自动重试该次失败。 */
        NON_RETRYABLE,

        /** 外部操作或业务结果无法确认。 */
        UNCONFIRMED
    }
}
