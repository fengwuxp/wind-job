package com.wind.job.core.exception;

import org.jspecify.annotations.NullMarked;

import java.io.Serial;

/**
 * 明确声明自动重试无法恢复的确定性业务失败异常（如非法业务参数、关键主数据缺失或前置业务状态不满足）。
 *
 * <p>业务处理器、游标读取器或执行拦截器抛出本异常（或任何 {@link Error}）时，Worker 固定以 {@code retryable = false} 回报 {@code FAILED}，
 * 服务端将直接终结当前逻辑分片，跳过剩余 {@code maxRetries} 自动重试预算，但仍允许人工排障修复后通过重跑恢复。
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
