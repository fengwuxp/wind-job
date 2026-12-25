package com.wind.job.core.exception;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.io.Serial;

/**
 * 璇玑（Wind Job）作业执行、客户端管控与协议通信异常的统一非受检根类。
 *
 * <p>职责与异常分层：
 * <ul>
 *   <li>在 {@code WindJobClient} 与 Worker 启动阶段承载契约拒绝（子类 {@code WindProtocolException}）及底层传输故障；</li>
 *   <li>在 {@code WindJobHandler} 或 {@code WindJobCursorReader} 中抛出本类（非 {@link WindJobNonRetryableException}）时，
 *       默认视为可重试业务异常，由服务端按作业 {@code WindJobRetryPolicy} 裁决退避重试；</li>
 *   <li>按异常发生时已知的上下文携带可选 {@code errorCode}、{@code jobCode} 与 {@code runId}，便于调用方定位故障范围。</li>
 * </ul>
 */
@NullMarked
public class WindJobException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final @Nullable String errorCode;
    private final @Nullable String jobCode;
    private final @Nullable String runId;

    public WindJobException(String message) {
        this(message, null);
    }

    public WindJobException(String message, @Nullable Throwable cause) {
        this(message, cause, null, null, null);
    }

    /**
     * 保留原始异常与可定位的作业身份。
     *
     * @param message 失败摘要
     * @param cause 原始异常，可空
     * @param errorCode 服务端或传输错误码，未知时为空
     * @param jobCode 关联作业，无作业上下文时为空
     * @param runId 关联运行，未分配时为空
     */
    public WindJobException(String message, @Nullable Throwable cause, @Nullable String errorCode,
                            @Nullable String jobCode, @Nullable String runId) {
        super(message, cause);
        this.errorCode = errorCode;
        this.jobCode = jobCode;
        this.runId = runId;
    }

    public @Nullable String getErrorCode() {
        return errorCode;
    }

    public @Nullable String getJobCode() {
        return jobCode;
    }

    public @Nullable String getRunId() {
        return runId;
    }
}
