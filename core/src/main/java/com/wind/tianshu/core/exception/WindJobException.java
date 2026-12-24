package com.wind.tianshu.core.exception;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.io.Serial;

/**
 * 作业执行与管控异常的共同基类。诊断信息按失败发生时可识别的范围提供。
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
