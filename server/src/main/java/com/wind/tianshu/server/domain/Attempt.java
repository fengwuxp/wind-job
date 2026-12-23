package com.wind.tianshu.server.domain;

import com.wind.tianshu.server.domain.enums.AttemptOutcome;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.Objects;

/**
 * 分片的一次执行记录，只追加：领取时创建，结束时写入结果，之后不再修改。
 *
 * @param runId      运行标识
 * @param shardIndex 分片序号
 * @param attemptNo  执行序号
 * @param workerId   执行的 Worker
 * @param startedAt  领取时刻
 * @param endedAt    结束时刻，执行中为空
 * @param outcome    执行结果，执行中为空
 * @param error      失败或结果未知的摘要
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record Attempt(String runId, int shardIndex, int attemptNo, String workerId, Instant startedAt,
                      @Nullable Instant endedAt, @Nullable AttemptOutcome outcome, @Nullable String error) {

    /**
     * 失败摘要的最大长度，超出部分截断。
     */
    public static final int MAX_ERROR_LENGTH = 2_000;

    public Attempt {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(workerId, "workerId");
        Objects.requireNonNull(startedAt, "startedAt");
        error = truncate(error);
    }

    /**
     * @param error 原始摘要
     * @return 不超过最大长度的摘要
     */
    public static @Nullable String truncate(@Nullable String error) {
        if (error == null || error.length() <= MAX_ERROR_LENGTH) {
            return error;
        }
        return error.substring(0, MAX_ERROR_LENGTH);
    }
}
