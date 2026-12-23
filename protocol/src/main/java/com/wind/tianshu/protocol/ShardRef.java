package com.wind.tianshu.protocol;

import org.jspecify.annotations.NullMarked;

import java.util.Objects;

/**
 * 一次分片执行的身份。
 *
 * @param runId      运行标识
 * @param shardIndex 分片序号
 * @param attemptNo  执行序号
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record ShardRef(String runId, int shardIndex, int attemptNo) {

    public ShardRef {
        Objects.requireNonNull(runId, "runId");
    }
}
