package com.wind.tianshu.core.protocol;

import org.jspecify.annotations.NullMarked;

import java.util.List;

/**
 * 单次分片尝试在心跳周期内排空上传的增量日志行批次（衔接客户端 {@code AttemptLogBuffer} 与服务端 {@code AttemptLogs}）。
 *
 * @param attemptId 产生该批日志的分片尝试唯一身份
 * @param lines     按业务线程输出顺序排列的完整日志行列表
 */
@NullMarked
public record AttemptLogBatch(ShardAttemptId attemptId, List<String> lines) {

    public AttemptLogBatch {
        ProtocolPreconditions.requirePresent(attemptId, "attemptId");
        lines = lines == null ? List.of() : List.copyOf(lines);
    }
}
