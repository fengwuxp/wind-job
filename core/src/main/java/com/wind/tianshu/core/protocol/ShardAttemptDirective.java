package com.wind.tianshu.core.protocol;

import com.wind.tianshu.core.protocol.enums.AttemptDirective;
import org.jspecify.annotations.NullMarked;

/**
 * 绑定具体分片尝试身份的单条心跳控制指令回执。
 *
 * @param attemptId 指令作用的分片尝试唯一身份
 * @param directive 服务端裁决的执行控制指令
 */
@NullMarked
public record ShardAttemptDirective(ShardAttemptId attemptId, AttemptDirective directive) {

    public ShardAttemptDirective {
        ProtocolPreconditions.requirePresent(attemptId, "attemptId");
        ProtocolPreconditions.requirePresent(directive, "directive");
    }
}
