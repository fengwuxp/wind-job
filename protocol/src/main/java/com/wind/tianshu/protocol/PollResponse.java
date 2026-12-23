package com.wind.tianshu.protocol;

import org.jspecify.annotations.NullMarked;

import java.util.List;

/**
 * 长轮询领取响应；没有可领取分片时为空列表。
 *
 * @param assignments 本次领取到的分片
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record PollResponse(List<ShardAssignment> assignments) {

    public PollResponse {
        assignments = List.copyOf(assignments);
    }
}
