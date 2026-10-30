package com.wind.tianshu.model;

import org.jspecify.annotations.Nullable;

/** 某一轮内不可变的逻辑分片信息。 */
public record Shard(int index, int count, @Nullable String parameter) {
    public Shard {
        if (count < 1 || index < 0 || index >= count) {
            throw new IllegalArgumentException("分片编号或总数无效");
        }
    }
}
