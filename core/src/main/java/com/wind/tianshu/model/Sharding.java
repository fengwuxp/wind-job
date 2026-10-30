package com.wind.tianshu.model;

import org.jspecify.annotations.NullMarked;
import java.util.Map;

/** 固定逻辑分片配置，片号从零开始。 */
@NullMarked
public record Sharding(int count, Map<Integer, String> parameters) {
    public Sharding {
        if (count < 1) {
            throw new IllegalArgumentException("分片数必须为正数");
        }
        parameters = Map.copyOf(parameters);
        for (int index : parameters.keySet()) {
            if (index < 0 || index >= count) {
                throw new IllegalArgumentException("分片参数编号超出范围");
            }
        }
    }
}
