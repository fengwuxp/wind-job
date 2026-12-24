package com.wind.tianshu.core;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * 任务分片切片值对象（内聚分片序号、总片数与分片映射参数的不变量校验）。
 *
 * @param index     当前分片序号（0 .. total - 1）
 * @param total     当前运行总分片数（单机模式固定为 1）
 * @param parameter 当前分片绑定的映射参数（未配置时为 null）
 */
@NullMarked
public record WindJobShard(
        int index,
        int total,
        @Nullable String parameter
) {

    public static final WindJobShard SINGLE = new WindJobShard(0, 1, null);

    public WindJobShard {
        if (total < 1 || index < 0 || index >= total) {
            throw new IllegalArgumentException("分片序号或总片数不合法: " + index + "/" + total);
        }
    }

    /**
     * 构造不带分片参数的切片。
     *
     * @param index 从零起的序号
     * @param total 分片总数
     * @return 对应切片
     * @throws IllegalArgumentException 总数小于 1 或序号越界
     */
    public static WindJobShard of(int index, int total) {
        return of(index, total, null);
    }

    /**
     * 按规划结果构造分片。
     *
     * @param index 从零起的序号
     * @param total 分片总数
     * @param parameter 分片参数，可空
     * @return 对应切片
     * @throws IllegalArgumentException 总数小于 1 或序号越界
     */
    public static WindJobShard of(int index, int total, @Nullable String parameter) {
        if (index == 0 && total == 1 && parameter == null) {
            return SINGLE;
        }
        return new WindJobShard(index, total, parameter);
    }

    /**
     * 判断当前拓扑是否存在多片。
     *
     * @return 分片总数大于 1 时为 true
     */
    public boolean isSharded() {
        return total > 1;
    }
}
