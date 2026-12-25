package com.wind.job.core;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * 单次运行（{@code JobRun}）创建时刻冻结的逻辑分片切片值对象。
 *
 * <p>职责与拓扑不变量：
 * <ul>
 *   <li>统一表达三种分发拓扑下的执行切片：单机模式固定为 {@link #SINGLE}（{@code 0/1}），静态分片模式为 {@code 0..M-1} 并绑定可选映射参数，
 *       广播模式按运行创建时刻的在线节点快照生成 {@code 0..N-1}；</li>
 *   <li>运行期间的失败重试、失联故障转移以及历史局部重跑（{@code RerunScope.UNSUCCEEDED}）始终保留原规划的 {@code index}、{@code total} 与 {@code parameter}，
 *       业务侧可安全按 {@code id % total == index} 或按 {@code parameter} 路由数据分区而不会发生数据漂移。</li>
 * </ul>
 *
 * @param index     当前分片零基序号（{@code 0 .. total - 1}）
 * @param total     当前运行规划的总分片数（单机模式固定为 1）
 * @param parameter 当前分片绑定的静态映射参数（未配置或广播/单机模式时为 {@code null}）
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
