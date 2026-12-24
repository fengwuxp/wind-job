package com.wind.tianshu.core.definition;

import com.wind.tianshu.core.WindJobShard;
import com.wind.tianshu.core.enums.DispatchMode;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 作业分发拓扑与静态分片规划规格。
 *
 * <p>职责与边界：
 * <ul>
 *   <li>声明单次运行采用单机（{@link DispatchMode#STANDALONE}）、静态分片（{@link DispatchMode#SHARDING}）
 *       还是集群定向广播（{@link DispatchMode#BROADCAST}）拓扑；</li>
 *   <li>在构造期统一守护静态分片数上下界（{@code 1..10000}）及分片参数序号合法性，确保代码定义、管理接口与数据库反序列化共享同一不变量；</li>
 *   <li>在运行创建时刻通过 {@link #planSlices(List)} 一次性生成不可变的逻辑分片切片，运行中途节点扩缩容不改变本次运行已规划的分片拓扑。</li>
 * </ul>
 *
 * @param mode            分发执行拓扑模式
 * @param shardCount      静态分片总数；单机模式固定为 1，广播模式为 {@code null}，静态分片模式介于 1 到 {@link #MAX_SHARD_COUNT} 之间
 * @param shardParameters 零基分片序号与业务映射参数的只读映射，仅静态分片模式允许配置
 */
@NullMarked
public record WindJobDispatch(
        DispatchMode mode,
        @Nullable Integer shardCount,
        Map<Integer, String> shardParameters
) {

    /**
     * 单个作业静态分片数量上限，防止单次触发在事务中无界展开分片行。
     */
    public static final int MAX_SHARD_COUNT = 10_000;

    public WindJobDispatch(@Nullable DispatchMode mode, @Nullable Integer shardCount,
                           @Nullable Map<Integer, String> shardParameters) {
        if (mode == null) {
            mode = DispatchMode.STANDALONE;
        }
        Map<Integer, String> copiedParams = shardParameters == null ? Map.of() : Map.copyOf(shardParameters);
        switch (mode) {
            case STANDALONE -> {
                if (shardCount != null && shardCount != 1) {
                    throw new IllegalArgumentException("单机分发模式不能指定分片数: " + shardCount);
                }
                if (!copiedParams.isEmpty()) {
                    throw new IllegalArgumentException("单机分发模式不支持配置分片参数");
                }
                shardCount = 1;
            }
            case BROADCAST -> {
                if (shardCount != null) {
                    throw new IllegalArgumentException("广播分发模式按在线节点动态确定任务数，不能指定静态分片数");
                }
                if (!copiedParams.isEmpty()) {
                    throw new IllegalArgumentException("广播分发模式不支持配置静态分片参数");
                }
            }
            case SHARDING -> {
                if (shardCount == null || shardCount < 1 || shardCount > MAX_SHARD_COUNT) {
                    throw new IllegalArgumentException("静态分片模式要求分片总数在 1.." + MAX_SHARD_COUNT + " 之间");
                }
                for (Integer index : copiedParams.keySet()) {
                    if (index < 0 || index >= shardCount) {
                        throw new IllegalArgumentException("分片参数序号 " + index + " 超出有效范围 0.." + (shardCount - 1));
                    }
                }
            }
        }
        this.mode = mode;
        this.shardCount = shardCount;
        this.shardParameters = copiedParams;
    }

    /**
     * 创建不绑定进程的单机任务。
     *
     * @return 固定一片的分发规格
     */
    public static WindJobDispatch standalone() {
        return new WindJobDispatch(DispatchMode.STANDALONE, 1, Map.of());
    }

    /**
     * 按在线进程动态规划分片。
     *
     * @return 不允许跨进程转移的广播规格
     */
    public static WindJobDispatch broadcast() {
        return new WindJobDispatch(DispatchMode.BROADCAST, null, Map.of());
    }

    /**
     * 按固定片数均摊任务。
     *
     * @param shardCount 分片总数
     * @return 无分片参数的静态规格
     * @throws IllegalArgumentException 数量小于 1
     */
    public static WindJobDispatch sharding(int shardCount) {
        return new WindJobDispatch(DispatchMode.SHARDING, shardCount, Map.of());
    }

    /**
     * 按参数列表下标依次绑定静态分片参数。
     *
     * @param shardParameters 按分片序号排列的非空参数列表
     * @return 分片总数等于列表长度的静态分片规格
     * @throws IllegalArgumentException 参数列表为空或超过上限
     */
    public static WindJobDispatch sharding(List<String> shardParameters) {
        if (shardParameters.isEmpty()) {
            throw new IllegalArgumentException("分片参数列表不能为空");
        }
        Map<Integer, String> params = new LinkedHashMap<>(shardParameters.size());
        for (int i = 0; i < shardParameters.size(); i++) {
            params.put(i, shardParameters.get(i));
        }
        return new WindJobDispatch(DispatchMode.SHARDING, shardParameters.size(), params);
    }

    /**
     * 按可变参数顺序创建静态分片。
     *
     * @param firstParameter 第一片（序号 0）的分片参数
     * @param moreParameters 后续分片的参数
     * @return 每个参数各占一片的静态分片规格
     */
    public static WindJobDispatch sharding(String firstParameter, String... moreParameters) {
        List<String> parameters = new ArrayList<>(1 + moreParameters.length);
        parameters.add(firstParameter);
        Collections.addAll(parameters, moreParameters);
        return sharding(parameters);
    }

    /**
     * 按序号指定部分或全部分片参数。
     *
     * @param shardCount 分片总数
     * @param shardParameters 序号与参数的映射
     * @return 只读的静态分片规格
     * @throws IllegalArgumentException 数量小于 1 或序号越界
     */
    public static WindJobDispatch sharding(int shardCount, Map<Integer, String> shardParameters) {
        return new WindJobDispatch(DispatchMode.SHARDING, shardCount, shardParameters);
    }

    /**
     * 用逗号分隔的序号映射表达式配置静态分片参数。
     *
     * @param shardCount          分片总数
     * @param shardParametersExpr 形如 {@code 0=east,1=west} 的表达式，空白表示无分片参数映射
     * @return 静态分片规格
     * @throws IllegalArgumentException 分片数量、序号范围或映射表达式格式不合法
     */
    public static WindJobDispatch sharding(int shardCount, String shardParametersExpr) {
        if (shardParametersExpr.isBlank()) {
            return sharding(shardCount);
        }
        Map<Integer, String> parsed = new LinkedHashMap<>();
        String[] pairs = shardParametersExpr.split(",");
        for (String pair : pairs) {
            String trimmed = pair.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int eq = trimmed.indexOf('=');
            if (eq <= 0 || eq == trimmed.length() - 1) {
                throw new IllegalArgumentException("分片参数表达式片段格式非法: '" + trimmed + "'");
            }
            int index = Integer.parseInt(trimmed.substring(0, eq).trim());
            String parameter = trimmed.substring(eq + 1).trim();
            parsed.put(index, parameter);
        }
        return new WindJobDispatch(DispatchMode.SHARDING, shardCount, parsed);
    }

    /**
     * 判断本拓扑能否改派到其他进程。
     *
     * @return 单机或静态分片时为 true
     */
    public boolean supportsFailover() {
        return mode != DispatchMode.BROADCAST;
    }

    /**
     * 在运行创建时规划全部分片。广播按首次出现的进程顺序去重。
     *
     * @param onlineWorkerIds 支持该处理器的在线进程，仅广播使用
     * @return 静态规划结果或各进程的定向分片，无在线进程时广播返回空列表
     */
    public List<PlannedSlice> planSlices(List<String> onlineWorkerIds) {
        return switch (mode) {
            case STANDALONE -> List.of(new PlannedSlice(WindJobShard.SINGLE, null));
            case SHARDING -> {
                int total = shardCount != null ? shardCount : 1;
                List<PlannedSlice> slices = new ArrayList<>(total);
                for (int i = 0; i < total; i++) {
                    slices.add(new PlannedSlice(WindJobShard.of(i, total, shardParameters.get(i)), null));
                }
                yield List.copyOf(slices);
            }
            case BROADCAST -> {
                List<String> distinctWorkers = onlineWorkerIds.stream().distinct().toList();
                int total = distinctWorkers.size();
                List<PlannedSlice> slices = new ArrayList<>(total);
                for (int i = 0; i < total; i++) {
                    slices.add(new PlannedSlice(WindJobShard.of(i, total, null), distinctWorkers.get(i)));
                }
                yield List.copyOf(slices);
            }
        };
    }

    /**
     * 运行创建时冻结的分片与目标。
     *
     * @param shard 运行规划的逻辑分片切片
     * @param targetWorkerId 广播专属的目标进程，其他模式为空
     */
    public record PlannedSlice(
            WindJobShard shard,
            @Nullable String targetWorkerId
    ) {
    }
}
