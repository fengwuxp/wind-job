package com.wind.tianshu.core;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.Map;
import java.util.function.BooleanSupplier;

/**
 * 单次分片执行的只读业务上下文。
 *
 * <p>职责与契约边界：
 * <ul>
 *   <li>向业务处理器暴露稳定的作业身份（{@link #getJobCode()}）、运行身份（{@link #getRunId()}）、
 *       计划时间窗基准（{@link #getScheduledAt()}）、分片拓扑（{@link #getShard()}）及合并后的业务参数；</li>
 *   <li>重试或故障转移时 {@code runId}、{@code scheduledAt} 与 {@code shard} 保持不变，业务可组合三者构造幂等键；</li>
 *   <li>不暴露底层租约围栏或尝试代次等调度基础设施细节；处理器应在批处理或循环安全点检查 {@link #isStopRequested()} 协作退出。</li>
 * </ul>
 */
@NullMarked
public interface WindJobContext {

    /**
     * 获取本次执行所属的作业编码。
     *
     * @return 应用内唯一的作业编码（一码多配场景下可能与处理器名称不同）
     */
    String getJobCode();

    /**
     * 获取本次运行的全局唯一标识（同一运行下的所有分片及重试尝试共享同一 {@code runId}）。
     *
     * @return 运行唯一标识
     */
    String getRunId();

    /**
     * 获取本次运行的计划触发时刻（推荐作为增量查询或账期计算的业务时间窗基准，重试与重跑保持原计划时刻不变）。
     *
     * @return 计划触发时刻（可能早于实际领取执行时刻）
     */
    Instant getScheduledAt();

    /**
     * 获取分配给当前执行线程的逻辑分片切片。
     *
     * @return 分片序号、总片数与分片参数快照；单机模式固定返回 {@link WindJobShard#SINGLE}
     */
    WindJobShard getShard();

    /**
     * 获取本次运行最终生效的只读参数快照（手动触发动态参数已按同名键覆盖作业默认参数）。
     *
     * @return 不可变业务参数映射
     */
    Map<String, Object> getParameters();

    /**
     * 判断当前分片执行是否已收到协作停止信号。
     *
     * <p>当发生人工取消运行、单次执行超时、Worker 失联自围栏或进程优雅停机排空时返回 {@code true}。
     * 业务代码应在批次边界或循环安全点主动检查并尽快退出。
     *
     * @return 已请求停止时返回 {@code true}
     */
    default boolean isStopRequested() {
        return false;
    }

    /**
     * 按参数名读取可选参数。
     *
     * @param <T>  调用方期望的参数类型
     * @param name 参数名
     * @return 参数值，不存在时返回 {@code null}
     */
    default <T> @Nullable T getParameter(String name) {
        return getParameter(name, (T) null);
    }

    /**
     * 按参数名与目标类型安全读取可选参数，自动兼容 JSON 反序列化后的常见数值类型差异（如 {@code Integer} 转 {@code Long} 或 {@code BigDecimal}）。
     *
     * @param <T>  目标类型
     * @param name 参数名
     * @param type 目标类型 Class（支持基础数值包装类、{@code BigDecimal}、{@code BigInteger}、{@code String}、{@code Boolean} 及对象类型）
     * @return 转换后的参数值，不存在时返回 {@code null}
     * @throws IllegalArgumentException 参数存在但类型不兼容或发生精度损失、数值溢出
     */
    default <T> @Nullable T getParameter(String name, Class<T> type) {
        Object value = getParameters().get(name);
        if (value == null) {
            return null;
        }
        return WindJobParameterConversions.convert(name, value, type);
    }

    /**
     * 按参数名读取参数，缺失时返回默认值；当默认值为标准标量类型（数值、布尔、字符串）时自动按默认值类型做无损兼容转换。
     *
     * @param <T>          参数目标类型
     * @param name         参数名
     * @param defaultValue 参数缺失时返回的默认值，可空
     * @return 解析到的参数值或默认值
     * @throws IllegalArgumentException 参数值与默认值的标量类型不兼容或发生精度损失、数值溢出
     */
    @SuppressWarnings("unchecked")
    default <T> @Nullable T getParameter(String name, @Nullable T defaultValue) {
        Object value = getParameters().get(name);
        if (value == null) {
            return defaultValue;
        }
        if (defaultValue != null && WindJobParameterConversions.isScalarType(defaultValue.getClass())) {
            Class<T> targetType = (Class<T>) defaultValue.getClass();
            return WindJobParameterConversions.convert(name, value, targetType);
        }
        return (T) value;
    }

    /**
     * 读取必填参数，不存在时立即抛出异常。
     *
     * @param <T>  调用方期望的参数类型
     * @param name 参数名
     * @return 非空参数值
     * @throws IllegalArgumentException 缺少指定参数
     */
    @SuppressWarnings("unchecked")
    default <T> T requireParameter(String name) {
        Object value = getParameters().get(name);
        if (value == null) {
            throw new IllegalArgumentException("缺少必填作业参数: " + name);
        }
        return (T) value;
    }

    /**
     * 按目标类型安全读取必填参数，兼容 JSON 反序列化的数值类型差异并在缺失或类型不匹配时快速失败。
     *
     * @param <T>  目标类型
     * @param name 参数名
     * @param type 目标类型 Class
     * @return 非空且类型匹配的参数值
     * @throws IllegalArgumentException 缺少指定参数、类型不兼容或发生精度损失、数值溢出
     */
    default <T> T requireParameter(String name, Class<T> type) {
        @Nullable T value = getParameter(name, type);
        if (value == null) {
            throw new IllegalArgumentException("缺少必填作业参数: " + name);
        }
        return value;
    }

    /**
     * 创建用于本地单元测试的单机执行上下文。
     *
     * @param jobCode    作业编码
     * @param parameters 本次执行的业务参数
     * @return 无停止信号的单机上下文
     */
    static WindJobContext single(String jobCode, Map<String, Object> parameters) {
        return builder(jobCode).parameters(parameters).build();
    }

    /**
     * 创建用于本地单元测试的分片执行上下文。
     *
     * @param jobCode   作业编码
     * @param index     零基分片序号
     * @param total     分片总数
     * @param parameter 当前分片绑定的映射参数，可空
     * @return 无停止信号的分片上下文
     * @throws IllegalArgumentException 总片数小于 1 或序号越界
     */
    static WindJobContext sharded(String jobCode, int index, int total, @Nullable String parameter) {
        return builder(jobCode)
                .shard(WindJobShard.of(index, total, parameter))
                .build();
    }

    /**
     * 创建带完整运行身份、计划时刻与动态停止信号源的上下文构建器。
     *
     * @param jobCode 作业编码
     * @return 上下文构建器
     */
    static Builder builder(String jobCode) {
        return new Builder(jobCode);
    }

    /**
     * 单次分片执行上下文构建器（默认值便于本地单测，Worker 运行时注入实际运行身份、计划时刻与停止信号）。
     */
    final class Builder {

        private final String jobCode;
        private String runId = "test-run";
        private Instant scheduledAt = Instant.EPOCH;
        private WindJobShard shard = WindJobShard.SINGLE;
        private Map<String, Object> parameters = Map.of();
        private BooleanSupplier stopSignal = () -> false;

        private Builder(String jobCode) {
            this.jobCode = jobCode;
        }

        /**
         * 指定本次执行所属的运行唯一标识。
         *
         * @param runId 同一次触发共享的运行标识
         * @return 当前构建器
         */
        public Builder runId(String runId) {
            this.runId = runId;
            return this;
        }

        /**
         * 指定本次运行的计划触发时刻（业务时间窗基准）。
         *
         * @param scheduledAt 运行的计划时刻
         * @return 当前构建器
         */
        public Builder scheduledAt(Instant scheduledAt) {
            this.scheduledAt = scheduledAt;
            return this;
        }

        /**
         * 指定当前执行线程分配到的逻辑分片切片。
         *
         * @param shard 运行创建时规划的分片
         * @return 当前构建器
         */
        public Builder shard(WindJobShard shard) {
            this.shard = shard;
            return this;
        }

        /**
         * 传入本次运行的合并业务参数，构建时防御性复制为只读快照。
         *
         * @param parameters 合并后的业务参数映射
         * @return 当前构建器
         */
        public Builder parameters(Map<String, Object> parameters) {
            this.parameters = parameters;
            return this;
        }

        /**
         * 接入运行时动态协作停止信号源。
         *
         * @param stopSignal 允许跨线程实时读取的布尔信号源
         * @return 当前构建器
         */
        public Builder stopSignal(BooleanSupplier stopSignal) {
            this.stopSignal = stopSignal;
            return this;
        }

        /**
         * 冻结输入快照并返回只读执行上下文实例。
         *
         * @return 单次分片执行的只读上下文
         * @throws IllegalArgumentException 作业编码为空白或超过 256 字符
         */
        public WindJobContext build() {
            return new DefaultWindJobContext(jobCode, runId, scheduledAt, shard, parameters, stopSignal);
        }
    }
}

/**
 * 构建时冻结业务输入、按调用实时读取停止信号的默认上下文实现（包级私有，不向外暴露实现类型）。
 */
@NullMarked
final class DefaultWindJobContext implements WindJobContext {

    private final String jobCode;
    private final String runId;
    private final Instant scheduledAt;
    private final WindJobShard shard;
    private final Map<String, Object> parameters;
    private final BooleanSupplier stopSignal;

    DefaultWindJobContext(String jobCode, String runId, Instant scheduledAt, WindJobShard shard,
                          Map<String, Object> parameters, BooleanSupplier stopSignal) {
        if (jobCode.isBlank() || jobCode.codePointCount(0, jobCode.length()) > 256) {
            throw new IllegalArgumentException("jobCode 不能为空白或超过 256 字符");
        }
        this.jobCode = jobCode;
        this.runId = runId;
        this.scheduledAt = scheduledAt;
        this.shard = shard;
        this.parameters = Map.copyOf(parameters);
        this.stopSignal = stopSignal;
    }

    @Override
    public String getJobCode() {
        return jobCode;
    }

    @Override
    public String getRunId() {
        return runId;
    }

    @Override
    public Instant getScheduledAt() {
        return scheduledAt;
    }

    @Override
    public WindJobShard getShard() {
        return shard;
    }

    @Override
    public Map<String, Object> getParameters() {
        return parameters;
    }

    @Override
    public boolean isStopRequested() {
        return stopSignal.getAsBoolean();
    }
}

/**
 * 作业参数标量无损转换辅助器，屏蔽 JSON 反序列化将小整数解析为 {@link Integer} 导致的跨数值类型强转异常。
 */
@NullMarked
final class WindJobParameterConversions {

    private WindJobParameterConversions() {
    }

    static boolean isScalarType(Class<?> type) {
        return Number.class.isAssignableFrom(type)
                || type == Boolean.class
                || type == String.class;
    }

    @SuppressWarnings("unchecked")
    static <T> T convert(String name, Object value, Class<T> rawType) {
        Class<?> targetType = boxPrimitive(rawType);
        if (targetType.isInstance(value)) {
            return (T) value;
        }
        if (targetType == String.class && value instanceof CharSequence text) {
            return (T) text.toString();
        }
        if (value instanceof Number number && Number.class.isAssignableFrom(targetType)) {
            return (T) convertNumber(name, number, targetType);
        }
        throw new IllegalArgumentException("作业参数 '" + name + "' 类型不匹配，期望 "
                + targetType.getSimpleName() + "，实际为 " + value.getClass().getSimpleName());
    }

    private static Class<?> boxPrimitive(Class<?> type) {
        if (!type.isPrimitive()) {
            return type;
        }
        if (type == long.class) {
            return Long.class;
        }
        if (type == int.class) {
            return Integer.class;
        }
        if (type == double.class) {
            return Double.class;
        }
        if (type == float.class) {
            return Float.class;
        }
        if (type == boolean.class) {
            return Boolean.class;
        }
        if (type == short.class) {
            return Short.class;
        }
        if (type == byte.class) {
            return Byte.class;
        }
        if (type == char.class) {
            return Character.class;
        }
        return type;
    }

    private static Number convertNumber(String name, Number number, Class<?> targetType) {
        BigDecimal decimal = toBigDecimal(number);
        try {
            if (targetType == Long.class) {
                return decimal.longValueExact();
            }
            if (targetType == Integer.class) {
                return decimal.intValueExact();
            }
            if (targetType == Short.class) {
                return decimal.shortValueExact();
            }
            if (targetType == Byte.class) {
                return decimal.byteValueExact();
            }
            if (targetType == BigInteger.class) {
                return decimal.toBigIntegerExact();
            }
            if (targetType == BigDecimal.class) {
                return decimal;
            }
            if (targetType == Double.class) {
                return number.doubleValue();
            }
            if (targetType == Float.class) {
                return number.floatValue();
            }
        } catch (ArithmeticException ex) {
            throw new IllegalArgumentException("作业参数 '" + name + "' 数值溢出或存在小数精度损失: " + number, ex);
        }
        throw new IllegalArgumentException("不支持的目标数值参数类型: " + targetType.getName());
    }

    private static BigDecimal toBigDecimal(Number number) {
        if (number instanceof BigDecimal bd) {
            return bd;
        }
        if (number instanceof BigInteger bi) {
            return new BigDecimal(bi);
        }
        if (number instanceof Long || number instanceof Integer || number instanceof Short || number instanceof Byte) {
            return BigDecimal.valueOf(number.longValue());
        }
        return new BigDecimal(number.toString());
    }
}
