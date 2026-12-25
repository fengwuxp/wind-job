package com.wind.job.core.definition;

import com.wind.job.core.enums.MisfirePolicy;
import com.wind.job.core.enums.OverlapPolicy;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * 作业完整调度规格定义（代码注册、管理客户端与控制台共用的不可变聚合值对象）。
 *
 * <p>职责与快照隔离契约：
 * <ul>
 *   <li>聚合应用内作业身份、目标处理器名、计划触发规格（{@link WindJobTrigger}）、分发拓扑（{@link WindJobDispatch}）、
 *       重试转移方针（{@link WindJobRetryPolicy}）、单次执行超时及默认参数；</li>
 *   <li>配置修改始终生成新的不可变定义并推进作业版本号；已创建的运行（{@code JobRun}）持有创建时刻冻结的定义快照，不受后续配置变更影响。</li>
 * </ul>
 *
 * @param jobCode          应用内唯一作业编码，按 Unicode 码点计最多 256 个字符
 * @param name             控制台展示名称，未指定或空白时默认取 {@code jobCode}
 * @param description      作业业务用途说明
 * @param handlerName      目标处理器声明名，最多 256 个字符，允许多个作业绑定同一处理器实现一码多配
 * @param trigger          计划触发与重叠、错过处置规格
 * @param dispatch         分发拓扑与静态分片规划规格
 * @param retryPolicy      业务失败重试与失联故障转移策略
 * @param executionTimeout 单次分片尝试的正超时时长，为 {@code null} 时表示不限单次执行时长
 * @param parameters       默认业务参数只读映射，手动触发时同名键可被动态参数覆盖
 * @param enabled          是否启用自动计划调度（停用后仍允许显式手动触发）
 */
@NullMarked
public record WindJobDefinition(
        String jobCode,
        String name,
        String description,
        String handlerName,
        WindJobTrigger trigger,
        WindJobDispatch dispatch,
        WindJobRetryPolicy retryPolicy,
        @Nullable Duration executionTimeout,
        Map<String, Object> parameters,
        boolean enabled
) {

    public static final int MAX_NAME_LENGTH = 256;
    public static final int MAX_DESCRIPTION_LENGTH = 4096;
    public static final Duration MAX_EXECUTION_TIMEOUT = Duration.ofDays(365);

    public WindJobDefinition(String jobCode, @Nullable String name, @Nullable String description, String handlerName,
                             WindJobTrigger trigger, @Nullable WindJobDispatch dispatch,
                             @Nullable WindJobRetryPolicy retryPolicy, @Nullable Duration executionTimeout,
                             @Nullable Map<String, Object> parameters, boolean enabled) {
        if (jobCode.isBlank() || jobCode.codePointCount(0, jobCode.length()) > 256) {
            throw new IllegalArgumentException("jobCode 不能为空白或超过 256 字符");
        }
        if (handlerName.isBlank() || handlerName.codePointCount(0, handlerName.length()) > 256) {
            throw new IllegalArgumentException("handlerName 不能为空白或超过 256 字符");
        }
        String resolvedName = name == null || name.isBlank() ? jobCode : name.trim();
        if (resolvedName.codePointCount(0, resolvedName.length()) > MAX_NAME_LENGTH) {
            throw new IllegalArgumentException("作业名称不能超过 " + MAX_NAME_LENGTH + " 字符");
        }
        String resolvedDescription = Objects.requireNonNullElse(description, "");
        if (resolvedDescription.codePointCount(0, resolvedDescription.length()) > MAX_DESCRIPTION_LENGTH) {
            throw new IllegalArgumentException("作业描述不能超过 " + MAX_DESCRIPTION_LENGTH + " 字符");
        }
        // HTTP 直接反序列化作业定义时会绕过构建器，缺失的触发规则不能默认为纯手动。
        if (trigger == null) {
            throw new IllegalArgumentException("缺少作业触发规格 " + jobCode);
        }
        if (executionTimeout != null && (executionTimeout.isZero() || executionTimeout.isNegative()
                || executionTimeout.compareTo(MAX_EXECUTION_TIMEOUT) > 0)) {
            throw new IllegalArgumentException("执行超时时长必须为正且不超过 365 天");
        }
        this.jobCode = jobCode;
        this.name = resolvedName;
        this.description = resolvedDescription;
        this.handlerName = handlerName;
        this.trigger = trigger;
        this.dispatch = Objects.requireNonNullElseGet(dispatch, WindJobDispatch::standalone);
        this.retryPolicy = Objects.requireNonNullElseGet(retryPolicy, WindJobRetryPolicy::defaultFailover);
        this.executionTimeout = executionTimeout;
        this.parameters = parameters == null ? Map.of() : Map.copyOf(parameters);
        this.enabled = enabled;
    }

    /**
     * 切换计划启停状态，保留既有配置。
     *
     * @param enabled 是否启用
     * @return 启停状态更新后的定义
     */
    public WindJobDefinition withEnabled(boolean enabled) {
        return new WindJobDefinition(jobCode, name, description, handlerName, trigger, dispatch, retryPolicy,
                executionTimeout, parameters, enabled);
    }

    /**
     * 为可复用的处理器配置独立作业。
     *
     * @param jobCode 应用内唯一作业编码
     * @param handlerName 已注册的处理器名称
     * @return 独立的定义构建器
     */
    public static Builder builder(String jobCode, String handlerName) {
        return new Builder(jobCode, handlerName);
    }

    /**
     * 创建与处理器同名的作业。
     *
     * @param jobAndHandlerName 同时用作作业编码与处理器名称
     * @return 独立的定义构建器
     */
    public static Builder builder(String jobAndHandlerName) {
        return new Builder(jobAndHandlerName, jobAndHandlerName);
    }

    /**
     * 仅限单线程组装定义。显式配置的重叠、错过和转移策略优先于对应规格的默认值，与调用顺序无关。
     */
    public static final class Builder {

        private String jobCode;
        private final String handlerName;
        private @Nullable String name;
        private String description = "";
        private @Nullable WindJobTrigger trigger;
        private @Nullable OverlapPolicy overlapOverride;
        private @Nullable MisfirePolicy misfireOverride;
        private @Nullable Boolean failoverOverride;
        private WindJobDispatch dispatch = WindJobDispatch.standalone();
        private WindJobRetryPolicy retryPolicy = WindJobRetryPolicy.defaultFailover();
        private @Nullable Duration executionTimeout;
        private final Map<String, Object> parameters = new LinkedHashMap<>();
        private boolean enabled = true;

        private Builder(String jobCode, String handlerName) {
            this.jobCode = jobCode;
            this.handlerName = handlerName;
        }

        /**
         * 覆盖默认作业编码，保持处理器名称不变。
         *
         * @param jobCode 应用内唯一编码
         * @return 当前构建器
         */
        public Builder jobCode(String jobCode) {
            this.jobCode = jobCode;
            return this;
        }

        /**
         * 指定控制台使用的展示名。
         *
         * @param name 展示名，空白时使用作业编码
         * @return 当前构建器
         */
        public Builder name(String name) {
            this.name = name;
            return this;
        }

        /**
         * 补充作业用途。
         *
         * @param description 展示说明
         * @return 当前构建器
         */
        public Builder description(String description) {
            this.description = description;
            return this;
        }

        /**
         * 指定完整触发规则，允许服务端扩展类型。
         *
         * @param trigger 触发规格
         * @return 当前构建器
         */
        public Builder trigger(WindJobTrigger trigger) {
            this.trigger = trigger;
            return this;
        }

        /**
         * 使用系统默认时区解释 Cron 计划。
         *
         * @param cronExpression 服务端解析的 Cron 表达式
         * @return 当前构建器
         */
        public Builder cron(String cronExpression) {
            this.trigger = WindJobTrigger.cron(cronExpression);
            return this;
        }

        /**
         * 按指定时区计算 Cron 计划。
         *
         * @param cronExpression 服务端解析的 Cron 表达式
         * @param zone 计划时区
         * @return 当前构建器
         */
        public Builder cron(String cronExpression, ZoneId zone) {
            this.trigger = WindJobTrigger.cron(cronExpression, zone);
            return this;
        }

        /**
         * 按固定计划间隔触发。
         *
         * @param interval 相邻计划点之间的正时长
         * @return 当前构建器
         * @throws IllegalArgumentException 间隔非正
         */
        public Builder fixedRate(Duration interval) {
            this.trigger = WindJobTrigger.fixedRate(interval);
            return this;
        }

        /**
         * 以上次运行结束时刻为基准推迟下次执行。
         *
         * @param delay 完成后等待的正时长
         * @return 当前构建器
         * @throws IllegalArgumentException 延迟非正
         */
        public Builder fixedDelay(Duration delay) {
            this.trigger = WindJobTrigger.fixedDelay(delay);
            return this;
        }

        /**
         * 仅接受手动触发，不生成计划点。
         *
         * @return 当前构建器
         */
        public Builder manual() {
            this.trigger = WindJobTrigger.manual();
            return this;
        }

        /**
         * 覆盖触发规格中的重叠策略。
         *
         * @param overlapPolicy 已有活动运行时的处理方式
         * @return 当前构建器
         */
        public Builder overlap(OverlapPolicy overlapPolicy) {
            this.overlapOverride = overlapPolicy;
            return this;
        }

        /**
         * 覆盖触发规格中的错过策略。
         *
         * @param misfirePolicy 计划迟到超出容忍窗口时的处理方式
         * @return 当前构建器
         */
        public Builder misfire(MisfirePolicy misfirePolicy) {
            this.misfireOverride = misfirePolicy;
            return this;
        }

        /**
         * 指定完整分发规则。
         *
         * @param dispatch 分片规划规格
         * @return 当前构建器
         */
        public Builder dispatch(WindJobDispatch dispatch) {
            this.dispatch = dispatch;
            return this;
        }

        /**
         * 每次运行仅规划一片。
         *
         * @return 当前构建器
         */
        public Builder standalone() {
            this.dispatch = WindJobDispatch.standalone();
            return this;
        }

        /**
         * 按当前在线节点快照定向广播。
         *
         * @return 当前构建器
         */
        public Builder broadcast() {
            this.dispatch = WindJobDispatch.broadcast();
            return this;
        }

        /**
         * 按固定数量分片。
         *
         * @param shardCount 分片总数
         * @return 当前构建器
         * @throws IllegalArgumentException 分片数量小于 1
         */
        public Builder sharding(int shardCount) {
            this.dispatch = WindJobDispatch.sharding(shardCount);
            return this;
        }

        /**
         * 按可变参数顺序分片，每项对应一片。
         *
         * @param firstParameter 第一片（序号 0）的分片参数
         * @param moreParameters 后续分片的参数
         * @return 当前构建器
         */
        public Builder sharding(String firstParameter, String... moreParameters) {
            this.dispatch = WindJobDispatch.sharding(firstParameter, moreParameters);
            return this;
        }

        /**
         * 按分片参数列表顺序分片。
         *
         * @param shardParameters 非空分片参数列表
         * @return 当前构建器
         * @throws IllegalArgumentException 列表为空或超过上限
         */
        public Builder sharding(List<String> shardParameters) {
            this.dispatch = WindJobDispatch.sharding(shardParameters);
            return this;
        }

        /**
         * 按序号映射表达式配置静态分片参数。
         *
         * @param shardCount          分片总数
         * @param shardParametersExpr 形如 {@code 0=east,1=west} 的表达式
         * @return 当前构建器
         * @throws IllegalArgumentException 数量、序号或表达式不合法
         */
        public Builder sharding(int shardCount, String shardParametersExpr) {
            this.dispatch = WindJobDispatch.sharding(shardCount, shardParametersExpr);
            return this;
        }

        /**
         * 指定分片的业务失败重试与失联转移规则。
         *
         * @param retryPolicy 分片重试策略
         * @return 当前构建器
         */
        public Builder retryPolicy(WindJobRetryPolicy retryPolicy) {
            this.retryPolicy = retryPolicy;
            return this;
        }

        /**
         * 单独覆盖重试策略中的转移开关。
         *
         * @param failover 是否允许非广播分片转移
         * @return 当前构建器
         */
        public Builder failover(boolean failover) {
            this.failoverOverride = failover;
            return this;
        }

        /**
         * 限制每次尝试的执行时间。
         *
         * @param executionTimeout 正时长，空值表示不限
         * @return 当前构建器
         */
        public Builder executionTimeout(@Nullable Duration executionTimeout) {
            this.executionTimeout = executionTimeout;
            return this;
        }

        /**
         * 写入单个默认参数，同名值被替换。
         *
         * @param key 参数名
         * @param value 可序列化的参数值
         * @return 当前构建器
         */
        public Builder parameter(String key, Object value) {
            this.parameters.put(key, value);
            return this;
        }

        /**
         * 合并默认参数，传入值优先。
         *
         * @param parameters 待合并的业务参数
         * @return 当前构建器
         */
        public Builder parameters(Map<String, Object> parameters) {
            this.parameters.putAll(parameters);
            return this;
        }

        /**
         * 设置是否参与计划调度。
         *
         * @param enabled 初始启用状态，默认开启
         * @return 当前构建器
         */
        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        /**
         * 合并显式策略并冻结作业配置。
         *
         * @return 不受构建器后续修改影响的定义
         * @throws IllegalArgumentException 缺少触发规则、标识无效或超时非正
         */
        public WindJobDefinition build() {
            if (trigger == null) {
                throw new IllegalArgumentException("缺少作业触发规格 " + jobCode);
            }
            WindJobTrigger effectiveTrigger = trigger;
            if (overlapOverride != null) {
                effectiveTrigger = effectiveTrigger.withOverlap(overlapOverride);
            }
            if (misfireOverride != null) {
                effectiveTrigger = effectiveTrigger.withMisfire(misfireOverride);
            }
            WindJobRetryPolicy effectiveRetry = retryPolicy;
            if (failoverOverride != null) {
                effectiveRetry = retryPolicy.withFailover(failoverOverride);
            }
            return new WindJobDefinition(jobCode, name, description, handlerName, effectiveTrigger, dispatch,
                    effectiveRetry, executionTimeout, parameters, enabled);
        }
    }
}
