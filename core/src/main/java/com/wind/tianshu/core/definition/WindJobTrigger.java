package com.wind.tianshu.core.definition;

import com.wind.tianshu.core.enums.MisfirePolicy;
import com.wind.tianshu.core.enums.OverlapPolicy;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.ZoneId;
import java.time.format.DateTimeParseException;

/**
 * 作业计划触发规格值对象。
 *
 * <p>职责与边界：
 * <ul>
 *   <li>完整声明何时自动触发作业（{@code type + expression + zoneId}）以及遇到前次运行未结束（{@link OverlapPolicy}）、
 *       停机错过计划点（{@link MisfirePolicy}）时的治理策略；</li>
 *   <li>{@code overlapPolicy} 仅约束自动计划触发（{@code SCHEDULED}），显式人工触发与重跑不受其阻塞，但活动中的人工或重跑运行会被后续自动计划感知；</li>
 *   <li>{@code type} 采用开放字符串常量设计，既内置支持 {@code CRON / FIXED_RATE / FIXED_DELAY / MANUAL}，也允许服务端通过 {@code WindJobTriggerStrategy} 扩展自定义日程类型。</li>
 * </ul>
 *
 * @param type          触发器类型标识（内置常量或服务端已注册的自定义类型名）
 * @param expression    Cron 表达式、ISO-8601 周期时长字符串，手动触发固定为空串
 * @param zoneId        计划计算使用的 IANA 时区标识，缺省取构造定义时的系统默认时区
 * @param overlapPolicy 前次运行尚未结束而新计划点到达时的重叠处置策略
 * @param misfirePolicy 超过调度抖动容忍窗口错过计划点后的补偿策略
 */
@NullMarked
public record WindJobTrigger(
        String type,
        String expression,
        String zoneId,
        OverlapPolicy overlapPolicy,
        MisfirePolicy misfirePolicy
) {

    public static final String TYPE_CRON = "CRON";
    public static final String TYPE_FIXED_RATE = "FIXED_RATE";
    public static final String TYPE_FIXED_DELAY = "FIXED_DELAY";
    public static final String TYPE_MANUAL = "MANUAL";

    public WindJobTrigger(String type, @Nullable String expression, @Nullable String zoneId,
                          @Nullable OverlapPolicy overlapPolicy, @Nullable MisfirePolicy misfirePolicy) {
        if (type.isBlank()) {
            throw new IllegalArgumentException("触发类型不能为空白");
        }
        if (expression == null) {
            expression = "";
        }
        if (zoneId == null || zoneId.isBlank()) {
            zoneId = ZoneId.systemDefault().getId();
        } else {
            ZoneId.of(zoneId);
        }
        boolean manual = TYPE_MANUAL.equals(type);
        if (manual) {
            if (!expression.isEmpty()) {
                throw new IllegalArgumentException("手动作业不接受计划表达式");
            }
        } else if (expression.isBlank()) {
            throw new IllegalArgumentException("触发规则缺少表达式 " + type);
        } else if (TYPE_FIXED_RATE.equals(type) || TYPE_FIXED_DELAY.equals(type)) {
            parseMillisDuration(expression);
        }
        if (overlapPolicy == null) {
            overlapPolicy = manual ? OverlapPolicy.ALLOW : OverlapPolicy.SKIP;
        }
        if (misfirePolicy == null) {
            misfirePolicy = manual ? MisfirePolicy.SKIP : MisfirePolicy.FIRE_ONCE;
        }
        this.type = type;
        this.expression = expression;
        this.zoneId = zoneId;
        this.overlapPolicy = overlapPolicy;
        this.misfirePolicy = misfirePolicy;
    }

    /**
     * 使用当前系统默认时区。
     *
     * @param cronExpression 服务端校验的 Cron 表达式
     * @return 默认跳过重叠并合并错过触发的计划
     */
    public static WindJobTrigger cron(String cronExpression) {
        return cron(cronExpression, ZoneId.systemDefault());
    }

    /**
     * 为跨时区业务指定计划时区。
     *
     * @param cronExpression 服务端校验的 Cron 表达式
     * @param zone 计划时区
     * @return 按本地时刻匹配的计划
     */
    public static WindJobTrigger cron(String cronExpression, ZoneId zone) {
        return new WindJobTrigger(TYPE_CRON, cronExpression, zone.getId(), OverlapPolicy.SKIP, MisfirePolicy.FIRE_ONCE);
    }

    /**
     * 以相邻计划点的固定间隔触发。
     *
     * @param interval 触发间隔
     * @return 与完成时间无关的计划
     * @throws IllegalArgumentException 间隔非正
     */
    public static WindJobTrigger fixedRate(Duration interval) {
        validatePositiveMillis(interval, "fixedRate interval");
        return new WindJobTrigger(TYPE_FIXED_RATE, interval.toString(), ZoneId.systemDefault().getId(),
                OverlapPolicy.SKIP, MisfirePolicy.FIRE_ONCE);
    }

    /**
     * 上一运行完成后延迟触发。
     *
     * @param delay 完成后的等待时长
     * @return 以完成时间为基准的计划
     * @throws IllegalArgumentException 延迟非正整数毫秒
     */
    public static WindJobTrigger fixedDelay(Duration delay) {
        validatePositiveMillis(delay, "fixedDelay");
        return new WindJobTrigger(TYPE_FIXED_DELAY, delay.toString(), ZoneId.systemDefault().getId(),
                OverlapPolicy.SKIP, MisfirePolicy.FIRE_ONCE);
    }

    /**
     * 关闭计划触发，仅接受外部发起的执行请求。
     *
     * @return 默认允许重叠的手动规格
     */
    public static WindJobTrigger manual() {
        return new WindJobTrigger(TYPE_MANUAL, "", ZoneId.systemDefault().getId(), OverlapPolicy.ALLOW, MisfirePolicy.SKIP);
    }

    /**
     * 声明由服务端扩展策略解析的计划。
     *
     * @param customType 策略识别的触发类型
     * @param expression 对应策略的表达式
     * @return 待服务端验证的自定义计划
     */
    public static WindJobTrigger custom(String customType, String expression) {
        return new WindJobTrigger(customType, expression, ZoneId.systemDefault().getId(),
                OverlapPolicy.SKIP, MisfirePolicy.FIRE_ONCE);
    }

    /**
     * 保留其他计划配置，覆盖重叠策略。
     *
     * @param policy 前次运行尚未结束时的处理方式
     * @return 更新后的计划
     */
    public WindJobTrigger withOverlap(OverlapPolicy policy) {
        return new WindJobTrigger(type, expression, zoneId, policy, misfirePolicy);
    }

    /**
     * 保留其他计划配置，覆盖错过策略。
     *
     * @param policy 错过计划点的处理方式
     * @return 更新后的计划
     */
    public WindJobTrigger withMisfire(MisfirePolicy policy) {
        return new WindJobTrigger(type, expression, zoneId, overlapPolicy, policy);
    }

    /**
     * 按指定时区解释计划。
     *
     * @param zone 计划时区
     * @return 切换时区后的计划
     */
    public WindJobTrigger withZone(ZoneId zone) {
        return new WindJobTrigger(type, expression, zone.getId(), overlapPolicy, misfirePolicy);
    }

    /**
     * 解析计划中冻结的时区标识。
     *
     * @return 计算本地时间所用的时区
     */
    public ZoneId resolveZoneId() {
        return ZoneId.of(zoneId);
    }

    /**
     * 解析固定频率或固定延迟计划中的正整数毫秒周期。
     *
     * @return 至少 1 毫秒的整数毫秒时长
     * @throws IllegalArgumentException 表达式不是可用的正整数毫秒 ISO-8601 时长
     */
    public Duration parseInterval() {
        return parseMillisDuration(expression);
    }

    private static Duration parseMillisDuration(String expression) {
        try {
            Duration period = Duration.parse(expression);
            if (period.toMillis() < 1 || period.getNano() % 1_000_000 != 0) {
                throw new IllegalArgumentException("触发周期必须为正整数毫秒");
            }
            return period;
        } catch (DateTimeParseException | ArithmeticException ex) {
            throw new IllegalArgumentException("触发周期不是可用的 ISO-8601 时长", ex);
        }
    }

    private static void validatePositiveMillis(Duration duration, String name) {
        if (duration.isZero() || duration.isNegative() || duration.toMillis() < 1 || duration.getNano() % 1_000_000 != 0) {
            throw new IllegalArgumentException(name + " 必须为正整数毫秒");
        }
    }
}
