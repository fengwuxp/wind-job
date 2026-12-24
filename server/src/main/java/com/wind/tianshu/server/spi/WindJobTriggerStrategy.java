package com.wind.tianshu.server.spi;

import com.wind.tianshu.core.definition.WindJobTrigger;
import com.wind.tianshu.core.enums.MisfirePolicy;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 服务端作业计划时间推演算法策略扩展点（SPI）。
 *
 * <p>职责与边界：
 * <ul>
 *   <li>根据作业定义上的声明式触发规格（{@link WindJobTrigger}）完成表达式合法性校验、下一计划点推演以及停机积压窗口合并（Misfire 裁决）；</li>
 *   <li>作为无状态的纯时间计算算法（Strategy），严禁在实现中读写调度数据库或直接读取本机系统时钟，所有时间基准必须由调用方通过 {@code WindAuthoritativeClock} 传入；</li>
 *   <li>实现类必须保证线程安全；高频触发器扩展应覆写 {@link #evaluateDue} 直接跳跃定位最近到期点，避免长停机恢复后逐周期空转回放。</li>
 * </ul>
 */
@NullMarked
public interface WindJobTriggerStrategy {

    /**
     * 声明本策略是否可识别并解析指定的触发器类型。
     *
     * @param triggerType 作业定义中的触发类型标识
     * @return 支持解析时返回 {@code true}
     */
    boolean supports(String triggerType);

    /**
     * 在作业创建或更新落库前校验触发表达式合法性。
     *
     * @param trigger 本策略支持的触发规格
     * @throws IllegalArgumentException 触发规格不合法或类型不受支持
     */
    void validate(WindJobTrigger trigger);

    /**
     * 从给定游标基准点推演下一次计划触发时刻（返回非空结果时必须严格晚于 {@code cursor}）。
     *
     * @param trigger 已校验的触发规格
     * @param cursor  计划基准点（完成驱动型使用前次运行完成时刻）
     * @return 下一个计划触发时刻，无后续自动计划时返回 {@code null}
     */
    @Nullable Instant nextTriggerTime(WindJobTrigger trigger, Instant cursor);

    /**
     * 判断该触发类型是否属于必须等待前次运行全部完成后才能计算下次计划的完成驱动型（如 {@code FIXED_DELAY}）。
     *
     * @param trigger 待判断的触发规格
     * @return 完成驱动型返回 {@code true}，时间线驱动型默认返回 {@code false}
     */
    default boolean isCompletionBased(WindJobTrigger trigger) {
        return false;
    }

    /**
     * 评估当前计划点是否到期，并将停机期间积压的多个历史到期点折叠为最近一次计划点后应用错过策略（{@link MisfirePolicy}）。
     *
     * @param trigger              触发规格
     * @param currentNextTriggerAt 当前持久化的计划触发时间，未安排时为 {@code null}
     * @param now                  集群权威当前时刻
     * @param jitterGrace          允许的常规调度轮询抖动窗口（落后时长小于等于该阈值仍视为准点触发）
     * @return 本轮至多产生一次触发的评估结果及应推进到的下一计划游标
     * @throws IllegalStateException 扩展策略返回未向前推进的时间点
     */
    default TriggerEvaluation evaluateDue(WindJobTrigger trigger, @Nullable Instant currentNextTriggerAt,
                                          Instant now, Duration jitterGrace) {
        if (currentNextTriggerAt == null || currentNextTriggerAt.isAfter(now)) {
            return new TriggerEvaluation(false, null, currentNextTriggerAt);
        }
        if (isCompletionBased(trigger)) {
            return new TriggerEvaluation(true, currentNextTriggerAt, null);
        }
        Instant latest = currentNextTriggerAt;
        Instant next = nextTriggerTime(trigger, latest);
        while (next != null && !next.isAfter(now)) {
            if (!next.isAfter(latest)) {
                throw new IllegalStateException("触发策略未推进计划时间 " + trigger.type());
            }
            latest = next;
            next = nextTriggerTime(trigger, latest);
        }
        if (trigger.misfirePolicy() == MisfirePolicy.SKIP && Duration.between(latest, now).compareTo(jitterGrace) > 0) {
            return new TriggerEvaluation(false, null, next);
        }
        return new TriggerEvaluation(true, latest, next);
    }

    /**
     * 组装包含四个内置触发策略（Cron、固定频率、固定延迟、纯手动）的组合策略，允许自定义扩展优先覆盖同名类型。
     *
     * @param extensions 优先级高于内置策略的自定义扩展实现
     * @return 线程安全的组合触发策略
     */
    static WindJobTriggerStrategy withDefaults(WindJobTriggerStrategy... extensions) {
        List<WindJobTriggerStrategy> strategies = new ArrayList<>();
        Collections.addAll(strategies, extensions);
        strategies.add(new CronTriggerStrategy());
        strategies.add(new FixedRateTriggerStrategy());
        strategies.add(new FixedDelayTriggerStrategy());
        strategies.add(new ManualTriggerStrategy());
        return new CompositeJobTriggerStrategy(strategies);
    }

    /**
     * 单次到期扫描的时间推演结果（即使因 {@code MisfirePolicy.SKIP} 跳过触发，也必须推进 {@code nextTriggerAt}）。
     *
     * @param shouldFire    本轮是否应当触发创建运行
     * @param scheduledAt   本次触发对应的原计划时间窗基准，未触发时为 {@code null}
     * @param nextTriggerAt 推演后应写回作业表的下次计划游标，等待完成或无后续计划时为 {@code null}
     */
    record TriggerEvaluation(boolean shouldFire, @Nullable Instant scheduledAt, @Nullable Instant nextTriggerAt) {
    }
}
