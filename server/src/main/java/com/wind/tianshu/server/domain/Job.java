package com.wind.tianshu.server.domain;

import com.wind.tianshu.core.client.WindJobView;
import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.enums.OverlapPolicy;
import com.wind.tianshu.server.spi.WindJobTriggerStrategy;
import com.wind.tianshu.server.spi.WindJobTriggerStrategy.TriggerEvaluation;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;

/**
 * 作业定义与计划游标领域实体。只有定义变化才推进配置版本，计划到期扫描独立比较原计划时间点。
 *
 * @param key               应用内唯一作业身份
 * @param definition        当前生效的调度定义
 * @param version           从 1 开始的配置版本
 * @param nextTriggerAt     下次计划触发时刻，为空时不参与自动到期扫描
 * @param bufferedTriggerAt 重叠策略为 {@code BUFFER_ONE} 时保留的最近待补发计划触发时刻
 */
@NullMarked
public record Job(JobKey key, WindJobDefinition definition, long version,
                  @Nullable Instant nextTriggerAt, @Nullable Instant bufferedTriggerAt) {

    public Job {
        if (!key.jobCode().equals(definition.jobCode()) || version < 1) {
            throw new IllegalArgumentException("作业身份或版本不合法");
        }
        if (!definition.enabled() && (nextTriggerAt != null || bufferedTriggerAt != null)) {
            throw new IllegalArgumentException("停用的作业不能保留计划");
        }
    }

    /**
     * 根据新定义初始化计划游标，停用或完成驱动型作业存在在途运行时冻结下次计划。
     *
     * @param key        作业身份
     * @param definition 已归一化的调度定义
     * @param version    此次写入的配置版本
     * @param running    当前是否已有在途运行
     * @param strategy   触发计算策略
     * @param now        权威当前时刻
     * @return 无缓冲积压的新作业配置
     * @throws IllegalArgumentException 不支持该触发器类型或触发表达式非法
     */
    public static Job configure(JobKey key, WindJobDefinition definition, long version, boolean running,
                                WindJobTriggerStrategy strategy, Instant now) {
        strategy.validate(definition.trigger());
        Instant next = null;
        boolean awaitingCompletion = running && strategy.isCompletionBased(definition.trigger());
        if (definition.enabled() && !awaitingCompletion) {
            next = strategy.nextTriggerTime(definition.trigger(), now);
        }
        return new Job(key, definition, version, next, null);
    }

    /**
     * 评估一次计划到期点：错过补偿裁决先于重叠裁决，多次重叠仅保留最新一个待补发计划时刻。
     *
     * @param strategy 触发计算策略
     * @param now      扫描权威时刻
     * @param grace    允许的轮询抖动容忍窗口
     * @param running  当前作业是否存在未结束的运行
     * @return 本轮计划游标推进与待触发计划
     */
    public Plan evaluate(WindJobTriggerStrategy strategy, Instant now, Duration grace, boolean running) {
        TriggerEvaluation due = strategy.evaluateDue(definition.trigger(), nextTriggerAt, now, grace);
        Instant fire = due.shouldFire() ? due.scheduledAt() : null;
        Instant buffer = bufferedTriggerAt;
        OverlapPolicy overlap = definition.trigger().overlapPolicy();
        if (fire != null && running && overlap != OverlapPolicy.ALLOW) {
            if (overlap == OverlapPolicy.BUFFER_ONE) {
                buffer = fire;
            }
            fire = null;
        }
        return new Plan(due.nextTriggerAt(), buffer, fire);
    }

    /**
     * 作业最后一个在途运行收口后优先补发缓冲计划点，否则按完成时刻推进完成驱动型计划。
     *
     * @param strategy 触发计算策略
     * @param now      完成权威时刻
     * @return 应写回的后续计划，无需变更时返回 {@code null}
     */
    public @Nullable Plan afterCompletion(WindJobTriggerStrategy strategy, Instant now) {
        if (!definition.enabled()) {
            return null;
        }
        if (bufferedTriggerAt != null) {
            return new Plan(nextTriggerAt, null, bufferedTriggerAt);
        }
        if (strategy.isCompletionBased(definition.trigger())) {
            return new Plan(strategy.nextTriggerTime(definition.trigger(), now), null, null);
        }
        return null;
    }

    /**
     * 投影为对外只读的作业状态视图。
     *
     * @return 作业管理状态视图
     */
    public WindJobView view() {
        return new WindJobView(key.appCode(), definition, version, nextTriggerAt, bufferedTriggerAt);
    }

    /**
     * 同一事务内原子写回的计划游标推进结果（{@code scheduledAt} 为空表示仅推进游标不创建新运行）。
     *
     * @param nextTriggerAt     更新后的下次计划触发时刻
     * @param bufferedTriggerAt 更新后的缓冲待补发计划触发时刻
     * @param scheduledAt       本轮立即触发创建运行的计划时间窗基准
     */
    public record Plan(@Nullable Instant nextTriggerAt, @Nullable Instant bufferedTriggerAt,
                       @Nullable Instant scheduledAt) {
    }
}
