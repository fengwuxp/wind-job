package com.wind.tianshu.server.spi;

import com.wind.tianshu.core.definition.WindJobTrigger;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * 按优先级顺序路由至首个匹配 {@link #supports(String)} 的触发策略组合器。
 */
@NullMarked
public final class CompositeJobTriggerStrategy implements WindJobTriggerStrategy {

    private final List<WindJobTriggerStrategy> delegates;

    /**
     * 冻结有序触发策略列表。
     *
     * @param delegates 按匹配优先级从高到低排列的策略集合
     */
    public CompositeJobTriggerStrategy(List<WindJobTriggerStrategy> delegates) {
        this.delegates = List.copyOf(delegates);
    }

    @Override
    public boolean supports(String triggerType) {
        return delegates.stream().anyMatch(delegate -> delegate.supports(triggerType));
    }

    @Override
    public void validate(WindJobTrigger trigger) {
        resolve(trigger.type()).validate(trigger);
    }

    @Override
    public @Nullable Instant nextTriggerTime(WindJobTrigger trigger, Instant cursor) {
        return resolve(trigger.type()).nextTriggerTime(trigger, cursor);
    }

    @Override
    public boolean isCompletionBased(WindJobTrigger trigger) {
        return resolve(trigger.type()).isCompletionBased(trigger);
    }

    @Override
    public TriggerEvaluation evaluateDue(WindJobTrigger trigger, @Nullable Instant currentNextTriggerAt,
                                         Instant now, Duration jitterGrace) {
        return resolve(trigger.type()).evaluateDue(trigger, currentNextTriggerAt, now, jitterGrace);
    }

    private WindJobTriggerStrategy resolve(String type) {
        for (WindJobTriggerStrategy delegate : delegates) {
            if (delegate.supports(type)) {
                return delegate;
            }
        }
        throw new IllegalArgumentException("不支持的触发类型 " + type);
    }
}
