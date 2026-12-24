package com.wind.tianshu.server.spi;

import com.wind.tianshu.core.definition.WindJobTrigger;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;

/**
 * 按相邻计划时间点固定间隔推进的内置触发策略（错过周期通过算术跳跃一步折叠，不改变后续计划相位）。
 */
@NullMarked
public final class FixedRateTriggerStrategy implements WindJobTriggerStrategy {

    @Override
    public boolean supports(String triggerType) {
        return WindJobTrigger.TYPE_FIXED_RATE.equals(triggerType);
    }

    @Override
    public void validate(WindJobTrigger trigger) {
        trigger.parseInterval();
    }

    @Override
    public Instant nextTriggerTime(WindJobTrigger trigger, Instant cursor) {
        return cursor.plus(trigger.parseInterval());
    }

    @Override
    public TriggerEvaluation evaluateDue(WindJobTrigger trigger, @Nullable Instant currentNextTriggerAt,
                                         Instant now, Duration jitterGrace) {
        Instant latest = currentNextTriggerAt;
        if (latest != null && now.isAfter(latest)) {
            Duration period = trigger.parseInterval();
            long elapsedPeriods = Duration.between(latest, now).dividedBy(period);
            latest = latest.plus(period.multipliedBy(elapsedPeriods));
        }
        return WindJobTriggerStrategy.super.evaluateDue(trigger, latest, now, jitterGrace);
    }
}
