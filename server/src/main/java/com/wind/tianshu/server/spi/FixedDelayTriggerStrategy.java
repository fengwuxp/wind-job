package com.wind.tianshu.server.spi;

import com.wind.tianshu.core.definition.WindJobTrigger;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 以上一次运行全部完成的时刻为基准延迟固定时长触发的内置策略（在途运行期间不预排下一计划点）。
 */
@NullMarked
public final class FixedDelayTriggerStrategy implements WindJobTriggerStrategy {

    @Override
    public boolean supports(String triggerType) {
        return WindJobTrigger.TYPE_FIXED_DELAY.equals(triggerType);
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
    public boolean isCompletionBased(WindJobTrigger trigger) {
        return true;
    }
}
