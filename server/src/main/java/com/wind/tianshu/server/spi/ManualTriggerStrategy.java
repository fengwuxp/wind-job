package com.wind.tianshu.server.spi;

import com.wind.tianshu.core.definition.WindJobTrigger;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * 仅响应外部管理命令或客户端显式触发的纯手动作业策略（自动到期扫描中始终无下一计划点）。
 */
@NullMarked
public final class ManualTriggerStrategy implements WindJobTriggerStrategy {

    @Override
    public boolean supports(String triggerType) {
        return WindJobTrigger.TYPE_MANUAL.equals(triggerType);
    }

    @Override
    public void validate(WindJobTrigger trigger) {
        if (!supports(trigger.type())) {
            throw new IllegalArgumentException("不支持的触发类型 " + trigger.type());
        }
    }

    @Override
    public @Nullable Instant nextTriggerTime(WindJobTrigger trigger, Instant cursor) {
        return null;
    }
}
