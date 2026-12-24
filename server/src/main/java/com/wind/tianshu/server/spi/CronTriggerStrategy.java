package com.wind.tianshu.server.spi;

import com.wind.tianshu.core.definition.WindJobTrigger;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.scheduling.support.CronExpression;

import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;

/**
 * 基于作业声明时区计算六段 Spring Cron 表达式的内置触发策略。
 * 长时间停机恢复后采用时间区间二分查找直接定位最近到期点，避免高频 Cron 跨年逐秒空转回放。
 */
@NullMarked
public final class CronTriggerStrategy implements WindJobTriggerStrategy {

    @Override
    public boolean supports(String triggerType) {
        return WindJobTrigger.TYPE_CRON.equals(triggerType);
    }

    @Override
    public void validate(WindJobTrigger trigger) {
        CronExpression.parse(trigger.expression());
    }

    @Override
    public @Nullable Instant nextTriggerTime(WindJobTrigger trigger, Instant cursor) {
        ZonedDateTime next = CronExpression.parse(trigger.expression()).next(cursor.atZone(trigger.resolveZoneId()));
        return next == null ? null : next.toInstant();
    }

    @Override
    public TriggerEvaluation evaluateDue(WindJobTrigger trigger, @Nullable Instant currentNextTriggerAt,
                                         Instant now, Duration jitterGrace) {
        Instant latest = currentNextTriggerAt;
        if (latest != null && latest.plusSeconds(1).isBefore(now)) {
            CronExpression expression = CronExpression.parse(trigger.expression());
            Instant upper = now;
            // 只在时间区间内二分逼近，避免高频计划跨过长停机窗口后逐秒推进。
            while (latest.plusSeconds(1).isBefore(upper)) {
                Instant middle = latest.plus(Duration.between(latest, upper).dividedBy(2));
                ZonedDateTime next = expression.next(middle.atZone(trigger.resolveZoneId()));
                if (next == null || next.toInstant().isAfter(now)) {
                    upper = middle;
                } else {
                    latest = next.toInstant();
                }
            }
        }
        return WindJobTriggerStrategy.super.evaluateDue(trigger, latest, now, jitterGrace);
    }
}
