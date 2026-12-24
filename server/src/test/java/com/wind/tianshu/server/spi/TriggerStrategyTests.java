package com.wind.tianshu.server.spi;

import com.wind.tianshu.core.definition.WindJobTrigger;
import com.wind.tianshu.core.enums.MisfirePolicy;
import com.wind.tianshu.server.spi.WindJobTriggerStrategy.TriggerEvaluation;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TriggerStrategyTests {

    private static final Instant FIRST = Instant.parse("2025-01-01T00:00:00Z");

    private static final Duration GRACE = Duration.ofSeconds(30);

    private final WindJobTriggerStrategy strategy = WindJobTriggerStrategy.withDefaults();

    @Test
    void testCronSkipsYearsOfMissedSlotsWithoutReplayingStaleBatches() {
        WindJobTrigger trigger = WindJobTrigger.cron("*/5 * * * * ?", ZoneId.of("Asia/Shanghai"));
        Instant latest = Instant.parse("2028-02-29T15:59:55Z");
        TriggerEvaluation result = strategy.evaluateDue(trigger, FIRST, latest.plusSeconds(4), GRACE);
        assertTrue(result.shouldFire());
        assertEquals(latest, result.scheduledAt());
        assertEquals(latest.plusSeconds(5), result.nextTriggerAt());
    }

    @Test
    void testFixedRateRetainsOriginalPhaseAfterMoreThanOneHundredThousandTicks() {
        WindJobTrigger trigger = WindJobTrigger.fixedRate(Duration.ofMillis(3));
        Instant latest = FIRST.plus(Duration.ofDays(100));
        TriggerEvaluation result = strategy.evaluateDue(trigger, FIRST, latest.plusMillis(2), GRACE);
        assertEquals(latest, result.scheduledAt());
        assertEquals(latest.plusMillis(3), result.nextTriggerAt());
    }

    @Test
    void testInvalidOrUnrepresentableIntervalsAreRejectedBeforeScheduling() {
        assertThrows(IllegalArgumentException.class,
                () -> WindJobTrigger.custom(WindJobTrigger.TYPE_FIXED_DELAY, "invalid"));
        assertThrows(IllegalArgumentException.class,
                () -> WindJobTrigger.custom(WindJobTrigger.TYPE_FIXED_RATE, "PT0.0001S"));
    }

    @Test
    void testSkipUsesLatestSlotAndIncludesGraceBoundary() {
        WindJobTrigger trigger = WindJobTrigger.cron("0 0 8 * * ?", ZoneId.of("Asia/Shanghai"))
                .withMisfire(MisfirePolicy.SKIP);
        Instant latest = FIRST.plus(Duration.ofDays(9));
        TriggerEvaluation onTime = strategy.evaluateDue(trigger, FIRST, latest.plus(GRACE), GRACE);
        TriggerEvaluation late = strategy.evaluateDue(trigger, FIRST, latest.plus(GRACE).plusMillis(1), GRACE);

        assertTrue(onTime.shouldFire());
        assertEquals(latest, onTime.scheduledAt());
        assertFalse(late.shouldFire());
        assertNull(late.scheduledAt());
        assertEquals(latest.plus(Duration.ofDays(1)), late.nextTriggerAt());
    }

    @Test
    void testManualAndCompletionBasedTriggersHaveNoFutureSlotDuringExecution() {
        WindJobTrigger manual = WindJobTrigger.manual();
        assertNull(strategy.nextTriggerTime(manual, FIRST));
        assertFalse(strategy.evaluateDue(manual, null, FIRST, GRACE).shouldFire());

        WindJobTrigger delay = WindJobTrigger.fixedDelay(Duration.ofSeconds(8));
        assertTrue(strategy.isCompletionBased(delay));
        assertEquals(new TriggerEvaluation(false, null, FIRST), strategy.evaluateDue(delay, FIRST, FIRST.minusMillis(1), GRACE));
        assertEquals(new TriggerEvaluation(true, FIRST, null), strategy.evaluateDue(delay, FIRST, FIRST.plusSeconds(20), GRACE));
        assertEquals(FIRST.plusSeconds(28), strategy.nextTriggerTime(delay, FIRST.plusSeconds(20)));
    }

    @Test
    void testCustomTriggerIsSelectedAndNonAdvancingScheduleRejected() {
        WindJobTrigger trigger = WindJobTrigger.custom("CUSTOM", "test");
        WindJobTriggerStrategy extension = new WindJobTriggerStrategy() {
            @Override
            public boolean supports(String triggerType) {
                return "CUSTOM".equals(triggerType);
            }

            @Override
            public void validate(WindJobTrigger specification) {
                if (!"test".equals(specification.expression())) {
                    throw new IllegalArgumentException("预期自定义表达式");
                }
            }

            @Override
            public Instant nextTriggerTime(WindJobTrigger specification, Instant cursor) {
                return cursor;
            }
        };
        WindJobTriggerStrategy composite = WindJobTriggerStrategy.withDefaults(extension);
        assertTrue(composite.supports(trigger.type()));
        assertThrows(IllegalArgumentException.class, () -> strategy.validate(trigger));
        assertThrows(IllegalArgumentException.class, () -> composite.validate(WindJobTrigger.custom("CUSTOM", "invalid")));
        assertThrows(IllegalStateException.class, () -> composite.evaluateDue(trigger, FIRST, FIRST, GRACE));
    }
}
