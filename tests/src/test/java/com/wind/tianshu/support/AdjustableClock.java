package com.wind.tianshu.support;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 所有模拟存储实例共享的可控时钟，以确定性时间推进替代等待真实租约到期。
 *
 * @author wuxp
 * @since 2026-10-13
 */
public final class AdjustableClock extends Clock {

    private final AtomicReference<Instant> current;

    private final ZoneId zone;

    public AdjustableClock(Instant initial) {
        this(new AtomicReference<>(initial), ZoneOffset.UTC);
    }

    private AdjustableClock(AtomicReference<Instant> current, ZoneId zone) {
        this.current = current;
        this.zone = zone;
    }

    public void set(Instant instant) {
        current.set(instant);
    }

    public void advance(Duration duration) {
        current.updateAndGet(value -> value.plus(duration));
    }

    @Override
    public ZoneId getZone() {
        return zone;
    }

    @Override
    public Clock withZone(ZoneId zone) {
        return new AdjustableClock(current, zone);
    }

    @Override
    public Instant instant() {
        return current.get();
    }
}
