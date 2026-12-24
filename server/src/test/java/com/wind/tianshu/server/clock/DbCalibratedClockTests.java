package com.wind.tianshu.server.clock;

import com.wind.tianshu.server.store.H2SqlDialect;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

class DbCalibratedClockTests {

    @Test
    void testTimeAdvancesWithoutDatabaseAccessAndFailedCalibrationKeepsLastSample() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:h2:mem:calibration");
        DbCalibratedClock clock;
        Instant calibrated;
        try (HikariDataSource dataSource = new HikariDataSource(config)) {
            Instant before = Instant.now().minusSeconds(1);
            clock = new DbCalibratedClock(dataSource, new H2SqlDialect());
            Instant initial = clock.now();
            clock.recalibrate();
            calibrated = clock.now();
            assertFalse(initial.isBefore(before));
            assertFalse(calibrated.isBefore(initial));
            assertFalse(calibrated.isAfter(Instant.now().plusSeconds(1)));
        }
        assertThrows(IllegalStateException.class, clock::recalibrate);
        assertFalse(clock.now().isBefore(calibrated));
    }
}
