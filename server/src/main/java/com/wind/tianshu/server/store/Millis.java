package com.wind.tianshu.server.store;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;

/**
 * 时间与毫秒时间戳列之间的转换。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
final class Millis {

    private Millis() {
        throw new AssertionError();
    }

    static @Nullable Long of(@Nullable Instant instant) {
        return instant == null ? null : instant.toEpochMilli();
    }

    static Instant read(ResultSet rs, String column) throws SQLException {
        return Instant.ofEpochMilli(rs.getLong(column));
    }

    static @Nullable Instant readNullable(ResultSet rs, String column) throws SQLException {
        long value = rs.getLong(column);
        return rs.wasNull() ? null : Instant.ofEpochMilli(value);
    }
}
