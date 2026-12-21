package com.wind.tianshu.jdbc;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.JobKey;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.json.JsonWriteFeature;
import tools.jackson.databind.json.JsonMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;

/**
 * 调度库的标识、秒与纳秒、JSON 编解码。标识按 Java UTF-16 代码单元排序，保留旧快照和组合键的原始表示。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
final class JdbcValueCodec {

    private final JsonMapper mapper;

    JdbcValueCodec(JsonMapper mapper) {
        this.mapper = mapper.rebuild().enable(JsonWriteFeature.ESCAPE_NON_ASCII).build();
    }

    static JobKey readJobKey(ResultSet rs) throws SQLException {
        return new JobKey(text(rs.getBytes("application")), text(rs.getBytes("job_name")));
    }

    static byte[] identity(String value) {
        return identity(value, 256);
    }

    static byte[] identity(String value, int limit) {
        if (value.length() > limit) {
            throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "存储身份超过长度限制");
        }
        byte[] result = new byte[value.length() * 2];
        for (int i = 0; i < value.length(); i++) {
            result[i * 2] = (byte) (value.charAt(i) >>> 8);
            result[i * 2 + 1] = (byte) value.charAt(i);
        }
        return result;
    }

    static String text(byte[] bytes) {
        char[] result = new char[bytes.length / 2];
        for (int i = 0; i < result.length; i++) {
            result[i] = (char) (((bytes[i * 2] & 255) << 8) | (bytes[i * 2 + 1] & 255));
        }
        return new String(result);
    }

    static @Nullable String nullableText(byte @Nullable [] bytes) {
        return bytes == null ? null : text(bytes);
    }

    static byte @Nullable [] nullableIdentity(@Nullable String value) {
        return value == null ? null : identity(value);
    }

    static @Nullable Long seconds(@Nullable Instant value) {
        return value == null ? null : value.getEpochSecond();
    }

    static @Nullable Integer nanos(@Nullable Instant value) {
        return value == null ? null : value.getNano();
    }

    static @Nullable Instant time(ResultSet rows, String prefix) throws SQLException {
        Long second = rows.getObject(prefix + "_second", Long.class);
        if (second == null) {
            return null;
        }
        return Instant.ofEpochSecond(second, rows.getInt(prefix + "_nano"));
    }

    static byte[] cursor(@Nullable String value) {
        return value == null ? new byte[0] : identity(value);
    }

    static String compositeKey(String... parts) {
        StringBuilder result = new StringBuilder();
        for (String part : parts) {
            result.append(part.length()).append(':').append(part);
        }
        return result.toString();
    }

    String write(Object value) {
        return mapper.writeValueAsString(value);
    }

    <T> T read(String value, Class<T> type) {
        return mapper.readValue(value, type);
    }

    @Nullable String readNullableText(@Nullable String value) {
        return value == null ? null : read(value, String.class);
    }

    @Nullable String writeNullableText(@Nullable String value) {
        return value == null ? null : write(value);
    }
}
