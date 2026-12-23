package com.wind.tianshu.server.domain;

import org.jspecify.annotations.NullMarked;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * 任务身份。任务按应用隔离，同一应用内名称唯一。
 * <p>
 * 名称会出现在管理 API 的路径中，因此只允许字母、数字、点、下划线和连字符。
 *
 * @param app  应用名称
 * @param name 任务名称
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record JobKey(String app, String name) {

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z0-9._-]{1,128}");

    public JobKey {
        requireIdentifier(app, "app");
        requireIdentifier(name, "name");
    }

    /**
     * 校验应用、任务或处理器名称。
     *
     * @param value 待校验的值
     * @param field 字段名，用于错误提示
     * @return 原值
     * @throws IllegalArgumentException 不符合命名规则
     */
    public static String requireIdentifier(String value, String field) {
        Objects.requireNonNull(value, field);
        if (!IDENTIFIER.matcher(value).matches()) {
            throw new IllegalArgumentException(field + " 只能包含字母、数字、点、下划线和连字符，长度 1-128：" + value);
        }
        return value;
    }

    @Override
    public String toString() {
        return app + "/" + name;
    }
}
