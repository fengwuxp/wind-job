package com.wind.tianshu.server.domain;

import org.jspecify.annotations.NullMarked;

/**
 * 作业在应用内唯一。标识按 Unicode 码点计数，禁止通过截断合并不同身份。
 */
@NullMarked
public record JobKey(String appCode, String jobCode) {

    public JobKey {
        validate(appCode, "appCode");
        validate(jobCode, "jobCode");
    }

    /**
     * 校验应用、作业、处理器及请求号共有的标识边界。
     *
     * @param value 原始标识
     * @param field 诊断字段名
     * @throws IllegalArgumentException 空白或超过 256 字符
     */
    public static void validate(String value, String field) {
        if (value.isBlank() || value.codePointCount(0, value.length()) > 256) {
            throw new IllegalArgumentException(field + " 不能为空白或超过 256 字符");
        }
    }
}
