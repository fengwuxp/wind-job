package com.wind.job.server.domain;

import com.wind.job.core.protocol.ProtocolPreconditions;
import org.jspecify.annotations.NullMarked;

/**
 * 任务在命名空间与应用两级坐标内唯一。标识按 Unicode 码点计数，禁止通过截断合并不同身份。
 *
 * @param namespace 所属命名空间
 * @param appCode   所属应用编码
 * @param jobCode   应用内唯一任务标识
 */
@NullMarked
public record JobKey(String namespace, String appCode, String jobCode) {

    public JobKey {
        ProtocolPreconditions.requireNamespace(namespace);
        validate(appCode, "appCode");
        validate(jobCode, "jobCode");
    }

    /**
     * 使用默认命名空间（{@code default}）构造任务身份。
     *
     * @param appCode 所属应用编码
     * @param jobCode 应用内唯一任务标识
     */
    public JobKey(String appCode, String jobCode) {
        this(ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, jobCode);
    }

    /**
     * 提取所属的命名空间与应用二级隔离坐标。
     *
     * @return 二级隔离坐标
     */
    public AppScope scope() {
        return new AppScope(namespace, appCode);
    }

    /**
     * 校验应用、任务、处理器及请求号共有的标识边界。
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
