package com.wind.tianshu.server.http;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * 管理接口的统一响应。无返回值的命令成功时数据为空，失败时只公开可向调用方展示的诊断。
 *
 * @param <T> 管理资源或命令的回执类型
 * @param success 本次请求是否受理，不能据此判断异步作业的执行结果
 * @param data 成功结果，失败时为空
 * @param errorCode 失败时的稳定分类
 * @param errorMessage 失败原因，不含内部堆栈
 * @param traceId 本次 HTTP 交换的追踪标识
 */
@NullMarked
public record ApiResponse<T>(boolean success, @Nullable T data, @Nullable String errorCode,
                             @Nullable String errorMessage, String traceId) {
}
