package com.wind.tianshu.server.http;

import com.sun.net.httpserver.HttpExchange;
import org.jspecify.annotations.NullMarked;

/**
 * 可选的 HTTP 请求认证边界，缺省不配置；本项目不提供凭据或会话实现。
 * 宿主若配置此能力，应验证请求凭据及其是否允许使用声明的应用范围。
 *
 * @author wuxp
 * @since 2026-10-30
 */
@NullMarked
@FunctionalInterface
public interface WorkerRequestAuthenticator {

    /**
     * 在调度命令及持久化副作用之前核实请求；正常返回表示允许进入应用范围。
     * 不消费请求体或直接发送响应，也不改变声明身份；调用方仍须复核执行归属和租约。
     *
     * @param request 当前 HTTP 请求，供宿主获取认证信息
     * @param application 请求声明的应用，不是已经认证的身份
     * @throws com.wind.tianshu.exception.SchedulerException 认证/范围被拒绝时使用 ACCESS_DENIED；接入设施不可用时使用 UNAVAILABLE
     */
    void authenticate(HttpExchange request, String application);
}
