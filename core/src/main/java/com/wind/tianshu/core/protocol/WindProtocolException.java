package com.wind.tianshu.core.protocol;

import com.wind.tianshu.core.exception.WindJobException;
import com.wind.tianshu.core.protocol.enums.ProtocolErrorCode;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.io.Serial;

/**
 * 协议层可识别的拒绝。保留实际 HTTP 状态和稳定错误码，业务调用方仍可统一捕获作业异常。
 */
@NullMarked
public class WindProtocolException extends WindJobException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final ProtocolErrorCode protocolErrorCode;
    private final int httpStatus;

    public WindProtocolException(ProtocolErrorCode code, String message) {
        this(code, code.getHttpStatus(), message);
    }

    public WindProtocolException(ProtocolErrorCode code, int httpStatus, String message) {
        this(code, httpStatus, message, null, null);
    }

    /**
     * 解析管理端拒绝时保留本次请求的上下文，代理返回的状态可能与标准映射不同。
     *
     * @param code 协议错误分类
     * @param httpStatus 实际 HTTP 状态
     * @param message 供调用方排查的错误摘要
     * @param jobCode 请求关联的作业编码，未知时为空
     * @param runId 请求关联的运行标识，未知时为空
     */
    public WindProtocolException(ProtocolErrorCode code, int httpStatus, String message,
                                 @Nullable String jobCode, @Nullable String runId) {
        super(message, null, code.name(), jobCode, runId);
        this.protocolErrorCode = code;
        this.httpStatus = httpStatus;
    }

    public ProtocolErrorCode getProtocolErrorCode() {
        return protocolErrorCode;
    }

    public int getHttpStatus() {
        return httpStatus;
    }

    /**
     * 构造 Worker 节点未注册或已过期的拒绝异常（HTTP 404 {@code WORKER_UNREGISTERED}）。
     *
     * @return 触发 Worker 重新注册的协议异常
     */
    public static WindProtocolException workerUnregistered() {
        return new WindProtocolException(ProtocolErrorCode.WORKER_UNREGISTERED, "请重新注册节点");
    }

    /**
     * 构造目标资源或路由不存在的拒绝异常（HTTP 404 {@code NOT_FOUND}）。
     *
     * @param message 错误说明
     * @return 资源不存在协议异常
     */
    public static WindProtocolException notFound(String message) {
        return new WindProtocolException(ProtocolErrorCode.NOT_FOUND, message);
    }

    /**
     * 构造业务状态冲突的拒绝异常（HTTP 409 {@code CONFLICT}）。
     *
     * @param message 冲突原因说明
     * @return 状态冲突协议异常
     */
    public static WindProtocolException conflict(String message) {
        return new WindProtocolException(ProtocolErrorCode.CONFLICT, message);
    }

    /**
     * 构造作业配置乐观锁版本冲突异常（HTTP 409 {@code VERSION_CONFLICT}）。
     *
     * @return 版本冲突协议异常
     */
    public static WindProtocolException versionConflict() {
        return new WindProtocolException(ProtocolErrorCode.VERSION_CONFLICT, "配置版本已变化，请刷新后重新编辑");
    }
}
