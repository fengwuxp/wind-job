package com.wind.tianshu.client;

import com.wind.tianshu.WindJobExecution;
import com.wind.tianshu.WindJobHandler;
import com.wind.tianshu.exception.WindJobFailureException;
import com.wind.tianshu.model.HandlerCapability;
import org.jspecify.annotations.NullMarked;

import java.util.Objects;
import java.util.function.Function;

/**
 * 本地处理器、参数解码器和安全能力的绑定。
 *
 * @param handlerKey 处理器标识
 * @param capability 处理器的稳定契约和恢复能力
 * @param decoder 纯输入转换，不执行外部依赖工作；普通运行时异常表示不可重试的参数错误，显式 WindJobFailureException 保留其结果语义
 * @param handler 业务处理器
 * @param <P> 解码后的业务参数类型
 * @author wuxp
 * @since 2026-10-29
 */
@NullMarked
public record HandlerBinding<P>(String handlerKey, HandlerCapability capability, Function<String, P> decoder, WindJobHandler<P> handler) {

    public HandlerBinding {
        Objects.requireNonNull(handlerKey, "处理器标识不能为空");
        Objects.requireNonNull(capability, "处理器能力不能为空");
        Objects.requireNonNull(decoder, "参数解码器不能为空");
        Objects.requireNonNull(handler, "处理器不能为空");
        if (handlerKey.isBlank()) {
            throw new IllegalArgumentException("处理器标识不能为空");
        }
    }

    void execute(String encoded, WindJobExecution execution) throws Exception {
        P parameters;
        try {
            parameters = decoder.apply(encoded);
        } catch (WindJobFailureException failure) {
            throw failure;
        } catch (RuntimeException invalid) {
            throw new ParameterFailure(invalid);
        }
        execution.checkActive();
        handler.execute(parameters, execution);
    }

    static final class ParameterFailure extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private ParameterFailure(RuntimeException cause) {
            super(cause);
        }
    }
}
