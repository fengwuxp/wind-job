package com.wind.tianshu.server.http;

import com.wind.tianshu.core.protocol.WindProtocolException;
import com.wind.tianshu.core.protocol.enums.ProtocolErrorCode;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.time.DateTimeException;
import java.util.UUID;
import java.util.concurrent.CompletionException;

/**
 * 统一解码聚合后的请求体并编码 HTTP 回执。仅管理成功响应和协议错误携带 ApiResponse。
 */
@NullMarked
final class HttpJson {

    private static final Logger LOG = LoggerFactory.getLogger(HttpJson.class);

    private final JsonMapper mapper;

    HttpJson(JsonMapper mapper) {
        this.mapper = mapper;
    }

    /**
     * 解码必填请求体，保留构造器的业务检查结果，隐藏底层解析器诊断。
     *
     * @param request 长度已经过聚合器检查的请求
     * @param type 协议模型
     * @param <T> 目标类型
     * @return 非空协议对象
     */
    <T> T read(FullHttpRequest request, Class<T> type) {
        return readBytes(ByteBufUtil.getBytes(request.content()), type);
    }

    /**
     * 解码可选请求体；当请求未携带任何非空白字节时返回 {@code null}，供无需必传参数的动作端点直接采用默认行为。
     *
     * @param request 长度已经过聚合器检查的请求
     * @param type    协议模型类型
     * @param <T>     目标类型
     * @return 解析后的协议对象，空白请求体时返回 {@code null}
     */
    <T> @Nullable T readOptional(FullHttpRequest request, Class<T> type) {
        if (!request.content().isReadable()) {
            return null;
        }
        byte[] bytes = ByteBufUtil.getBytes(request.content());
        for (byte b : bytes) {
            if (b > ' ') {
                return readBytes(bytes, type);
            }
        }
        return null;
    }

    private <T> T readBytes(byte[] bytes, Class<T> type) {
        try {
            T value = mapper.readValue(bytes, type);
            if (value == null) {
                throw new IllegalArgumentException("请求体不能为空");
            }
            return value;
        } catch (JacksonException malformed) {
            if (malformed.getCause() instanceof IllegalArgumentException invalid) {
                throw invalid;
            }
            throw new WindProtocolException(ProtocolErrorCode.INVALID_ARGUMENT, "请检查 JSON 字段、必填项和时间格式");
        }
    }

    FullHttpResponse write(HttpResponseStatus status, Object body) {
        byte[] bytes = mapper.writeValueAsBytes(body);
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, Unpooled.wrappedBuffer(bytes));
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json; charset=utf-8");
        response.headers().set(HttpHeaderNames.CACHE_CONTROL, "no-store");
        response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, bytes.length);
        return response;
    }

    /**
     * 同步和异步请求共用错误映射，内部异常只通过追踪标识在服务端定位。
     *
     * @param failure 路由、用例或异步领取失败
     * @return 含协议错误码的响应
     */
    FullHttpResponse error(Throwable failure) {
        if (failure instanceof CompletionException && failure.getCause() != null) {
            failure = failure.getCause();
        }
        if (failure instanceof WindProtocolException rejected) {
            return error(rejected.getProtocolErrorCode(), rejected.getMessage());
        }
        if (failure instanceof IllegalArgumentException || failure instanceof DateTimeException) {
            return error(ProtocolErrorCode.INVALID_ARGUMENT, failure.getMessage());
        }
        String traceId = UUID.randomUUID().toString();
        LOG.error("调度请求失败，traceId={}", traceId, failure);
        return write(HttpResponseStatus.INTERNAL_SERVER_ERROR,
                new ApiResponse<>(false, null, ProtocolErrorCode.INTERNAL_ERROR.name(), "服务内部错误", traceId));
    }

    FullHttpResponse error(ProtocolErrorCode code, @Nullable String message) {
        return write(HttpResponseStatus.valueOf(code.getHttpStatus()),
                new ApiResponse<>(false, null, code.name(), message, UUID.randomUUID().toString()));
    }
}
