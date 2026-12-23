package com.wind.tianshu.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.wind.tianshu.server.service.JobOperationException;
import org.jspecify.annotations.NullMarked;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Map;

/**
 * HTTP 交换的 JSON 读写与错误映射：参数错误 400、对象不存在 404、冲突 409、其他 500。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
final class HttpJson {

    private static final System.Logger LOGGER = System.getLogger(HttpJson.class.getName());

    private static final int MAX_BODY_BYTES = 1024 * 1024;

    private final JsonMapper mapper;

    HttpJson(JsonMapper mapper) {
        this.mapper = mapper;
    }

    <T> T read(HttpExchange exchange, Class<T> type) throws IOException {
        try (InputStream body = exchange.getRequestBody()) {
            byte[] bytes = body.readNBytes(MAX_BODY_BYTES + 1);
            if (bytes.length > MAX_BODY_BYTES) {
                throw new IllegalArgumentException("请求体超过 1MB");
            }
            return mapper.readValue(bytes, type);
        }
    }

    void write(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] bytes = mapper.writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    void empty(HttpExchange exchange, int status) throws IOException {
        exchange.sendResponseHeaders(status, -1);
        exchange.close();
    }

    /**
     * 执行处理逻辑，并把异常映射为对应的 HTTP 状态。
     *
     * @param exchange HTTP 交换
     * @param action   处理逻辑
     */
    void handle(HttpExchange exchange, Action action) {
        try (exchange) {
            try {
                action.run();
            } catch (IllegalArgumentException | JacksonException e) {
                error(exchange, 400, e.getMessage());
            } catch (JobOperationException e) {
                error(exchange, e.reason() == JobOperationException.Reason.NOT_FOUND ? 404 : 409, e.getMessage());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                error(exchange, 503, "服务正在停止");
            } catch (Exception e) {
                LOGGER.log(System.Logger.Level.ERROR, "处理请求失败：" + exchange.getRequestURI(), e);
                error(exchange, 500, "服务内部错误");
            }
        } catch (IOException e) {
            LOGGER.log(System.Logger.Level.WARNING, "写入响应失败：" + exchange.getRequestURI(), e);
        }
    }

    private void error(HttpExchange exchange, int status, String message) throws IOException {
        write(exchange, status, Map.of("message", message == null ? "" : message));
    }

    /**
     * 可能抛出受检异常的处理逻辑。
     */
    @FunctionalInterface
    interface Action {

        void run() throws Exception;
    }
}
