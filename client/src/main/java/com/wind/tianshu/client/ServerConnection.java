package com.wind.tianshu.client;

import org.jspecify.annotations.NullMarked;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 到 Server 的 HTTP 调用。配置多个地址时，连接失败或 5xx 会依次换下一个地址；
 * 只配置一个地址（例如 K8s Service）时由负载均衡负责切换副本。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
final class ServerConnection {

    private final List<URI> servers;

    private final JsonMapper mapper;

    private final HttpClient http;

    private final AtomicInteger current = new AtomicInteger();

    ServerConnection(List<URI> servers, JsonMapper mapper) {
        if (servers.isEmpty()) {
            throw new IllegalArgumentException("至少配置一个 Server 地址");
        }
        this.servers = List.copyOf(servers);
        this.mapper = mapper;
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    }

    /**
     * 发送请求并读取 200 响应体。
     *
     * @param path    路径
     * @param body    请求体
     * @param type    响应类型
     * @param timeout 请求超时
     * @return 响应
     * @throws IOException          所有地址都不可用
     * @throws InterruptedException 等待期间被中断
     */
    <T> T call(String path, Object body, Class<T> type, Duration timeout) throws IOException, InterruptedException {
        HttpResponse<byte[]> response = send(path, body, timeout);
        if (response.statusCode() != 200) {
            throw new IllegalStateException("Server 拒绝请求 " + path + "：" + response.statusCode() + " "
                    + new String(response.body()));
        }
        return mapper.readValue(response.body(), type);
    }

    /**
     * 发送请求，返回状态码。
     *
     * @param path    路径
     * @param body    请求体
     * @param timeout 请求超时
     * @return HTTP 状态码（非 5xx）
     * @throws IOException          所有地址都不可用
     * @throws InterruptedException 等待期间被中断
     */
    int status(String path, Object body, Duration timeout) throws IOException, InterruptedException {
        return send(path, body, timeout).statusCode();
    }

    private HttpResponse<byte[]> send(String path, Object body, Duration timeout)
            throws IOException, InterruptedException {
        byte[] payload = mapper.writeValueAsBytes(body);
        IOException last = null;
        int start = current.get();
        for (int i = 0; i < servers.size(); i++) {
            int index = (start + i) % servers.size();
            HttpRequest request = HttpRequest.newBuilder(servers.get(index).resolve(path))
                    .timeout(timeout)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(payload))
                    .build();
            try {
                HttpResponse<byte[]> response = http.send(request, HttpResponse.BodyHandlers.ofByteArray());
                if (response.statusCode() < 500) {
                    current.set(index);
                    return response;
                }
                last = new IOException("Server 返回 " + response.statusCode() + "：" + servers.get(index));
            } catch (IOException e) {
                last = e;
            }
        }
        throw last;
    }
}
