package com.wind.tianshu.server.http;

import com.sun.net.httpserver.HttpServer;
import com.wind.tianshu.server.service.JobService;
import com.wind.tianshu.server.service.RunService;
import com.wind.tianshu.server.service.WorkerService;
import com.wind.tianshu.server.store.Store;
import org.jspecify.annotations.NullMarked;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.json.JsonMapper;

import javax.sql.DataSource;
import java.util.Map;

/**
 * 注册全部 HTTP 入口：Worker 协议、管理 API 与健康检查。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class HttpEndpoints {

    private HttpEndpoints() {
    }

    public static void register(HttpServer http, JsonMapper mapper, JobService jobs, RunService runs,
                                WorkerService workers, Store store, DataSource dataSource) {
        HttpJson json = new HttpJson(mapper);
        http.createContext("/worker/v1/", new WorkerEndpoints(workers, json));
        http.createContext(ManagementEndpoints.PREFIX, new ManagementEndpoints(jobs, runs, store.workers(), json));
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        // 就绪检查：数据库可访问才视为可服务，Server 没有其他本地状态。
        http.createContext("/health", exchange -> json.handle(exchange, () -> {
            jdbc.queryForObject("SELECT 1", Integer.class);
            json.write(exchange, 200, Map.of("status", "UP"));
        }));
    }
}
