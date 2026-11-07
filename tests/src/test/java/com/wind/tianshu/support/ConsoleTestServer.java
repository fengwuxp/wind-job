package com.wind.tianshu.support;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.WindJobLogs;
import com.wind.tianshu.client.logback.WindJobLogbackAppender;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.Level;
import org.slf4j.LoggerFactory;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.exception.WindJobFailureException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.server.bootstrap.WindJobServerHost;
import com.wind.tianshu.server.bootstrap.WindJobServerOptions;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

/**
 * 浏览器验收用的真实 Server/HTTP Worker 宿主；只使用测试临时目录，不生成任务或控制台假数据。
 * sample 提交分片结果，slow 等待取消，unknown 在业务写入后回报未知，供核实入口验证历史保持。
 *
 * @author wuxp
 * @since 2026-11-03
 */
public final class ConsoleTestServer {

    private ConsoleTestServer() {
    }

    /**
     * @param args 唯一参数为测试专用空目录
     * @throws Exception 初始化、执行、通信或关闭失败
     */
    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[0]);
        Path data = directory.resolve("scheduler");
        try (var store = EmbeddedSchedulerStore.create(data, JsonMapper.builder().build(), new SpringCronScheduleCalculator())) {
            store.queryOpenRuns(null, 1);
        }
        JdbcTemplate business = new JdbcTemplate(new DriverManagerDataSource("jdbc:h2:file:" + directory.resolve("business"), "sa", ""));
        business.execute("CREATE TABLE processed(run_id VARCHAR(256), shard_index INT, input VARCHAR(2048), PRIMARY KEY(run_id,shard_index))");
        WindJobServerOptions options = new WindJobServerOptions(data, "127.0.0.1", 0, 8, Duration.ofSeconds(10),
                new WindJobServerOptions.LogOptions(directory.resolve("logs"), Duration.ofDays(1), 1024 * 1024, 8 * 1024 * 1024));
        try (WindJobServerHost host = WindJobServerHost.start(options);
             HttpSchedulerClient client = new HttpSchedulerClient(URI.create("http://127.0.0.1:" + host.address().getPort() + "/worker/v2/"),
                     "billing", Duration.ofSeconds(2));
             WindJobLogs logs = new WindJobLogs(URI.create("http://127.0.0.1:" + host.address().getPort() + "/"), "billing", client.workerId(),
                     text -> text.replace("secret-value", "[已脱敏]"));
             WindJobLogbackAppender ignored = WindJobLogbackAppender.install((LoggerContext) LoggerFactory.getILoggerFactory(), logs, "INFO", List.of("tianshu.browser.business"))) {
            ((LoggerContext) LoggerFactory.getILoggerFactory()).getLogger("tianshu.browser.business").setLevel(Level.INFO);
            HandlerCapability capability = new HandlerCapability("console-sample-v1", RecoveryMode.AFTER_FAILURE);
            HandlerBinding<String> sample = new HandlerBinding<>("sample", capability, value -> value, (input, execution) -> {
                execution.checkActive();
                business.update("INSERT INTO processed VALUES(?,?,?)", execution.context().runId(), execution.context().shardIndex(), input);
            });
            HandlerBinding<String> slow = new HandlerBinding<>("slow", capability, value -> value, (input, execution) -> {
                while (true) {
                    execution.checkActive();
                    Thread.sleep(50);
                }
            });
            HandlerBinding<String> unknown = new HandlerBinding<>("unknown", capability, value -> value, (input, execution) -> {
                execution.checkActive();
                business.update("INSERT INTO processed VALUES(?,?,?)", execution.context().runId(), execution.context().shardIndex(), input);
                throw new WindJobFailureException(WindJobFailureException.Kind.UNCONFIRMED, "测试业务结果待外部核实");
            });
            HandlerBinding<String> history = new HandlerBinding<>("history", capability, value -> value, (input, execution) -> {
                execution.checkActive();
                if (input.equals("failed")) {
                    throw new WindJobFailureException(WindJobFailureException.Kind.NON_RETRYABLE, "测试业务校验失败");
                }
                business.update("INSERT INTO processed VALUES(?,?,?)", execution.context().runId(), execution.context().shardIndex(), input);
                if (input.equals("unknown")) {
                    throw new WindJobFailureException(WindJobFailureException.Kind.UNCONFIRMED, "测试完成确认不可用");
                }
            });
            HandlerBinding<String> logging = new HandlerBinding<>("logs", capability, value -> value, (input, execution) -> {
                for (int index = 1; index <= 65; index++) {
                    LoggerFactory.getLogger("tianshu.browser.business").info("业务日志 {} secret-value <script>window.logExecuted=true</script>", index);
                }
                LoggerFactory.getLogger("tianshu.browser.business").info("截断样例 {}", "长".repeat(9000));
                throw new WindJobFailureException(WindJobFailureException.Kind.NON_RETRYABLE, "业务异常 secret-value");
            });
            WindJobWorker worker = new WindJobWorker(client, "billing", client.workerId(), List.of(sample, slow, unknown, history, logging), 4,
                    Duration.ofMillis(50), Duration.ofMillis(200), Duration.ofMillis(50), Duration.ofSeconds(10), logs);
            try {
                worker.start();
                System.out.println("TIANSHU_BROWSER_SERVER " + host.address().getPort());
                System.out.flush();
                BufferedReader commands = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
                String command;
                while ((command = commands.readLine()) != null && !command.isBlank()) {
                    if (!command.equals("drain")) {
                        throw new IllegalArgumentException("测试宿主只接受 drain 或空行退出");
                    }
                    // 仅停止 Worker 接单，保留 Server 以便浏览器观察排空、取消及实际停止。
                    worker.shutdown(Duration.ofSeconds(10));
                    System.out.println("TIANSHU_BROWSER_DRAIN_REQUESTED");
                    System.out.flush();
                }
            } finally {
                worker.shutdown(Duration.ofSeconds(3));
                if (!worker.awaitTermination(Duration.ofSeconds(40))) {
                    throw new IllegalStateException("测试Worker未在授权期限内退出");
                }
                logs.shutdown(Duration.ofSeconds(5));
                if (!logs.awaitTermination(Duration.ofSeconds(10))) {
                    throw new IllegalStateException("测试日志发送器尚未退出");
                }
                System.out.println("TIANSHU_BROWSER_BUSINESS_ROWS " + business.queryForObject("SELECT COUNT(*) FROM processed", Integer.class));
                System.out.flush();
            }
        }
    }
}
