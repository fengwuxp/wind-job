package com.wind.tianshu.support;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobContext;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * 跨进程故障验收的真实 Worker；只经 HTTP 使用调度服务，JDBC 仅连接测试业务库。
 * hold 模式在业务提交后等待父测试终止进程，complete 模式正常回报，gated 模式等待显式放行。
 *
 * @author wuxp
 * @since 2026-11-09
 */
public final class WorkerRecoveryProcess {

    private WorkerRecoveryProcess() {
    }

    /**
     * @param args hold/complete/gated 模式、Worker HTTP 地址、测试业务库 JDBC 地址
     * @throws Exception 初始化、测试业务或资源退出失败
     */
    public static void main(String[] args) throws Exception {
        String mode = args[0];
        if (!mode.equals("hold") && !mode.equals("complete") && !mode.equals("gated")) {
            throw new IllegalArgumentException("未知进程验收模式");
        }
        CountDownLatch ready = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (HttpSchedulerClient client = new HttpSchedulerClient(URI.create(args[1]), "billing", Duration.ofSeconds(2))) {
            HandlerBinding<String> binding = new HandlerBinding<>("recover-process",
                    new HandlerCapability("process-v1", RecoveryMode.INCLUDING_UNCONFIRMED), value -> value,
                    (businessDate, execution) -> {
                        if (!ready.await(10, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("测试进程未完成就绪握手");
                        }
                        execution.checkActive();
                        JobContext context = execution.context();
                        commitBusiness(args[2], client.workerId(), businessDate, context);
                        signal("COMMITTED " + context.attemptId() + " " + context.runId() + " " + context.shardRunId());
                        if (mode.equals("hold")) {
                            if (!new CountDownLatch(1).await(60, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("父测试未及时终止 hold 进程");
                            }
                        } else if (mode.equals("gated") && !release.await(60, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("父测试未及时放行业务");
                        }
                    });
            WindJobWorker worker = new WindJobWorker(client, "billing", client.workerId(), List.of(binding), 1,
                    Duration.ofMillis(25), Duration.ofMillis(200), Duration.ofMillis(100), Duration.ofMillis(200));
            try {
                worker.start();
                signal("READY " + client.workerId());
                ready.countDown();
                BufferedReader commands = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
                while (true) {
                    String command = commands.readLine();
                    if ("STOP".equals(command)) {
                        break;
                    }
                    if (mode.equals("gated") && "DRAIN".equals(command)) {
                        worker.shutdown(Duration.ofSeconds(30));
                        signal("DRAINING");
                    } else if (mode.equals("gated") && "RELEASE".equals(command)) {
                        release.countDown();
                        signal("RELEASED");
                    } else {
                        throw new IllegalStateException("未收到合法测试指令");
                    }
                }
            } finally {
                ready.countDown();
                release.countDown();
                worker.shutdown(Duration.ofSeconds(3));
                if (!worker.awaitTermination(Duration.ofSeconds(5))) {
                    throw new IllegalStateException("测试 Worker 尚未退出");
                }
            }
        }
    }

    private static void commitBusiness(String url, String workerId, String businessDate, JobContext context) throws Exception {
        try (var connection = DriverManager.getConnection(url, "sa", "")) {
            connection.setAutoCommit(false);
            try (var applied = connection.prepareStatement("UPDATE pending_record SET effect_count=effect_count+1 "
                    + "WHERE business_date=? AND shard_index=? AND effect_count=0")) {
                applied.setString(1, businessDate);
                applied.setInt(2, context.shardIndex());
                applied.executeUpdate();
            }
            try (var invocation = connection.prepareStatement("INSERT INTO business_invocation "
                    + "(attempt_id,run_id,work_item_id,worker_id,business_date,shard_index,shard_count) VALUES(?,?,?,?,?,?,?)")) {
                invocation.setString(1, context.attemptId());
                invocation.setString(2, context.runId());
                invocation.setString(3, context.shardRunId());
                invocation.setString(4, workerId);
                invocation.setString(5, businessDate);
                invocation.setInt(6, context.shardIndex());
                invocation.setInt(7, context.shardCount());
                invocation.executeUpdate();
            }
            connection.commit();
        }
    }

    private static void signal(String value) {
        System.out.println("PROBE " + value);
        System.out.flush();
    }
}
