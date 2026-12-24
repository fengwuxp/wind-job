# Wind Tianshu · 天枢 v2

天枢为常驻 Java 应用提供单机、静态分片、定向广播和游标批处理。Worker 主动长轮询，Server 副本共享调度库，无需注册中心。业务须保证幂等，并在安全点响应协作停止。

[项目宗旨](docs/项目宗旨.md) · [调度设计与 HTTP 契约](docs/设计.md) · [控制台接入](console/README.md)

## 本地启动

使用 JDK 25，从仓库根目录运行。离线模式要求本机已缓存 Wind parent、依赖和构建插件。验证会使用本机随机端口和独立 H2 内存库。

```sh
mvn -o -B -ntp clean verify -Dmaven.test.skip=false -Dtest.ignore.failure=false -Dtests.fork.count=1
java -jar server/target/wind-tianshu-server-1.0.0-SNAPSHOT-exec.jar
```

另开终端确认就绪，并启动已安装依赖的 Console。

```sh
curl -fsS http://127.0.0.1:8080/health
npm --prefix console run dev
```

打开 <http://127.0.0.1:8090>，输入应用编码。尚无 Worker 时可以保存作业和触发非广播运行，分片会等待匹配的节点。生产前端构建命令为 `npm --prefix console run build`。

| 配置 | 作用 |
| --- | --- |
| `TIANSHU_PORT` | 默认 8080 |
| `TIANSHU_JDBC_URL` | 默认 `jdbc:h2:file:./data/tianshu`，相对进程工作目录，只用于单 Server |
| `TIANSHU_JDBC_USER`、`TIANSHU_JDBC_PASSWORD` | 由运行环境提供数据库凭证 |
| `TIANSHU_ALLOWED_ORIGIN` | 指定允许跨域访问管理 API 的完整前端来源，缺省使用同源代理 |

多副本使用同一 MySQL 8 库，如 `jdbc:mysql://mysql:3306/tianshu`。使用 InnoDB、16 KiB 页和 utf8mb4。启动时按数据库类型执行 [H2](server/src/main/resources/tianshu/schema-h2.sql) 或 [MySQL](server/src/main/resources/tianshu/schema-mysql.sql) 初始化脚本。请使用全新库，v2 不迁移旧表或旧接口。

默认 `WindTransportAuthenticator.Noop` 仅适用于可信内网。自定义鉴权时将实现传给 `TianshuServerApplication.start(options, null, authenticator)`，在 Worker 与管理客户端配置同一凭证约定。审计中的 `X-Operator` 仅表示请求声明的来源。

## Spring Boot 接入

业务实现只需要 `com.wind.tianshu:wind-tianshu-core`。宿主应用引入 `com.wind.tianshu:wind-tianshu-spring-boot-starter`，版本均为 `1.0.0-SNAPSHOT`。配置地址后可注入 `WindJobClient`，存在处理器 Bean 时由 `SmartLifecycle` 启停 Worker。

```yaml
spring.application.name: order
wind.tianshu.server-url: http://127.0.0.1:8080
wind.tianshu.capacity: 4
wind.tianshu.virtual-threads: true
wind.tianshu.shutdown-await-timeout: 30s
```

应用编码可用 `wind.tianshu.app-code` 覆盖。以 `getName()` 作为处理器名。下面的 Bean 按服务器可识别的时区和六段 Cron 创建两片作业，保留控制台后续改配。

```java
import com.wind.tianshu.core.WindJob;
import com.wind.tianshu.core.WindJobContext;
import com.wind.tianshu.core.definition.WindJobDefinition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.ZoneId;
import java.util.Set;

@Component
public final class DailyReport implements WindJob {

    private static final Logger LOG = LoggerFactory.getLogger(DailyReport.class);

    @Override
    public String getName() {
        return "dailyReport";
    }

    @Override
    public void configure(WindJobDefinition.Builder job) {
        job.cron("0 0 2 * * ?", ZoneId.of("Asia/Shanghai")).sharding("east", "west");
    }

    @Override
    public boolean isOverwrite() {
        return false;
    }

    @Override
    public Set<String> getIgnoreProfiles() {
        return Set.of("local");
    }

    @Override
    public void execute(WindJobContext context) {
        LOG.info("运行 {}，区域 {}", context.getRunId(), context.getShard().parameter());
    }
}
```

`WindJob.isOverwrite()` 默认为 true。命中忽略环境时只跳过定义同步，处理器仍可执行已有作业。纯 `WindJobHandler` 不创建默认作业，适合在管理端为同一处理器配置多组参数。下例在已有名为 `export` 的处理器时使用。

```java
jobs.saveJob(WindJobDefinition.builder("eastExport", "export").manual().parameter("region", "east").build(), false);
jobs.saveJob(WindJobDefinition.builder("westExport", "export").manual().parameter("region", "west").build(), false);
String runId = jobs.triggerJob("eastExport", Map.of("limit", 100), Duration.ofSeconds(2), "export-east-20261223");
```

非 Spring 应用可通过 `WindJobWorker.builder(serverUrl, appCode).handler(handler).build()` 创建 Worker，调用 `start()` 注册，退出时调用 `close()`。管理客户端使用 `new HttpWindJobClient(serverUrl, appCode)`。Logback 为可选日志后端，默认采集当前执行线程的日志，其他后端仍可执行任务。每次尝试最多保留 1,000 行、64 KiB，超限显示 `[TRUNCATED]`。

默认每个分片使用独立虚拟线程。`virtualThreads(false)` 切换到固定平台线程池，`executor(executorService)` 优先使用调用方提供和关闭的执行器。三种方式都受 `capacity` 限制。Worker 构建时校验代码作业，内置 Cron 使用与 Server 相同的 Spring 解析器。业务 API 保持独立，Client 无 Netty 依赖。

## 通信与启动

Server 使用 Netty 4.2 HTTP 和受限的 JDK 25 虚拟线程。Worker 请求路径仍为 `/tianshu/worker/v1/{register,poll,heartbeat,complete}`。领取查空后异步挂起，单个等待项不占线程、不查库。本机提交后按应用和处理器唤醒，跨副本仅在有等待者时每轮执行一次聚合探测。断连立即摘除等待项，Server 关停时挂起请求返回 `200 {"tasks":[]}`。过载返回 `503 SERVER_BUSY`。

`start()` 同步尝试首次注册。配置或凭证被明确拒绝时抛出异常，连接失败、超时或 5xx 则告警并转入后台重试，间隔从 200ms、500ms、1s 递增至 30s。注册成功才开始拉取和心跳。多个 Server 地址用逗号分隔，网络故障或 5xx 后切换地址。JDK HttpClient 默认每三分钟在下一次请求时轮换，旧请求可完成。可用 `connectionRotationInterval(Duration)` 调整周期。

每次注册后，心跳 `sequence` 从 1 递增。响应按分片尝试标识返回绑定的控制指令 `directives`（Worker 使用本地单调时钟判定失联）。旧批次不改变租约和在线时间。遇 `404 WORKER_UNREGISTERED` 自动重新注册。新协议与 `heartbeat_seq` 列需配套使用，请同步更新 Server 和 Worker，并使用新建的 v2 库。

## 运行与恢复

- 使用 `WindCursorJobHandler<T,C>` 组合取数与消费。首轮游标为 null，空批不消费，末批处理后结束。游标属于本次分片执行，重试从头开始。
- 常态下按全局和单次运行的配额均摊。非广播分片可领满两个探测间隔后，支持该处理器的空闲节点可补领。租约至少为心跳间隔的三倍，两个心跳周期后可收回未确认且未上报的孤儿领取，不扣预算。
- `complete` 在回收前仍匹配持有者和代次时采纳真实结果，已回收或已改派则返回 `409 LEASE_FENCED`。失联回收记为 `LOST`，排空超时主动归还记为 `WORKER_SHUTDOWN`。两者不消耗业务重试预算，广播分片不跨节点转移。
- `TIMED_OUT` 表示执行超时，`CANCELLED` 表示主动取消。失联满租约时长，Worker 会自行停止。收到停止指令后先设置 `isStopRequested()`，一个心跳间隔后仍在执行才尝试中断线程。阻塞调用仍需设置业务超时。
- 处理器或拦截器抛错时保存至多 2,048 字符的摘要及有界堆栈日志。普通异常按 `WindJobRetryPolicy` 退避，`WindJobNonRetryableException` 和 `Error` 不重试。`VirtualMachineError` 尽力回报后继续抛出。
- `jobs.rerun(runId, RerunScope.UNSUCCEEDED, requestId)` 只重跑未成功分片（`FAILED`、`CANCELLED`），保留原输入、计划时间、分片编号和总数。结果未知时用同一请求号重试，省略请求号则每次创建新运行。广播局部重跑要求原目标仍在线且支持处理器，否则返回 `409 CONFLICT`。全量广播重跑（`RerunScope.ALL`）按当前在线节点重新规划。
- 可执行示例见 [处理器与游标](tests/src/test/java/com/wind/tianshu/tests/WorkerEndToEndTests.java)、[Spring 装配](tests/src/test/java/com/wind/tianshu/tests/SpringBootStarterTests.java) 和 [多副本与租约故障](tests/src/test/java/com/wind/tianshu/tests/LeaseProtocolTests.java)。
