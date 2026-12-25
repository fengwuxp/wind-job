# Wind Job · 璇玑 v2

璇玑为常驻 Java 应用提供单机、静态分片、定向广播和游标批处理。Worker 主动长轮询，Server 副本共享调度库，无需注册中心。业务须保证幂等，并在安全点响应协作停止。

[项目宗旨](docs/项目宗旨.md) · [调度设计与 HTTP 契约](docs/设计.md) · [控制台接入](console/README.md)

## 核心抽象与职责分工

业务模块仅依赖零第三方重依赖的 `wind-job-core`，所有核心契约围绕四层运行身份（`Job → JobRun → ShardTask → TaskAttempt`）各司其职：

| 核心抽象 | 职责与适用场景 |
| --- | --- |
| `WindJobHandler` | **执行根接口**：仅声明处理器名 `getName()` 与分片执行逻辑 `execute(context)`。不自动建作业，适合控制台或 `WindJobClient` 绑定同一处理器配置多份不同参数、不同周期的作业（一码多配）。 |
| `WindJob` | **代码即配置作业**：继承 `WindJobHandler`，通过 `configure(builder)` 在代码中声明触发、分片、重试与超时，支持 `isOverwrite()` 控制发版是否覆盖线上改配、`getIgnoreProfiles()` 按环境跳过同步。 |
| `WindJobCursorReader<T,C>` | **无状态游标读取器**：函数式接口 `next(context, cursor)`（无受检异常），统一承载主键位点（Keyset）、翻页 Token 或页码增量读取，可独立单测或跨任务复用。 |
| `WindCursorJobHandler<T,C>` | **流式游标批处理**：组合 `WindJobHandler` 与 `WindJobCursorReader<T,C>`，内置“分片局部游标推进 → 空批即停 → `consume` 批次消费 → 末批收口 → 批次边界协作停止”循环骨架，可与 `WindJob` 叠加使用。 |
| `WindJobContext` / `WindJobShard` | **只读执行上下文与分片切片**：提供 `jobCode`、`runId`、`scheduledAt`（推荐幂等与业务时间窗基准）、冻结分片拓扑（`index/total/parameter`）、跨 JSON 数值无损转换的参数读取器及 `isStopRequested()` 停止信号。 |
| `WindJobDefinition` | **不可变调度规格**：聚合 `WindJobTrigger`（Cron/固定频率/完成后延迟/手动 + 重叠与错过策略）、`WindJobDispatch`（单机/静态分片/定向广播）与 `WindJobRetryPolicy`（业务重试与失联转移双预算隔离）。 |
| `WindJobClient` | **应用级管控客户端**：保存/启停/删除定义，支持携带 `requestId` 幂等手动触发、取消运行，以及按冻结输入全量（`ALL`）或仅未成功分片（`UNSUCCEEDED`）重跑历史运行。 |

## 本地启动

使用 JDK 25，从仓库根目录运行。离线模式要求本机已缓存 Wind parent、依赖和构建插件。验证会使用本机随机端口和独立 H2 内存库。

```sh
mvn -o -B -ntp clean verify -Dmaven.test.skip=false -Dtest.ignore.failure=false -Dtests.fork.count=1
java -jar server/target/wind-job-server-1.0.0-SNAPSHOT-exec.jar
```

另开终端确认就绪，并启动已安装依赖的 Console。

```sh
curl -fsS http://127.0.0.1:8080/health
npm --prefix console run dev
```

打开 <http://127.0.0.1:8090> 进入「应用管理」一屏巡检自动发现的应用，或预建新命名空间与应用。尚无 Worker 时可保存任务和触发非广播运行，分片会等待匹配的节点。生产前端构建命令为 `npm --prefix console run build`。

| 配置 | 作用 |
| --- | --- |
| `WIND_JOB_HOST`、`WIND_JOB_PORT` | 默认监听所有网卡的 `8080` 端口。端口设为 `0` 时选择随机端口，默认绑定回环地址 |
| `WIND_JOB_JDBC_URL` | 默认 `jdbc:h2:file:./data/wind-job`，相对进程工作目录，只用于单 Server |
| `WIND_JOB_JDBC_USER`、`WIND_JOB_JDBC_PASSWORD` | 由运行环境提供数据库凭证 |
| `WIND_JOB_DB_POOL_SIZE` | 可选，覆盖 HikariCP 最大连接数 |
| `WIND_JOB_AUTH_TOKEN` | 启用管理与 Worker 共享 Bearer 鉴权。只填写令牌本身，使用不含空格的可见 ASCII 字符。显式空值或非法字符会使启动失败 |
| `WIND_JOB_CONSOLE_USERS` | 可选，配置独立控制台登录账号口令（形如 `admin:secret1,oncall:secret2`），实现人机凭证分离与实名操作审计，签发仅限管理 API 的无状态短期 HMAC 会话票据 |
| `WIND_JOB_METRICS_AUTH_TOKEN` | 可选，为 `GET /metrics` 配置独立的只读 Bearer 令牌（防止监控抓取端持有管理写权限）；未单独配置时沿用 `WIND_JOB_AUTH_TOKEN` |
| `WIND_JOB_TRACE_URL_TEMPLATE` | 可选，配置外部全链路/日志平台跳转地址模板（含 `{traceId}` 占位符），供控制台日志抽屉一键外跳查询 |
| `WIND_JOB_LEASE_DURATION`、`WIND_JOB_HEARTBEAT_INTERVAL`、`WIND_JOB_POLL_CHECK_INTERVAL` | ISO-8601 时长，至少 1 毫秒，默认分别为 `PT30S`、`PT10S`、`PT1S`。租约至少覆盖 3 个心跳周期 |
| `WIND_JOB_HISTORY_RETENTION` | 已终结运行与审计保留时长，默认 `P7D`。设为 `none`、`off`、`0` 或零时长可禁用自动清理 |
| `WIND_JOB_ALLOWED_ORIGIN` | 指定允许跨域访问管理 API 的完整前端来源，缺省使用同源代理 |
| `WIND_JOB_ALERT_WEBHOOK_URL` | 可选，启用运行终态失败（`RUN_FAILED`）与分片失联（`ATTEMPT_LOST`）的异步 HTTP(S) JSON Webhook 通知（默认拦截云主机链路本地元数据地址） |
| `WIND_JOB_ALERT_WEBHOOK_SECRET` | 可选，为内置告警 Webhook 请求体计算 `X-Wind-Job-Signature: sha256=<hex>`（HMAC-SHA256），须同时配置 `WIND_JOB_ALERT_WEBHOOK_URL` |

多副本使用同一 MySQL 8 库，如 `jdbc:mysql://mysql:3306/wind_job`。使用 InnoDB、16 KiB 页和 utf8mb4。启动时按数据库类型执行 [H2](server/src/main/resources/wind-job/schema-h2.sql) 或 [MySQL](server/src/main/resources/wind-job/schema-mysql.sql) 初始化脚本。容器镜像与部署参考清单见 [Server Dockerfile](server/Dockerfile)、[Console Dockerfile](console/Dockerfile)、[Docker Compose](deploy/docker-compose.yml) 及 [Kubernetes 清单](deploy/k8s.yaml)。请使用全新库，v2 不迁移旧表或旧接口。

未配置令牌与控制台账号时使用 `WindTransportAuthenticator.noop()`，仅限隔离的可信内网。各 Server 副本配置相同的 `WIND_JOB_AUTH_TOKEN` 后，Worker、管理请求与 `GET /metrics`（Prometheus Text 0.0.4 运行指标）均需携带 `Authorization: Bearer <token>`；若额外配置 `WIND_JOB_CONSOLE_USERS`，控制台可实现人机凭证分离的独立账号口令登录。健康探测、`GET /wind-job/api/v1/session`、`POST /wind-job/api/v1/session/login` 和允许来源的管理接口 OPTIONS 预检免验。Starter 配置 `wind.job.auth-token`；Console 自动弹出「璇玑 · 观星台」登录门禁，认证通过后签发仅保存在当前标签页 `sessionStorage` 的 8 小时短期无状态 HMAC 会话票据（仅限管理 API，强制绑定实名操作审计）。凭证通过运行环境提供，跨网络传输应使用 HTTPS。

自定义鉴权或异常终态告警通道时，可将实现传给 `WindJobServerApplication.start(...)` 重载，在 Worker 与管理客户端配置同一凭证约定。Starter 优先使用自定义 `WindTransportAuthenticator` Bean。共享令牌不区分应用或角色，审计中的 `X-Operator` 仅表示请求声明的来源。

## 容器与多副本

Server 镜像直接复制上述 Maven 构建的 `server/target/*-exec.jar`，无需将私有 Wind parent 仓库凭证放入镜像。先完成打包，再在仓库根目录构建。默认 JRE 镜像缺少 curl 时会通过 apt 安装它。容器使用固定端口，须允许回环探测 `/health`。

```sh
docker build -t wind-job-server:1.0.0-SNAPSHOT server
docker build -t wind-job-console:1.0.0-SNAPSHOT console
```

- Compose 联调前在宿主环境提供 `MYSQL_ROOT_PASSWORD`、`MYSQL_PASSWORD`，可选提供 `WIND_JOB_AUTH_TOKEN`。运行 `docker compose -f deploy/docker-compose.yml up --build`。仅绑定宿主回环地址，两个 Server 分别在 8080、8081，共用 13306 映射的 MySQL。8090 的 Console 代理到第一个副本，可用第二个副本核对运行状态。
- K8s 样例使用外部 MySQL。预先准备集群可拉取的镜像和同命名空间的 `wind-job-db-secret`，提供 `jdbc-url`、`jdbc-user`、`jdbc-password`，可选 `auth-token`。省略令牌即免鉴权。服务端就绪探测访问含数据库检查的 `/health`，存活探测检查 TCP 监听。两个 Service 均使用集群内 8080 端口。
- 两份清单均为 Server 设置 60 秒停机宽限。Server 先停止接收请求、结清挂起轮询并等待在途事务，网络写回最多再等 5 秒。慢 SQL 和连接等待可能延长停机时间，部署时按实际排空耗时调整。业务进程中的 Worker 有独立的停机期限。
- 默认测试包括 H2 MySQL 模式与两套建表脚本的结构核对。真实 MySQL 8 用例仅在提供 `WIND_JOB_TEST_MYSQL_URL` 时运行，凭证变量为 `WIND_JOB_TEST_MYSQL_USER` 和 `WIND_JOB_TEST_MYSQL_PASSWORD`。必须使用本次测试独占的全新空库，用例会建表、推进测试时钟并实际提交全库历史清理，运行后保留表结构。

## Spring Boot 接入

业务实现只需要 `com.wind.job:wind-job-core`。宿主应用引入 `com.wind.job:wind-job-spring-boot-starter`，版本均为 `1.0.0-SNAPSHOT`。配置地址后可注入 `WindJobClient`，存在处理器 Bean 时由 `SmartLifecycle` 启停 Worker。

```yaml
spring.application.name: order
wind.job.namespace: dev
wind.job.server-url: http://127.0.0.1:8080
wind.job.capacity: 4
wind.job.virtual-threads: true
wind.job.log-capture-enabled: true
wind.job.shutdown-await-timeout: 30s
```

命名空间 `wind.job.namespace` 未显式配置时，优先取首个合法的 `spring.profiles.active`（如 `dev`、`sit`），无生效环境时回退为 `default`；应用编码可用 `wind.job.app-code` 覆盖。Worker 可配置 `worker-id`、`heartbeat-interval`、`poll-wait`、`log-capture-enabled`。多个进程不能共用同一个 Worker 标识，缺省时自动生成。管理客户端与 Worker 共用 `namespace`、`app-code`、`auth-token` 和 `connection-rotation-interval` 配置，各自轮换连接池。Starter 内置 `spring-configuration-metadata.json` 提供 IDE 提示。

以 `getName()` 作为处理器名。下面的 Bean 按服务器可识别的时区和六段 Cron 创建两片作业，保留控制台后续改配。

```java
import com.wind.job.core.WindJob;
import com.wind.job.core.WindJobContext;
import com.wind.job.core.definition.WindJobDefinition;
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

大数据量分片批处理可组合实现 `WindJob` 与 `WindCursorJobHandler<T, C>`（也可单独提取 `WindJobCursorReader<T, C>` 复用查询）：

```java
@Component
public final class OrderSettleJob implements WindJob, WindCursorJobHandler<OrderRecord, Long> {

    @Override
    public String getName() {
        return "orderSettle";
    }

    @Override
    public void configure(WindJobDefinition.Builder job) {
        job.cron("0 */10 * * * ?", ZoneId.of("Asia/Shanghai")).sharding(4);
    }

    @Override
    public WindJobCursor<OrderRecord, Long> next(WindJobContext context, @Nullable Long lastId) {
        int pageSize = context.getParameter("pageSize", 200);
        WindJobShard shard = context.getShard();
        List<OrderRecord> page = repository.findPendingByShard(shard.index(), shard.total(), lastId, pageSize);
        return WindJobCursor.ofPage(page, pageSize, OrderRecord::id);
    }

    @Override
    public void consume(WindJobContext context, List<OrderRecord> items) {
        settlementService.settleIdempotently(context.getRunId(), items);
    }
}
```

非 Spring 应用可通过 `WindJobWorker.builder(serverUrl, appCode).namespace("dev").handler(handler).build()` 创建 Worker，调用 `start()` 注册，退出时调用 `close()`。管理客户端使用 `new HttpWindJobClient(serverUrl, "dev", appCode)`（双参构造默认 `default` 命名空间）。执行期间若类路径存在 `wind-tracer` / `wind-logging`，自动基于 JDK 25 `ScopedValue<WindTraceContext>` 绑定 32 位十六进制 `traceId` 与任务变量，并通过 `MaskingMessageConverter` 对采集日志自动脱敏（开放 `WindJobLogCollector` 与 `WindJobExecutionInterceptor` 拔插替换）；纯标准环境下自动回退 SLF4J MDC 与可选 Logback 采集。每次尝试最多保留 1,000 行、64 KiB，超限显示 `[TRUNCATED]`。

默认每个分片使用独立虚拟线程。`virtualThreads(false)` 切换到固定平台线程池，`executor(executorService)` 优先使用调用方提供和关闭的执行器。三种方式都受 `capacity` 限制。Worker 构建时校验代码作业，内置 Cron 使用与 Server 相同的 Spring 解析器。业务 API 保持独立，Client 无 Netty 依赖。

## 通信与启动

Server 使用 Netty 4.2 HTTP 和受限的 JDK 25 虚拟线程。Worker 请求路径仍为 `/wind-job/worker/v1/{register,poll,heartbeat,complete}`。领取查空后异步挂起，单个等待项不占线程、不查库。本机提交后按应用和处理器唤醒，跨副本仅在有等待者时每轮执行一次聚合探测。断连立即摘除等待项，Server 关停时挂起请求返回 `200 {"tasks":[]}`。过载返回 `503 SERVER_BUSY`。

`start()` 同步尝试首次注册。配置或凭证被明确拒绝时抛出异常，连接失败、超时或 5xx 则告警并转入后台重试，间隔从 200ms、500ms、1s 递增至 30s。注册成功才开始拉取和心跳。多个 Server 地址用逗号分隔，网络故障或 5xx 后切换地址。JDK HttpClient 默认每三分钟在下一次请求时轮换，旧请求可完成。可用 `connectionRotationInterval(Duration)` 调整周期。

每次注册后，心跳 `sequence` 从 1 递增。响应按分片尝试标识返回绑定的控制指令 `directives`（Worker 使用本地单调时钟判定失联）。旧批次不改变租约和在线时间。遇 `404 WORKER_UNREGISTERED` 自动重新注册。新协议与 `heartbeat_seq` 列需配套使用，请同步更新 Server 和 Worker，并使用新建的 v2 库。

## 运行与恢复

- 使用 `WindCursorJobHandler<T,C>`（继承无受检异常的 `WindJobCursorReader<T,C>`）组合分批读取与消费。首轮游标为 `null`，空批不触发 `consume`，末批消费后直接结束。游标局部保存在本次分片调用栈中，失败重试从头读取。
- 常态下按全局和单次运行的配额均摊。非广播分片可领满两个探测间隔后，支持该处理器的空闲节点可补领。租约至少为心跳间隔的三倍，两个心跳周期后可收回未确认且未上报的孤儿领取，不扣预算。
- `complete` 在回收前仍匹配持有者和代次时采纳真实结果，已回收或已改派则返回 `409 LEASE_FENCED`。失联回收记为 `LOST`，排空超时主动归还记为 `WORKER_SHUTDOWN`。两者不消耗业务重试预算，广播分片不跨节点转移。
- `TIMED_OUT` 表示执行超时，`CANCELLED` 表示主动取消。失联满租约时长，Worker 会自行停止。收到停止指令后先设置 `isStopRequested()`，一个心跳间隔后仍在执行才尝试中断线程。阻塞调用仍需设置业务超时。
- 处理器或拦截器抛错时保存至多 2,048 字符的摘要及有界堆栈日志。普通异常按 `WindJobRetryPolicy` 退避，`WindJobNonRetryableException` 和 `Error` 不重试。`VirtualMachineError` 尽力回报后继续抛出。
- 运行历史可按任务关键字、标识和状态组合筛选，例如 `GET /wind-job/api/v1/namespaces/dev/apps/order/runs?keyword=report&status=FAILED`。终态运行从完成时起计留存期，分片、尝试和日志随运行一同清理。在途运行始终保留，操作审计从创建时起独立计时。
- 手动触发和重跑的请求号随对应运行记录保留。记录仍在时可用同一请求号重试。记录清理后复用请求号可能再次执行，须先核实业务结果。省略请求号每次独立受理。
- `jobs.rerun(runId, RerunScope.UNSUCCEEDED, requestId)` 只重跑未成功分片（`FAILED`、`CANCELLED`），保留原输入、计划时间、分片编号和总数。源运行已清理时返回 404。广播局部重跑要求原目标仍在线且支持处理器，否则返回 `409 CONFLICT`。全量广播重跑（`RerunScope.ALL`）按当前在线节点重新规划。
- 可执行示例见 [处理器与游标](tests/src/test/java/com/wind/job/tests/WorkerEndToEndTests.java)、[Spring 装配](tests/src/test/java/com/wind/job/tests/SpringBootStarterTests.java) 和 [多副本与租约故障](tests/src/test/java/com/wind/job/tests/LeaseProtocolTests.java)。
