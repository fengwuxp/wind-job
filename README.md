# Wind Tianshu · 天枢

面向常驻 Java/Spring 应用的分布式任务调度基础设施。以 ElasticJob 能力为基线，追求清楚的业务入口、可靠的运行与恢复、简单的接入和部署；默认面向云原生，核心不绑定 K8s。

项目目标见[项目宗旨](docs/项目宗旨.md)，概念与边界见[核心设计](docs/core顶层设计.md)，实现状态见[任务计划](docs/任务计划.md)。

## 当前可以验证什么

已有 `core`、`client`、`server` 和 `tests`。下面的业务示例使用正式 Java Worker/Server、测试 H2 Store 和业务表，通信为进程内调用；另有缺省无鉴权的 HTTP v2 接入和真实回环网络用例。生产 JDBC、监听部署组装、正式 Cron、Spring Boot Starter、Console 和镜像仍待实现。

从项目根目录使用 JDK 25 和已配置 Maven 运行：

```sh
mvn -o -B -ntp -pl tests -am test \
  -Dtest=DeveloperJobUsageTests \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dmaven.test.skip=false \
  -Dtest.ignore.failure=false \
  -Dtests.fork.count=1
```

离线运行要求父 POM 和依赖已缓存。完整、可编译的接入与关闭代码位于 [DeveloperJobUsageTests](tests/src/test/java/com/wind/tianshu/DeveloperJobUsageTests.java)；测试里的快速轮询参数不是生产默认值。

| 使用场景 | 示例方法 | 可观察结果 |
| --- | --- | --- |
| 普通任务 | `testOrdinaryJobUsesTypedInputAndReplaysAcceptedTrigger` | 本次日期覆盖默认参数；重复请求得到同一运行，逐条业务记录只处理一次 |
| 分片任务 | `testFourShardsOnTwoWorkersRetryOnlyFailedShard` | 四个逻辑片交给两个 Worker；写入前失败的片重试，成功片不重跑，失败/成功尝试都保留 |
| 单批数据流 | `testSingleBatchLeavesRemainingBusinessRecordsForAnotherRun` | 一次取两条并处理后结束，剩余业务数据保留；本轮成功不代表全部业务数据已处理 |
| 循环数据流 | `testStreamingProcessesPendingBusinessRecordsUntilEmpty` | 反复取两条、提交业务结果，空批结束；其它业务日期保持不变 |

这些是构造的代表场景，尚不代表现行业务应用已经迁移。示例的逐条计数证明本次测试的业务结果，不构成跨系统副作用恰好一次保证。

## 开发者的使用路径

**1. 实现业务处理器，绑定输入和能力。** `WindJobHandler<P>` 接收类型化参数和 `WindJobExecution`。通过 `execution.context()` 获得本轮分片，通过 `execution.checkActive()` 在业务检查点响应停止。Handler 实例可能被并发调用，不能将本次执行状态放在共享字段中；业务异步操作应在返回前确认结束。

`HandlerBinding<P>` 将稳定的 `handlerKey`、参数解码函数、Handler 和 `HandlerCapability` 绑定。示例使用 `LocalDate::parse` 解码日期字符串；HTTP 信封采用 JSON，不要求所有业务输入也使用 JSON。普通任务默认为一个逻辑片，分片任务使用相同业务入口。

**2. 声明业务允许的恢复范围。** `RecoveryMode.NONE` 不自动恢复，`AFTER_FAILURE` 允许已确认失败后的重试，`INCLUDING_UNCONFIRMED` 还允许结果不明时恢复，需要业务能够承受重复甚至与尚未退出的旧执行并行；租约到期不能保证旧执行退出。当前同任务跨 Run 的旧未知风险仍保守阻断，不能据此认为后续运行都可自动恢复。管理配置不能越过处理器声明的上限。示例只在写入前注入一次失败；它不证明任意外部副作用都可安全重试。`maxAttempts` 是计入业务预算的尝试总数，确定未开始的 REJECTED 不计入预算，但历史 attemptNumber 仍增加；它不是额外重试次数。

**3. 启动应用内 Worker。** 非 Spring 应用显式组装 `WindJobWorker`；它通过 `SchedulerClient` 通信，不访问调度数据库。`start()` 声明能力并启动领取，容量、开始许可、续租和结果回报由框架管理。实际进程每次启动应生成新的 workerId；示例的固定名称只用于测试。参数和生命周期的自动装配留给后续 Starter。

**4. 由管理入口建立任务并触发。** 使用 `WindJobScheduler.createJob` 指定默认参数、执行策略和分片，再使用 `triggerJob` 受理运行。创建是管理动作，不应照搬成每次业务应用启动都覆盖配置；示例每次从空库建立任务。高恢复策略依赖已登记能力，示例先启动 Worker。一次逻辑触发使用稳定 requestId，超时重试复用它及原参数；新的业务运行使用新的请求身份。

**5. 查询结果并正确退出。** `triggerJob` 返回表示已受理；通过 `findRun`、`queryWorkItems`、`queryAttempts` 查看运行、分片和尝试。当前分片持久视图仍为过渡类型 `JobWorkItem`，不要根据 workKey 猜测片号。Server 的恢复扫描需要显式启动。关闭时停止 Worker 领取、等待业务和回报收敛，关闭 Server 扫描并等待退出；发送 shutdown 不等于业务已停止。

数据流使用 `WindDataflowJobHandlers.singleBatch` 或 `streaming` 组合业务 `fetch/process`。业务提交标记、事务和幂等由业务系统承担，框架不保存逐条业务进度，也不保证从任意业务位置断点继续。

## 通信与部署方向

当前按可信内网缺省不鉴权，不需要配置 Token、调用登录或登记接口。应用与每次启动的新进程 ID 只是声明身份；Server 按二者组合校验执行归属，不将其称为已经认证。完整流程及迁移边界见核心设计第 4.3—4.4、5.5、6.5 节。

首个远程适配已采用 HTTP + JSON、连接池复用和有限请求超时。Worker 当前按固定间隔轮询，退避/抖动尚未实现。实例心跳用于在线观察，Attempt 续租用于确认执行权；SSE 可作为后续通知优化，不作为领取与恢复的必要条件。长轮询须先验证现有租约计时，详细取舍及未实现边界见[核心设计第 6.5 节](docs/core顶层设计.md#65-clientserver-通信心跳与通知)。

远程接入使用 [HttpSchedulerClient](client/src/main/java/com/wind/tianshu/client/http/HttpSchedulerClient.java)：构造参数为 `/worker/v2/` 服务地址、应用标识和请求超时。构造时生成进程 ID，直接用 `workerId()` 组装 `WindJobWorker`，无需 `connect()`；同一运行时内复用 Client 保持进程身份，新的运行时使用新实例。原来的 Handler 和能力绑定无需改动。先关闭并等待 Worker，再关闭 HTTP Client。HTTP 适配不代理管理接口，创建/查询任务仍由 Server 的管理用例承担。

Server 直接以 `WindJobHttpHandler(scheduler)` 挂载到 HTTP 宿主，缺省不安装认证能力。只保留 [WorkerRequestAuthenticator](server/src/main/java/com/wind/tianshu/server/http/WorkerRequestAuthenticator.java) 接口，宿主将来可通过另一个构造器提供检查；当前没有内置 Token、JWT、会话或自动启用逻辑。宿主仍负责监听、网络访问范围、超时、并发上限和关闭，当前不提供一键生产启动。

[HttpSchedulerClientTests](tests/src/test/java/com/wind/tianshu/HttpSchedulerClientTests.java) 可用上方命令将 `-Dtest` 改为 `HttpSchedulerClientTests` 执行。它需要绑定本机回环端口，验证无凭据接入、归属与请求重放、回报提交后响应失败、可选认证钩子、超时及消息校验。测试仍使用同一 JVM 和 H2；替换 Server 处理器模拟共享存储下的副本切换，不等同于真实负载均衡、跨进程重启或生产部署验证。缺省模式不提供防止主动身份冒用的认证保证；实例心跳尚未实现。

旧 `/worker/v1/` 路径不再提供，v2 拒绝旧版本消息；旧认证实现及认证 Store 方法已移除，但没有自动删除旧身份、运行或回执数据。仓库内调用方已迁移，外部旧 Client 需在排空或核实在途运行后协调升级，不自动混用两种接入语义。

K8s 环境通过 Service DNS 接入 Server，其他环境使用配置地址或已有发现适配；core 不引入注册中心 SDK。Server 与 Console 计划分别以镜像部署，业务应用依赖 Client/Starter。这些是设计方向，当前示例不是生产部署教程。
