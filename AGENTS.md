# 璇玑（Wind Job）项目行动约定

## 项目依据

- 先读[项目宗旨](docs/项目宗旨.md)，再读[设计](docs/设计.md)。宗旨记录目标与取舍，设计记录现行概念、机制和协议；源码与测试确认实现状态。
- 以 ElasticJob 能力为基线；坚持抽象简洁、部署与接入简单、默认云原生且不绑定 K8s。
- 这是 Wind 基础设施项目，使用 `wind-middleware` parent 与 `${revision}`；不套业务项目的 face/biz/impl 分层。
- 旧实现保留在 tag `legacy-v0`，只作为行为参照；v2 不做兼容与数据迁移。

## 设计与实现

1. 每个改动先说明消费者、目的、不变量和可观察结果，选择完整满足需求的最简单实现。不为形式增加接口、工厂、策略、配置或透传服务。
2. 规则在 `server` 的 `domain` 包实现（领域对象自带状态转换）；`store` 只做 SQL 与映射，不编排用例；`service` 划定事务并编排用例。不新增存储 SPI。时钟、触发和分配依赖接口，数据库方言负责建表与取时。
3. 业务只依赖 `core`，保持零 Spring、零 Jackson、零 Netty 依赖；其中 `com.wind.job.core.protocol` 子包承载 Worker 通信报文、传输鉴权、`ProtocolErrorCode` 和 `WindProtocolException`。Server 内部模型不进入 `core`。
4. 对外业务能力使用 `Wind` 前缀（`WindJobHandler`、`WindJobContext`、`WindJobWorker`）；领域模型和内部类型不加前缀。异常根类为 `WindJobException`。
5. 状态只用设计第 3 节定义的枚举；新增状态、字段或协议前先更新设计并说明它解决的问题。
6. 文档只记录现行结论，不累积历轮过程；影响概念、协议或接入方式的改动同步更新 `docs/设计.md`。

## 必须保持的调度语义

- 任务按 `namespace → appCode → jobCode` 三级正交隔离（缺省命名空间为 `default`），Job、JobRun、ShardTask、TaskAttempt 各有身份；重试不改写历史，重跑生成新 Run。
- 触发防重依赖条件更新加唯一键。手动触发和重跑在对应运行记录保留期间按命名空间、应用、任务、操作类型和 `requestId` 防重。重跑须锁定仍存在的源运行。局部重跑保留 `FAILED` 与 `CANCELLED` 的原切片。全量广播重新采样同一 `(namespace, appCode)` 在线目标，局部广播原目标离线时拒绝重投。
- 历史清理只处理超过留存期的终态运行及所属明细，审计按创建时间独立过期。多副本分批取锁、跳过已锁记录，每批独立提交。
- 领取先按集群和运行配额分配。非广播分片滞留满两个探测周期才允许用剩余槽位补领。多 Server 并发执行任一循环都必须安全。
- 租约至少覆盖三个心跳周期。每次注册重置 `heartbeat_seq`，旧序号只返回各尝试标识对应的指令。未确认、未上报的领取经过两个心跳周期方可按孤儿收回，不扣预算。
- 续租与回报校验持有者和 `attemptEpoch`。回收器按 Job、JobRun、ShardTask 的顺序取锁后复核租约到期时间。仍持有当前代次的真实回报即使略晚于到期时间也应采纳。已结算或改派返回 `409 LEASE_FENCED`。
- 失联结果未知记为 `LOST`，主动归还记为 `WORKER_SHUTDOWN`，超时与人工取消分别记为 `TIMED_OUT` 和 `CANCELLED`。先发生的停止原因优先。
- 纯 `WindJobHandler` 支持一码多配，不建作业。启动注册时 `WindJob` 按 `getIgnoreProfiles()` 排除环境，按 `isOverwrite()` 决定是否覆盖已有配置。`WindJobCursorReader#next` 保持无状态且不声明受检异常，`WindCursorJobHandler` 在分片局部推进游标，空批不消费、末批消费后即停。
- 不承诺业务恰好一次；业务幂等是接入前提。

## 通信与执行

- Server 的 Netty 4.2 EventLoop 不等待 JDBC、业务处理或长轮询结果。请求在受限虚拟线程中执行，过载返回 `503 SERVER_BUSY`。禁止使用已过时的网络 API。
- `tryClaim` 只执行一次短事务。`WindJobLongPollBroker` 按 `(namespace, appCode, handlerName)` 等待提交后的唤醒。每个请求挂起时不占线程、不查库，副本只在有等待者时每轮合并探测一次。断连取消等待，关停以空列表结清挂起请求。
- Client 使用 JDK HttpClient，保持零 Netty 依赖。默认三分钟轮换连接池，通信失败或 5xx 切换地址。静态配置和首次明确拒绝同步失败，暂时不可达时后台退避注册。
- Worker 按 `ShardAttemptDirective.attemptId` 匹配指令。失联满租约时长本地自围栏。先协作停止，一个心跳间隔后仍未退出才中断一次。线程绑定与解绑必须互斥。
- 分片默认运行于虚拟线程，所有执行器均受 `capacity` 限制。外部执行器由调用方关闭。执行线程优先通过可选 `wind-tracer`（JDK 25 `ScopedValue<WindTraceContext>`）绑定 32 位十六进制 `traceId` 与任务上下文变量（未启用 Wind MDC 适配时回退标准 SLF4J MDC 逐键恢复），通过公开 `WindJobLogCollector` SPI（可选对接 `wind-logging` 的 `MaskingMessageConverter` 脱敏与 `MiddlewareTagTurboFilter` 分流，支持开关关闭）采集有界尝试日志。捕获处理器与拦截器的 Throwable，保存摘要和尝试日志。Error 与明确不可重试异常禁止重试，VirtualMachineError 尽力回报后继续抛出。
- `GET /metrics` 仅接受 `GET`，支持配置独立只读指标令牌或复用主鉴权令牌，指标标签严禁包含 `namespace`、`appCode`、`jobCode`、`runId`、`workerId` 等动态标识。控制台支持免建用户表的三态会话门禁（`WIND_JOB_CONSOLE_USERS` 签发仅限管理 API 的无状态短期 HMAC 票据并强制绑定审计 `operator`）。业务状态计数与 `RUN_FAILED`、`ATTEMPT_LOST` 告警仅在事务提交后更新或进入有界非阻塞队列，外部通知阻塞、异常或脱敏日志不得影响调度事务或泄露 Webhook 查询凭证。

## Java/Wind 约规

- JDK 25；源码设计、实现与 CR 读取 `wind-coding-conventions` 的通用 Java 规则；项目不是业务服务，Wind 业务分层专项不适用。
- 中文注释与文档。公共类型与非自解释方法使用多行 Javadoc，说明职责、边界与失败语义。使用 JSpecify 标识可空值，校验不可信输入与业务不变量，不重复断言受信的非空契约。测试方法使用 `testXxx` 命名，测试类以 `Tests` 结尾。
- 当前没有共享的 IDEA Code Style；按邻近代码保守编辑，不全仓格式化。

## 验证

- 从项目根目录用 JDK 25 执行（父 POM 默认跳过测试，必须显式打开）：

  ```sh
  mvn -o -B -ntp clean verify -Dmaven.test.skip=false -Dtest.ignore.failure=false -Dtests.fork.count=1
  ```

  当前机器已验证的 Maven 为 `/Users/wuxp/Development/apache-maven-3.6.3/bin/mvn`，JDK 为 `/Users/wuxp/Library/Java/JavaVirtualMachines/temurin-25.0.4.1/Contents/Home`。离线构建要求依赖已缓存，缺依赖与代码失败分开报告。
- 测试验证外显行为：状态、持久化事实、协议响应与并发/故障边界；不断言私有调用顺序。领域规则用纯单元测试，存储与用例用 H2 内存库，跨进程场景放在 `tests`。
- `WIND_JOB_TEST_MYSQL_URL` 会启用真实建表和全库清理测试，仅可指向获授权、本次独占的全新 MySQL 空库。未配置时该项跳过，H2 兼容模式不能证明真实 MySQL 行为。
- Java 源码执行 `check_wind_conventions.py --profile java --root .`，Console 从仓库根目录运行 `npm --prefix console run build`。
- 公共契约用 JDK 25 的 `javadoc -Xdoclint:all,-missing` 检查 `core`。Record 文档使用 `@param` 时必须覆盖全部组件。
- 项目规则不授予推送、部署、生产数据或破坏性操作权限。
