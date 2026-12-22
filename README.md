# Wind Tianshu · 天枢

面向常驻 Java/Spring 应用的分布式任务调度基础设施。以 ElasticJob 能力为基线，追求清楚的业务入口、可靠的运行与恢复、简单的接入和部署；默认面向云原生，核心不绑定 K8s。

项目目标见[项目宗旨](docs/项目宗旨.md)，概念与边界见[核心设计](docs/core顶层设计.md)，实现状态见[任务计划](docs/任务计划.md)。

生产默认使用H2内嵌文件，单活动Server＋多Worker；多Server高可用是核心能力，配置共享数据库后启用。当前已完成能力及集群实现边界见下文，不以多个 Worker 代替调度 Server 高可用。

## 当前可以验证什么

已有 `core`、`client`、`spring-boot-starter`、`server`、`jdbc` 和 `tests`。`jdbc` 提供单活动 Server 的 H2 内嵌文件适配；正式 Java Worker/Server 已可消费它。原 H2 模拟测试继续保留，HTTP v2 有真实回环网络用例，配置更新和 Cron 已接入同一执行规则。已有单Server监听与扫描宿主及镜像配方；已有最小管理HTTP；Spring Boot Starter已提供条件装配；Console已提供最小管理网页，历史重跑已提供 Java/Store、管理 HTTP 与网页入口；网页日志首版已提供 Java/HTTP/Starter/Console 链路，共享JDBC已有H2验证，真实MySQL和容器运行仍待验证。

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

## Spring Boot 应用接入

应用引入 `com.wind.tianshu:wind-tianshu-spring-boot-starter:${revision}`，声明现有 `HandlerBinding<?>` Bean即可。当前核验基线为JDK25、父POM管理的Spring Boot4.1.0／Spring7.0.8；未验证Boot2/3兼容。Starter仅依赖Client/core与Boot装配，不启动Server或调度数据库。

普通接入只需根地址和应用名，协议路径由框架补齐：

```yaml
spring:
  application:
    name: billing
  lifecycle:
    timeout-per-shutdown-phase: 30s
wind:
  tianshu:
    server-uri: http://tianshu-server.tianshu.svc.cluster.local:8080
```

应用以已有HandlerBinding绑定参数解码器、处理器与安全能力，不增加任务注解或第二套任务定义。完整可编译样本见 [WindJobStarterTests](tests/src/test/java/com/wind/tianshu/WindJobStarterTests.java) 的BusinessApplication：按LocalDate取指定日期的待处理记录，按逻辑片号分配，更新业务已处理标记。样本只在tests模拟，不代表现有业务项目迁移或业务恰好一次。

默认enabled=true，但只有存在HandlerBinding Bean才启动；enabled=false或无绑定时不创建Worker运行资源、不联系Server。应用自行提供WindJobWorker或WindTianshuWorkerLifecycle Bean时自动配置退让，资源管理由应用承担。有效绑定激活后，缺地址/应用、非法配置、重复handlerKey或能力声明失败会使上下文启动失败并清理自有资源，不静默把任务当成已接入。

需要本地诊断时，可声明一个 `BiConsumer<JobContext, Throwable>` Bean；Starter将其接入Worker已有失败回调，覆盖Handler及输入解码失败。Bean方法应保留完整泛型类型，多个候选遵从Spring的`@Primary`选择；无法唯一选择时在联系Server前启动失败。没有Bean仍只记录执行身份和异常类型。回调同步且可能并发，必须快速有界，由应用负责原始原因的脱敏、访问和保存；回调的RuntimeException不改变业务结果，远端仍只保存受控摘要。可编译示例与异常反例见上述测试的DiagnosticApplication；无需接管Worker生命周期或引入日志平台。

原有WindTianshuWorkerLifecycle三参构造器保留，新增可选回调重载。自动配置Bean工厂方法增加ObjectProvider参数，直接调用该方法的外部源码需调整并重编译；通常的Spring自动发现接入不受影响。

应用声明优先取wind.tianshu.application，未设置才使用spring.application.name；需为1—256个可见ASCII字符且不含空白，以匹配现有Worker HTTP头。每个新上下文创建新的HTTP Client及workerId。Starter仅声明处理器并领取任务，不创建、更新或覆盖Server管理配置。

| 可选属性（前缀wind.tianshu） | 默认值 | 作用 |
| --- | --- | --- |
| enabled | true | 是否自动装配；仍需本地绑定 |
| application | spring.application.name | 应用声明，不是认证身份 |
| capacity | 4 | 本实例执行占用上限，1—128 |
| request-timeout | 5s | 单次HTTP请求上限 |
| poll-interval | 1s | 两轮周期领取之间的等待时间。连续空领取保持该间隔，任务完成释放容量时会立即补位。开始、释放和回报的重试独立计时 |
| renew-interval | 5s | 执行续租间隔 |
| safety-margin | 1s | 本地授权安全余量，可为0 |
| status-interval | 10s | 实例观察上报间隔 |
| shutdown-grace | 20s | 回报及本地同步停止等待宽限 |

默认时序面向当前Server的30秒租约，使用自定义Server租约时需配套调整；它们不替代任务自己的attemptTimeout/runTimeout。server-uri只接受HTTP/HTTPS根地址，不能携带凭据、查询、片段或/worker/v2/等路径。

关闭时停止领取，在宽限内等待业务及回报；只有Worker实际退出后才关闭Client、完成Spring停止回调。超过宽限仍保留一个收尾等待任务，不能把业务标记为已退出。Spring自己的phase超时后可能继续销毁其他业务Bean，destroy还可能再等待一次shutdown-grace，因此Context.close总时长不是简单等于20秒。应用应保证正常短任务能在预算内完成，并让Spring phase预算覆盖宽限；超时后的在途业务依赖可用性仍无保证。当前生命周期不参与Spring pause/restart，停止后重新接入使用新上下文。

### 发布时让出长任务

可依据业务持久进度重新获取剩余记录的 Handler，可显式声明 `new HandlerCapability("dated-batch-v2", RecoveryMode.NONE, true)`；第三项 `safeYield` 缺省为 false，与失败重试/未知恢复档位独立。使用 `WindDataflowJobHandlers.streaming` 时每批之间已有停止检查，普通 Handler 可在业务安全边界调用 `execution.checkActive()`。一次批次必须完成提交或可确认回滚后再响应停止，不能遗留仍在异步写入的业务操作。

Worker 关闭时停止领取，仅向这些绑定请求协作退出。Handler 真正退出后才回报，Server 原子确认后把原分片重新置为 READY，保留同一 Run、分片与参数；尝试记录为 YIELDED，下一次代次递增。YIELDED 不消耗 `maxAttempts`，不等待失败 `retryDelay`；已取消、已截止和未确认旧执行仍按原规则处理。正常返回始终表示成功，不会因为恰逢关闭被改成让出。

样例见 [WorkerYieldTests](tests/src/test/java/com/wind/tianshu/WorkerYieldTests.java)：业务 H2 表按处理状态续做，两个 Spring 上下文通过真实 HTTP 接同一文件 Store。关闭请求、停止检查或宽限到期都不证明已经退出；未在宽限内退出/回报仍走既有未知恢复。Spring phase 预算应覆盖业务安全边界和回报，无法强制保证不合作的长任务安全交接。

旧构造器与旧 JSON 缺字段均按 false；旧 Run 不自动升级安全声明。启用新能力应先升级 Server，再以新的 handlerKey/contractId 配置新任务或迁移定义，避免同名混合能力相互冲突。写入 YIELDED 历史后旧二进制不能保证可读取；升级前须保留一致备份，不能直接降级打开已写入新状态的文件。此能力不提供管理端远程迁移命令，也不提供业务检查点存储或跨系统恰好一次。

## 存储与部署选择

开发验证默认使用 H2 内存模式；生产默认使用 H2 内嵌文件模式，无需额外安装数据库，配置外部数据库后可运行多 Server。三种使用方式共享业务 Handler、执行协议和核心规则：

| 场景 | 存储方式 | 运行边界 |
| --- | --- | --- |
| 开发与普通行为测试 | H2 内存库 | 当前由 tests 装配；多 Server 进程测试经 H2 TCP 访问同一内存库，进程关闭后不保留数据 |
| 默认生产部署 | H2 内嵌文件库 | 一个活动 Server＋多个 Worker，持久目录必须保留；Server 重启期间调度暂停 |
| 自定义数据库与集群 | 外部共享数据库 | 多个 Server 使用同一原子存储；数据库自身可用性单独保障 |

正式文件持久化、恢复和迁移测试仍使用临时文件，不改成内存测试。独立 main 目前始终默认文件模式，没有自动识别开发环境并切换内存库的逻辑。外部接入可直接配置 JDBC URL、账号和密码，特殊环境仍可提供 DataSource Provider；连接配置不代表任意 JDBC 数据库均已兼容。H2 的 MySQL 兼容模式仍是 H2。

## 多 Server 集群接入

选择多Server部署时，多个调度Server共享一份原子状态，单节点退出后由其他节点继续服务。共享数据库沿用 MySQL 选型；`JdbcSchedulerStore` 提供共享事务适配，H2 MySQL 模式用于行为验证。独立入口已增加 shared 组装，并通过本机两个独立 Server JVM 的 H2 TCP 行为验证；真实 MySQL、数据库 HA 与镜像运行仍待验。现有内嵌库只允许一个活动 Server，不能把 replicas 改成多个并共同挂载目录。

[SharedServerApplicationTests](tests/src/test/java/com/wind/tianshu/SharedServerApplicationTests.java)新增本机独立Server异常退出验证：领取或成功回报已提交、响应未完整交付时强制终止A，原Worker经同一测试入口向B重放，保持原请求/Attempt、业务调用与历史，并由B接受完成新Run。测试使用正式内置JDBC池和共享H2内存库；代理控制路由及响应时点，不证明生产负载均衡摘流、跨主机、数据库HA或跨节点续租时序。

同一测试还覆盖提交前退出：在真实事务已写齐运行／两片／回执或两片授权后、JDBC提交前强制终止A，确认未提交事实回滚；B沿相同请求正文及声明身份完成完整受理或授权，重复请求不新增事实。故障Driver仅在tests中使用，生产实现不增加故障开关；本片验证调度事务原子性，不执行业务Handler，也不验证自动入口切换。

共享库断链恢复也由同一测试类验证：保留H2内存库及keeper，停止TCP接入，使旧连接和新建连接都失败；两Server的新受理/领取返回503，就绪下降而存活仍可响应。恢复同库同端口后，原请求跨节点重放、两节点扫描和新Cron周期继续。周期用例在断链前等待Worker退出，恢复后创建新Worker；在途租约及原Worker跨断链接续另行验证。

在途租约过期已有两项集群用例：断开数据库接入并用原库时间等待实际租约过期后，NONE保留原轮UNKNOWN；INCLUDING_UNCONFIRMED在预算与整轮期限仍允许时，以同Run、同片的新Attempt继续。旧Handler刻意保持未退出，新尝试成功仍保留旧EXPIRED及未解除风险；旧身份的开始、续租和回报均被拒绝。样例通过业务键的原子条件更新防止重复效果，调度器不承诺外部副作用恰好一次。

恢复策略的其余边界由 [JdbcSchedulerStoreTests](tests/src/test/java/com/wind/tianshu/JdbcSchedulerStoreTests.java) 补充：AFTER_FAILURE遇到未知过期、尝试预算耗尽和整轮截止都保持UNKNOWN，不能产生新的授权。用例采用两个正式Store及真实数据库时间；这层提供者证据与前述双进程宿主验证分开。集群日志的独立日志库方案见[核心设计7.4.1](docs/core顶层设计.md#741-多-server-有界日志副本实施方案)，当前尚未实现。

Java组合根可通过 `WindJobServerHost.start(sharedStore, bindAddress, httpThreads, shutdownTimeout)` 组装已提供的共享 `ShardedJobStore`；每个节点应有自己的Store实例、连接池和线程资源。Host只拥有监听与扫描资源，启动失败和关闭均不关闭借入的Store。先等待Host实际退出，再由调用方关闭自己的Store/连接池；close超时不能提前释放。原 `start(options)` 仍管理内嵌库与日志资源。

Worker与Console使用稳定服务地址；K8s默认可提供Service寻址，其他环境可使用负载均衡入口。重连不得重建Worker身份或更换未确认请求的ID，入口不能盲目重试非幂等写入。两节点测试代理只验证协议切换，不代表生产负载均衡摘流已验证。新借入Store入口不装配本地日志，日志查询/上传明确404；日志跨节点可用将另行接入共享归档或外部日志能力，不能以本地副本冒充日志HA。

共享适配由调用方提供调度专用 `DataSource`：先在新的专用数据库显式执行 [shared-schema.sql](jdbc/src/main/resources/com/wind/tianshu/jdbc/shared-schema.sql)，再调用 `JdbcSchedulerStore.open(dataSource, mapper, calculator)`。目标 MySQL 使用 InnoDB/DYNAMIC/16KB页；测试H2必须配置MODE=MySQL，以匹配语句取时。open只核对共享格式标记，不建表、不清理、不自动升级；DDL部分失败保留现场，不能补造完成标记强行打开。原内嵌schema3和数据目录不自动迁入共享库。

共享 Store 的公共调用以独立的 READ_COMMITTED 事务提交，支持 Spring 外层事务和已有的 TransactionAwareDataSourceProxy。调度提交不会提交业务事务，业务回滚也不会撤销已返回的授权。

共享领取按就绪顺序跨页匹配处理器。Worker 有一个空位时，通常只锁首个可领取分片所属的任务。批量领取还受文本预算限制，后续放不进本批的正常任务留给下一次领取。旧数据中单片输入超限的任务仍需加锁记录拒绝。各节点以相同顺序锁齐本批涉及的任务，再取数据库时间、复核并发放授权。竞争下实际领取数可以少于请求容量，原请求重放仍返回原授权集合或明确报告失效。见[共享 JDBC 并发测试](tests/src/test/java/com/wind/tianshu/JdbcSchedulerStoreTests.java)。

**领取响应丢失时**，保留同一应用、Worker、请求标识和完整请求内容。Server 核对原批次、冻结输入和当前授权。首次领取期限即使在后续续租成功后也不变。原授权过期返回 `EXECUTION_EXPIRED`，回执与持久范围错配返回 `STATE_CONFLICT`。遇到错配时核对原回执及运行、工作和尝试记录，不能通过换请求标识、修改任务配置或重跑业务来修复。

连接池、连接获取超时及JDBC网络超时由组合根提供；共享Store不创建全局池也不关闭外部DataSource。先关闭Host并确认其实际退出，再关闭Store，最后由调用方释放连接池。提交响应不明返回UNAVAILABLE，按原请求核对；不自动换身份重试业务。共享回执保留完整二进制键，合法最大2072字节不截断；JSON参数沿原非ASCII转义文本方式保真。

### 独立进程的共享模式

独立入口通过 `TIANSHU_STORAGE_MODE=shared` 显式启用共享存储。常规使用者无需编写 Provider，提供下表 JDBC 配置即可使用内置调度专用连接池；Server 复用父 BOM 管理的 HikariCP 7.0.2。数据库仍须受当前 `JdbcSchedulerStore` 方言和 schema 支持：MySQL 为生产适配方向，H2 MySQL 模式用于开发验证。发行未内置 MySQL 驱动，部署时须把核验后的驱动 jar 加入 `lib/` 或 Java classpath。

| 环境变量 | 默认值 | 要求与作用 |
| --- | --- | --- |
| TIANSHU_JDBC_URL | 无，必填 | 非空白 JDBC URL，原样传给驱动；凭据使用独立字段，不嵌入 URL |
| TIANSHU_JDBC_USERNAME | 无，必填 | 非空白账号，原样传给驱动 |
| TIANSHU_JDBC_PASSWORD | 无，必须提供 | 可以显式为空；不 trim，保留密码两端空白 |
| TIANSHU_JDBC_DRIVER_CLASS | 自动发现 | 可选；显式提供时须为非空白、可创建的 JDBC Driver 类，驱动 jar 仍须在 classpath |
| TIANSHU_JDBC_MAX_POOL_SIZE | 8 | 每个 Server 的最大连接数，范围 1—256 |
| TIANSHU_JDBC_CONNECTION_TIMEOUT_MS | 5000 | 从池获取连接的等待毫秒数，范围 250—60000；不等于驱动连接、网络读取、SQL或进程启动的总超时 |

数据库已存在、驱动已加入发行后，在新的专用库上只执行一次 `init`，再在各 Server 副本执行 `serve`。下面的地址和账号仅为配置格式示例，密码由部署环境单独注入：

```sh
export TIANSHU_STORAGE_MODE=shared
export TIANSHU_JDBC_URL='jdbc:mysql://database-host:3306/tianshu'
export TIANSHU_JDBC_USERNAME=tianshu
# 由部署配置提供 TIANSHU_JDBC_PASSWORD；确需空密码时也须显式设置为空。
java -cp 'server/target/wind-tianshu-server.jar:server/target/lib/*' com.wind.tianshu.server.bootstrap.WindJobServerApplication init
java -cp 'server/target/wind-tianshu-server.jar:server/target/lib/*' com.wind.tianshu.server.bootstrap.WindJobServerApplication serve
```

驱动建连和网络等待仍须按所用驱动单独配置、验证；调小池获取超时不能强制终止已在进行的数据库 I/O。上述示例不代表真实 MySQL、容器或数据库 HA 已验收，JDBC配置已通过本机独立进程验证，真实池的失败隔离、提交响应丢失及关闭行为已通过H2用例；全量结果见任务计划。

特殊环境可显式设置 `TIANSHU_DATASOURCE_PROVIDER`，指定 [WindJobDataSourceProvider](server/src/main/java/com/wind/tianshu/server/bootstrap/WindJobDataSourceProvider.java) 实现类，替换内置装配。该类须提供公开无参构造器；实现 jar 及其驱动、连接池依赖加入 `lib/` 或 classpath。`open(environment)` 读取实现自己的配置并创建数据源，`close(dataSource)` 回收资源，open 失败时也由实现自行清理部分资源。显式 Provider 与任何 `TIANSHU_JDBC_*` 环境变量不能混用，空白 Provider 值也会拒绝。embedded 的 init/serve 若携带 Provider 或任意 JDBC 配置会拒绝，防止误连或静默创建本地库；这是对过去忽略这些配置行为的兼容收紧。

shared `init` 显式执行发行内的 `shared-schema.sql`，要求新的 autoCommit 连接；目标已有任何 `t_tianshu_` 表、连接处于已有事务、数据库类型不支持，或 H2 未配置 MySQL 模式时均拒绝。它不清理或修补部分初始化；DDL 可能独立提交，失败现场须先核对，不能手工补造格式完成标记。shared `serve` 只打开已初始化的格式，不建表，不使用本地文件库。每个 Server 进程分别打开自己的 Provider、DataSource、Store 与线程资源，生命周期按 Host 实际退出 → Store 关闭 → Provider 释放数据源收敛；关闭超时不得提前释放在途调用仍使用的资源。

内置池把失败事务清理时的连接 abort 转为逐出，禁止该连接再次借出或回收为可用连接；物理关闭由池执行，可能异步完成，不据此确认远端事务或业务已经退出。提交结果未知仍须使用原请求核对，不能因逐出连接重新执行业务。

shared `serve` 不装配本地日志归档，启用 `TIANSHU_LOG_ENABLED=true` 会拒绝启动，日志上传和查询资源明确返回 404。内嵌日志副本不因切换 shared 而具备集群可用性；共享归档或外部日志接入仍是后续工作。未配置 `TIANSHU_STORAGE_MODE` 时保持 `embedded`，`upgrade` 仍只执行显式文件副本升级，不是共享库迁移命令。

独立 CLI 捕获的普通启动异常以非零退出结束，只输出 `TIANSHU_SERVER_START_FAILED`、异常类型及适用的调度错误码；关闭异常使用 `TIANSHU_SERVER_CLOSE_FAILED`。这两个入口摘要不包含原始 message、cause 或堆栈。第三方 DEBUG、驱动及自定义 Provider 自行输出的日志不在全面脱敏承诺内，部署方须核对其日志配置；凭据应使用独立字段，不能放进连接 URL。

完整边界见[集群设计](docs/core顶层设计.md#618-多-server-高可用主场景与首个运行时切片)。以下单 Server 说明是默认生产部署方式；从 shared 示例切回时须移除 Provider 和全部 `TIANSHU_JDBC_*` 配置，再取消模式配置或显式设置 `TIANSHU_STORAGE_MODE=embedded`。

## 启动单 Server

从仓库根目录使用JDK25完成构建（父POM及依赖需已缓存）：

```sh
mvn -o -B -ntp clean verify -Dmaven.test.skip=false -Dtest.ignore.failure=false -Dtests.fork.count=1
```

该发行路径已在本机用独立JVM验证初始化、健康检查、SIGTERM退出及原目录重启；完整行为用例见 [WindJobServerHostTests](tests/src/test/java/com/wind/tianshu/WindJobServerHostTests.java)。

发行文件是 `server/target/wind-tianshu-server.jar` 和 `server/target/lib/`，两者一起复制。首次初始化专属空目录，再以同一目录启动；重复执行init会明确拒绝，不覆盖原数据：

```sh
TIANSHU_DATA_DIR=/absolute/path/tianshu-data java -cp 'server/target/wind-tianshu-server.jar:server/target/lib/*' com.wind.tianshu.server.bootstrap.WindJobServerApplication init
TIANSHU_DATA_DIR=/absolute/path/tianshu-data java -cp 'server/target/wind-tianshu-server.jar:server/target/lib/*' com.wind.tianshu.server.bootstrap.WindJobServerApplication serve
```

新建库使用 schema 3，已有 schema 1/2 不能由 serve/open 自动升级。关闭并核实源Store已退出后，显式生成升级副本（目标必须不存在且父目录已存在）：

```sh
java -cp 'server/target/wind-tianshu-server.jar:server/target/lib/*' com.wind.tianshu.server.bootstrap.WindJobServerApplication upgrade /absolute/path/old-data /absolute/path/upgraded-data
```

升级不读取TIANSHU_DATA_DIR，不启动HTTP或扫描。工具持有源目录和数据库文件锁，只读复制原库，schema 1 在新副本回填受理时间并建索引，schema 2 核对原时间列/索引/快照，最后标记为 schema 3；原快照、运行/分片/尝试、请求回执保持。升级标记仅在校验、同步、关闭和文件同步均成功后撤销；失败保留源库与隔离副本，勿手动删除标记强行serve，修复原因后使用新的目标目录重试。DDL可能独立提交，不能承诺失败副本事务回滚。

确认升级成功、原实例及旧执行已隔离后，将TIANSHU_DATA_DIR切到升级目录启动新版本。切换前可继续保留原库；切换后新库一旦产生新受理、授权或结果，直接回旧快照会丢失事实，不能无损自动回滚。只支持 schema 1/2 的旧程序不能打开 schema 3。此工具的本机验证不证明断电/PVC或目录元数据的持久保障，实际部署仍需演练。

| 环境变量 | 默认值 | 作用 |
| --- | --- | --- |
| TIANSHU_STORAGE_MODE | embedded | embedded 使用内嵌文件库；shared 使用 JDBC 配置或自定义 Provider 提供的共享库 |
| TIANSHU_DATASOURCE_PROVIDER | 未配置时使用内置 JDBC 装配 | shared 的可选扩展；实现类须有公开无参构造器，不得与任何 TIANSHU_JDBC_* 配置混用 |
| TIANSHU_DATA_DIR | ./data | embedded 模式的专属持久目录，serve要求已经初始化 |
| TIANSHU_BIND_ADDRESS | 0.0.0.0 | HTTP绑定地址 |
| TIANSHU_PORT | 8080 | HTTP端口，0表示由系统分配并在启动输出实际端口 |
| TIANSHU_HTTP_THREADS | 16 | 固定HTTP线程数，等待队列有界 |
| TIANSHU_SHUTDOWN_SECONDS | 30 | 等待本地HTTP、健康和扫描退出的预算 |
| TIANSHU_LOG_ENABLED | false | embedded 是否启用独立日志副本；true时必须同时提供下列三个预算变量，shared serve拒绝启用 |
| TIANSHU_LOG_DIR | `${TIANSHU_DATA_DIR}/logs` | 独立日志目录，不与调度库目录混用 |
| TIANSHU_LOG_RETENTION_DAYS | 无（启用时必填） | 从 Attempt 创建时间计算的固定保留天数 |
| TIANSHU_LOG_MAX_ATTEMPT_BYTES | 无（启用时必填） | 单 Attempt 日志预算，至少 4096 字节 |
| TIANSHU_LOG_MAX_TOTAL_BYTES | 无（启用时必填） | 日志根总预算，需额外容纳归档元数据 |

Worker连接 `http://<host>:<port>/worker/v2/`，缺省无需凭据。GET `/health/live`表示宿主仍能响应，GET `/health/ready`表示正在接单且近期存储检查成功；返回200或503，不返回内部诊断。就绪不是业务结果或执行权证明，满载时探针也可能不可达。直接Java宿主使用 `WindJobServerHost.start(options)`，必须在JVM启动前自行配置HTTP全局超时；main则在HTTP初始化前设定默认限制，`-D`可显式覆盖。本机JDK25请求/响应时限实际单位为秒，跨JDK升级需重新核验。

扫描诊断使用 `GET /management/v1/server/scans`，无需查询参数，响应为v1信封，result固定包含scheduling和reconciliation。它只读本实例内存快照，不读取调度库；两项独立采样，重启后重新开始，不是持久审计或集群健康判断。后台尚未启动为NOT_STARTED，在途为RUNNING；完整遍历且无局部拒绝为SUCCEEDED，有隔离项但扫完为PARTIAL，整体异常为FAILED，因停止实际退出为INTERRUPTED。空轮也能成功，不代表受理过任务或完成业务。

**就绪为 200 但恢复为 PARTIAL 时**，先核对 `reconciliation.failure` 的 `jobKey`、`runId` 和 `code`。正式 JDBC 的启动和就绪采样检查候选页能否读取，恢复扫描逐条核对运行快照。可定位的运行快照损坏会阻止该运行获得新授权，其他健康运行仍可领取和收尾。原批重放不会剔除异常分片后返回部分成功。应核实并恢复原持久事实，避免根据当前配置重建历史或直接重跑业务。修复后检查后续扫描和该运行的状态。数据库不可用仍会导致就绪检查失败。

startedAt/finishedAt/lastSucceededAt来自Server观察时钟，不是Store授权时间；在途finishedAt为null，关闭请求或等待超时不伪报结束。finishedAt描述扫描处理阶段结束，失败回调可能尚未返回，线程实际退出仍需awaitTermination确认。examined是本轮已进入处理的任务/运行数，rejected是隔离拒绝数；failure只保存本轮最后一条code/type和适用jobKey/runId，不包含原始异常正文。读取诊断不会刷新成功时间；新轮次只保留自身状态，历史完整成功时间单独保留。HTTP200表示快照读取成功，即使某种扫描FAILED；方法不支持405，参数不支持400，未装配资源404，读取失败503。

直接Java组装可使用WindJobServer四参构造器提供 `BiConsumer<ScanObservation, Throwable>`，接收已发布快照和原始失败原因；两种扫描可并发同步回调，必须快速有界，由宿主负责脱敏与保存。回调RuntimeException不会改变扫描分类或阻止后续目标处理；旧构造器及默认发行Host仅记录稳定摘要，不代表已接入原始日志设施。诊断仅覆盖后台完整轮次，直接调用单页扫描仍沿原异常/停止语义，不更新整轮观察。该接口与ready/live含义分开；共享HTTP线程池饱和时诊断请求也可能不可达。

SIGTERM触发关闭：先停止接单并撤销就绪，停止扫描，排空HTTP与本地线程，最后关闭文件Store。超时返回或记录未退出，不提前释放仍在使用的存储；远端Handler不由Server强杀。设备IO不能被此预算强制中断，部署终止宽限应留出余量。

当前宿主提供Worker接口、最小管理HTTP与健康探针。创建/查询/触发、配置更新、暂停/恢复/退役、运行取消和对应历史可通过下方HTTP使用；分片核实及处置历史也已接入；历史重跑及来源审计已接入，自动导入尚未交付，Console已提供下述最小管理网页，既有Java管理能力继续可用。

## 控制台

`console/` 已提供最小任务工作台，通过同源代理消费正式管理 API。可在网页创建和修改任务、触发、启停/退役、请求取消，以及逐层查看运行、分片、尝试和操作记录。展开“Worker 最近上报”可查询本应用实例的阶段、容量、观察时间与处理器能力快照。普通内网 HTTP 支持安全随机请求身份；网络结果未知时保留原命令重试，版本冲突不会自动覆盖配置。

Console采用React + TypeScript + Vite + Ant Design，状态使用React自带能力，不引入MobX、路由或查询框架。从仓库根目录先运行 `npm --prefix console ci`，再运行 `TIANSHU_SERVER_URL=http://127.0.0.1:8080 npm --prefix console run dev`，访问 `http://127.0.0.1:8090`。`npm --prefix console run build` 执行类型检查并产出dist静态资源；独立Nginx镜像配方、接入方式及限制见 [Console说明](console/README.md)。该前端工程不加入Maven reactor。

当前已有历史重跑和执行日志入口。日志采集默认关闭；显式启用时需应用提供具名脱敏器，Server 使用独立有界日志目录保存 Attempt 副本，Console 以纯文本分页查询。日志故障、缺失和截断不改变业务结果；这不等于完整日志平台。本机以正式Server/HTTP Worker/H2业务表完成浏览器流程验证，实际容器和持久卷验收仍未完成。

## 管理 HTTP v1

以下路径相对 `/management/v1/applications/{application}/jobs`。路径标识按UTF-8逐段百分号编码，斜线必须编码成 `%2F`，`+`保持原字符；查询参数也不按表单规则将`+`转为空格。应用字段是可信内网声明范围，不构成认证。现有Worker HTTP头对应用字符有约束，业务接入使用稳定ASCII应用标识；任务名可使用中文，不能把管理路径Unicode支持理解成Worker应用头已支持中文。

| 方法与路径 | 结果 | 分页参数 |
| --- | --- | --- |
| POST 集合根 | 创建定义或重放相同定义，200 | 无 |
| GET 集合根 | 应用内任务列表 | afterName、limit |
| GET /{name} | 单任务定义 | 无 |
| POST /{name}/runs | 手动触发，202仅表示已受理 | 无 |
| GET /{name}/runs | 运行历史 | afterRunId、limit |
| GET /{name}/runs/{runId} | 单次运行 | 无 |
| GET /{name}/runs/{runId}/shards | 分片工作列表 | afterWorkItemId、limit |
| GET /{name}/runs/{runId}/shards/{workItemId} | 单个分片工作 | 无 |
| GET /{name}/runs/{runId}/shards/{workItemId}/attempts | 执行尝试历史 | afterAttemptNumber、limit |
| POST /{name}/runs/{runId}/shards/{workItemId}/resolutions | 接受核实或处置，200返回首次工作快照 | 无 |
| GET /{name}/runs/{runId}/shards/{workItemId}/resolutions | 核实及处置历史 | afterVersion、limit |
| PUT /{name}/configuration | 条件更新完整配置，200 | 无 |
| GET /{name}/configuration-changes | 配置变更历史 | afterVersion、limit |
| POST /{name}/state-changes | 暂停、恢复或退役，200 | 无 |
| GET /{name}/state-changes | 状态操作接受历史 | afterSequence、limit |
| POST /{name}/runs/{sourceRunId}/reruns | 按来源快照重跑明确片集合，202 | 无 |
| GET /{name}/runs/{newRunId}/rerun | 本次重跑来源受理审计，200；普通运行404 | 无 |
| POST /{name}/runs/{runId}/cancellations | 取消请求接受，202 | 无 |
| GET /{name}/runs/{runId}/cancellations | 取消操作接受历史 | afterSequence、limit |

成功响应为 `{"version":1,"result":...}`，旧查询的列表result直接为数组；当前视图沿用JobDefinition/JobRun/JobWorkItem/ExecutionAttempt，分片标识仍为 `workItemId`。游标排他，取上一页最后条目的name/runId/workItemId/attemptNumber继续查询；定义使用`key.name`。字符串按Java字符串顺序，旧运行列表不是时间排序。limit默认50、范围1—100；尝试首屏afterAttemptNumber为0，其余首屏省略游标。空页表示当前没有后续项，不承诺分页过程中有全局快照。

近期运行查询使用同一runs集合并显式指定 `order=acceptedAtDesc`：例如 `GET /management/v1/applications/billing/jobs/daily/runs?order=acceptedAtDesc&state=FAILED&limit=20`。可选state、acceptedFrom、acceptedUntil，时间为带偏移的ISO时点，区间左闭右开；查询的是受理时间和调度状态，UNKNOWN不等于未核实，受理时间不等于失败时间。返回v1信封，result为 `{"items":[...],"nextCursor":"..."}`；游标为空时结束，否则原样传cursor。游标绑定任务、状态及规范化时间条件，保留纳秒；不是认证令牌，不承诺跨页快照。新模式不能混用afterRunId，无order的旧模式仍按ID升序返回数组；新参数与游标格式错误400，任务不存在404，不可用503。limit默认50、1—100；整页结果可能提供游标后再读到空页。

Java调用新增 `queryRecentRuns(JobRunQuery)`，外部自定义Scheduler/Store实现需实现新方法并重编译；不以默认空列表掩盖未支持。核心查询对象仅承载任务、状态、受理窗口与精确排他游标，不依赖HTTP/Base64。Console默认使用新模式，时间输入注明本机时区并显示实际UTC条件，切筛选重置列表和游标，已打开详情独立保留。

Worker观察使用同级集合 `GET /management/v1/applications/{application}/workers`，查询参数为 `afterWorkerId`、`limit`。响应仍为v1信封，result每项是 `WorkerObservation(status, observedAt, storeTime)`；后续页取上一页末项的 `status.workerId`，该游标最多512个Java UTF-16单元，空格编码为`%20`、加号为`%2B`。实例快照包含阶段、已占用/总容量和Handler能力。查询不刷新observedAt、不续租、不改变执行状态；空数组表示没有已接收快照，503表示查询不可用。网页手动读取，不设置在线阈值：间隔仅由storeTime减observedAt表达查询时的上报年龄，各页采样时间可能不同。快照较新也不能证明当前在线、Handler健康或可领取工作。

POST使用`Content-Type: application/json`及UTF-8 JSON，不在请求体加version。创建示例（所有字段均需提供，可空字段显式null）：

```json
{
  "name": "daily-report",
  "initialState": "ENABLED",
  "spec": {
    "handlerKey": "scan",
    "parameters": "2026-11-02",
    "executionPolicy": {
      "maxAttempts": 1,
      "recoveryMode": "NONE",
      "retryDelay": "PT0S",
      "attemptTimeout": "PT1M",
      "runTimeout": null
    },
    "sharding": {"count": 4, "parameters": {}},
    "schedule": null
  }
}
```

schedule为null时只手动触发；周期配置为`{"cron":"0 * * * * *","zoneId":"Asia/Shanghai","misfirePolicy":"FIRE_ONCE"}`，使用现有六字段Cron规则。HTTP写入只接收recoveryMode，不能再混传旧replaySafe；initialState只允许ENABLED或PAUSED。分片参数键用从0开始的规范十进制编号，不接受`01`这样的别名。

触发示例为 `{"requestId":"daily-20261102","parameters":null}`；null采用定义默认参数，空串为显式覆盖，两者不是同一个请求。Worker需先声明匹配Handler能力；NONE可先创建定义，缺少能力时触发409且不受理。超时或503可能发生在提交之后，须保留原requestId和原parameters重试，不能换请求身份。创建以应用内任务名和完整内容幂等，已存在不同定义不能覆盖。

请求与响应各最多1MiB，严格拒绝重复、缺失、未知字段和坏类型。管理标识为合法Unicode且最多256个Java UTF-16单元，Worker归属游标上限为512；业务参数不归一化，仍受core单片128KiB输入预算约束。HTTP新建及修改配置最多1024片，这是配置入口的预算，不是全局片数限制；受控Java创建的更大定义仍沿原触发契约处理，不通过当前配置拦截历史请求重放。

错误响应只有`{"version":1,"error":"稳定错误码"}`：非法输入400、找不到或父资源不匹配404、方法不支持405、调度状态/请求冲突409、请求过大413、媒体类型不支持415、不可用或响应超预算503。列表响应过大可减小limit；单条超预算不能靠分页解决。写入已提交但响应超预算仍可能503，不能据此认定未生效。请求解析错误与核心规则拒绝分别处理，核心输入预算拒绝沿REQUEST_CONFLICT映射409；查询失败不伪造空数组。

核实POST体为 `{"expectedVersion":3,"requestId":"verify-1","action":"CONFIRM_SUCCEEDED","reason":"核对业务记录","evidence":"case-7#v1","operatorId":"operator"}`。工作身份只取路径，严格接受这六个字段；action支持CONFIRM_SUCCEEDED、CONFIRM_FAILED、CONFIRM_EXECUTION_SAFE、RETRY、ABANDON，适用状态及预算由既有核心规则裁决。应用/任务/Run/工作归属不匹配返回404；版本或依据不满足返回409。200表示已接受处置，旧请求重放返回首次工作快照，可能早于当前版本，须另查当前工作和历史。

核实历史result为WorkItemResolution数组，afterVersion首屏省略或0，后续取上页末项result.version，limit默认50、范围1—100；按版本升序，不将最后一条风险解除记录当业务结论。网页选分片后读取真实版本，明确选择动作、原因和依据并确认后提交；409保留输入，读取当前版本再确认，网络结果未知则只重试原请求。历史未加载完时只表述已加载记录，不声称最新全量结论。示例见 [WorkItemResolutionHttpTests](tests/src/test/java/com/wind/tianshu/WorkItemResolutionHttpTests.java)。

旧Java/JDBC数据若使用孤立代理项等非合法Unicode标识，不能通过本HTTP的单查或游标管理；应继续使用Java入口或协调迁移，不自动归一化、截断或改写旧数据。

配置更新请求携带expectedVersion、requestId、spec、operatorId和reason；spec使用上方完整配置结构，更新保持当前任务启停状态；已受理Run继续使用原快照。状态请求为`{"expectedVersion":1,"requestId":"pause-1","nextState":"PAUSED","operatorId":"operator","reason":"暂停排查"}`；恢复用ENABLED、退役用RETIRED，退役不删除历史或取消已有运行，不能再次恢复。

取消请求为`{"expectedVersion":1,"requestId":"cancel-1","operatorId":"operator","reason":"停止本轮"}`，版本来自GET运行。202只确认请求已接受，业务仍须协作退出；已成功或未知的结果不被改为取消。这里operatorId只是操作者声明，默认内网接口不认证身份，reason应避免敏感信息。

所有新治理命令先比较同作用域requestId的完整原请求，再检查首次操作版本。相同请求重放返回首次after快照，即使之后配置又改了、任务又恢复了或运行已终结；要读最新事实，应另GET任务/运行。相同requestId改变版本、原因、操作者或目标状态会冲突，不是补齐参数重试。新请求若版本过期仍409，包括目标状态已满足或运行已终态的情况。

目标状态已满足、已经取消或终态取消，不增加实体版本、不重置计划或取消时间，但各自留一条接受记录。配置历史仍按after.version分页；状态和取消历史使用独立sequence（首屏afterSequence=0），与实体version无关，同一请求重放不追加。三类历史分别查询，不构成旧调用的完整审计。旧Java pause/resume/retire和cancelRun(String)保留原条件/幂等语义且不虚构操作者，直接管理集成应改用新request入口；自定义Scheduler/Store实现须补新增重载和查询，不能默认返回空历史。

`WindJobScheduler`新增`findWorkItem`供单片详情及归属核对，复用已有Store查询；仓库内实现已同步，外部自定义实现需补此方法。完整HTTP用例见 [WindJobManagementHttpTests](tests/src/test/java/com/wind/tianshu/WindJobManagementHttpTests.java)。

## 镜像配方

完成上方构建后，可使用 [Dockerfile](server/Dockerfile) 构建镜像；当前开发环境没有Docker/Podman，以下命令与容器运行尚未执行：

```sh
docker build -t wind-tianshu-server:local server
docker volume create tianshu-data
docker run --rm -v tianshu-data:/var/lib/tianshu wind-tianshu-server:local init
docker run --rm --name tianshu-server -p 8080:8080 -v tianshu-data:/var/lib/tianshu wind-tianshu-server:local serve
```

镜像用UID/GID 10001运行，绑定挂载或PVC应事先允许该身份写入。使用专属持久卷且仅一个活动Server，不依赖容器临时层保存调度历史。默认基础镜像为 `eclipse-temurin:25-jre-noble`，发布时可通过 `--build-arg JAVA_IMAGE=<已核验镜像摘要>`固定版本。配置通过环境传入，JVM参数可用 `JAVA_TOOL_OPTIONS`；镜像不包含数据或密钥。此配方不代表真实PVC、滚动替换或断电恢复已经验收。

## 开发者的使用路径

**1. 实现业务处理器，绑定输入和能力。** `WindJobHandler<P>` 接收类型化参数和 `WindJobExecution`。通过 `execution.context()` 获得本轮分片，通过 `execution.checkActive()` 在业务检查点响应停止。Handler 实例可能被并发调用，不能将本次执行状态放在共享字段中；业务异步操作应在返回前确认结束。

`HandlerBinding<P>` 将稳定的 `handlerKey`、参数解码函数、Handler 和 `HandlerCapability` 绑定。示例使用 `LocalDate::parse` 解码日期字符串；HTTP 信封采用 JSON，不要求所有业务输入也使用 JSON。普通任务默认为一个逻辑片，分片任务使用相同业务入口。

参数解码器只负责纯输入转换：普通 RuntimeException（包括坏 JSON）按不可重试参数失败处理，Handler 不会被调用；显式 WindJobFailureException 仍保留不可重试/结果未知语义。临时外部依赖调用应放在业务 Handler 中，按业务恢复规则处理。旧集成若依赖 decoder 普通异常触发重试，需要调整接入。

Worker 默认只记录任务、运行、分片、尝试身份及异常类型，不记录异常原文。需要根因诊断时使用末尾带 `BiConsumer<JobContext, Throwable> failureObserver` 的构造重载；回调接收原始异常和执行身份，由宿主脱敏后接入现有日志设施。回调可并发调用，必须快速、有界；其 RuntimeException 不改变业务结果。旧构造器继续可用，远端回报始终只含受控摘要。


**2. 声明业务允许的恢复范围。** `RecoveryMode.NONE` 不自动补执行当前 Run，`AFTER_FAILURE` 允许同轮已确认失败后的重试，`INCLUDING_UNCONFIRMED` 还允许同轮结果不明时恢复，需要业务能够承受重复甚至与尚未退出的旧执行并行；租约到期不能保证旧执行退出。正式分片以当前 Run 未收尾及未回收授权作为互斥依据；已收尾正式 Run 的历史未知不再默认阻挡下一正常周期。管理配置不能越过处理器声明的上限。示例只在写入前注入一次失败；它不证明任意外部副作用都可安全重试。`maxAttempts` 是计入业务预算的尝试总数，确定未开始的 REJECTED 不计入预算，但历史 attemptNumber 仍增加；它不是额外重试次数。

正式分片在本轮无法继续时将未确认结果收为 `UNKNOWN`，保留历史尝试和风险；NONE/AFTER_FAILURE 不重试当前未知，INCLUDING_UNCONFIRMED 仍在预算和期限内恢复同一 Run。当前轮包含待领取、执行及重试等待，未收尾或有未回收授权时不重入。Run 完整收尾后可开始下一周期；未知不等于业务失败或旧线程已退出，业务幂等和业务日期依赖仍由应用保护，不承诺外部副作用恰好一次。

这是默认行为变化，无新能力字段或 HTTP 报文字段。升级前依赖“未知后必须人工放行”的应用须先明确暂停/排空和业务恢复安排，不能直接沿用原安全假设。存量 BLOCKED 不自动转终态，仍需人工处置并收尾；旧任意工作（Run.sharding 为 null）保持原恢复和风险阻断，即使当前定义已改为固定分片也不追认历史迁移。`CONFIRM_EXECUTION_SAFE` 仍可补核实历史，但不改写终态或 Attempt；已收尾正式 Run 不以它作为下一周期的必经条件。可运行 [NextCycleSchedulingTests](tests/src/test/java/com/wind/tianshu/NextCycleSchedulingTests.java) 查看实际下一轮业务处理与兼容反例。

正式UNKNOWN分片可通过Java管理入口 `resolveWorkItem` 后验确认成功或失败。提交当前工作版本、稳定请求身份、原因、依据引用和操作者；结果保存在 `queryWorkItemResolutions` 返回的 `request.action`，原工作仍为UNKNOWN，原Run/Attempt及风险标记不变。需要更改已确认结论时用新请求、当前版本和新的可追溯依据引用追加更正，历史全部保留；同一原请求重放返回原快照，不会覆盖最新结论。读取当前核实结果应按结果版本取最后一条成功/失败确认，不能把最后一条风险解除记录或 `result.state` 当作业务结论。

`CONFIRM_EXECUTION_SAFE` 独立确认旧执行不再产生冲突副作用；业务确认不自动解除该风险，也不授权重跑。风险解除与业务确认可按实际核实顺序提交，其他分片仍执行时也可核实已UNKNOWN分片。框架校验引用与版本，不能替代操作者核实外部证据。当前核实能力可通过Java、管理HTTP和网页使用；核实后可通过下方 Java、管理 HTTP 或网页重跑入口明确受理。 真实业务写入后核实、追加更正和文件重开用例见 [UnknownBusinessResolutionTests](tests/src/test/java/com/wind/tianshu/UnknownBusinessResolutionTests.java)。

**3. 启动应用内 Worker。** 非 Spring 应用显式组装 `WindJobWorker`，每个进程生成新的 workerId。Worker 只调用 `WorkerOperations`，可直接传入 `HttpSchedulerClient`，不访问调度数据库。`start()` 同步声明所有绑定，成功后才开始领取和上报实例状态。若声明失败，已提交的声明保留，尚未关闭的 Java Worker 可由宿主显式重试启动。使用 Starter 时，首次声明失败会使应用上下文启动失败。

**4. 由管理入口建立任务并触发。** 使用 `WindJobManagement.createJob` 指定默认参数、执行策略和分片，再使用 `triggerJob` 受理运行。创建是管理动作，不应照搬成每次业务应用启动都覆盖配置；示例每次从空库建立任务。NONE 策略允许在应用启动前保存定义；正式运行受理仍必须已有兼容处理能力，人工触发缺少声明时返回 STATE_CONFLICT。高恢复策略连配置也依赖已登记能力，示例先启动 Worker。一次逻辑触发使用稳定 requestId，超时重试复用它及原参数；新的业务运行使用新的请求身份。

Java 接入建议优先传 `JobSpec`。仅手动触发时也可用 `WindJobManagement` 的五参重载创建普通单片任务，或用六参重载指定 `Sharding`。两种便捷调用均使用同一配置校验，处理器标识不能空白，显式分片配置不能传 null。底层 `SchedulerStore` 的五参重载只供旧任意工作协议使用。

**5. 查询结果并正确退出。** `triggerJob` 返回表示已受理。通过 `findRun`、`queryWorkItems`、`queryAttempts` 查看运行、分片和尝试。当前分片持久视图仍为过渡类型 `JobWorkItem`，不要根据 workKey 猜测片号。直接组装 Server 时需显式启动恢复扫描，关闭时停止扫描并等待退出。

`report` 成功表示该次执行结果已确认，整轮状态可能仍为 `OPEN`。例如最后一片回报已提交，收尾时数据库暂时不可用，恢复扫描会在存储恢复后补齐。无需为此重新执行业务。使用 `WindJobServerHost` 时由宿主启动扫描。自行组装 `WindJobRuntime` 或兼容门面 `WindJobServer` 时调用 `startReconciliation(interval, pageSize)`，或定期从空游标开始调用 `reconcileOpenRuns`，每轮按返回游标读到 null。

直接使用 Java Worker 时，先调用 `shutdown()` 或 `shutdown(reportGrace)`，再等待 `awaitTermination(timeout)` 返回 `true`，最后关闭宿主提供的通信客户端。即使在声明第一个 Handler 时关闭，Worker 也会等该调用返回后才确认退出，后续绑定不会继续声明。若等待返回 `false`，保留客户端并稍后再次等待。请为通信请求配置有限超时，回报宽限不能强制结束声明或业务调用。关闭后的实例不能重新启动。见[启动与关闭用例](tests/src/test/java/com/wind/tianshu/WorkerStatusTests.java)。

人工核实后，可信管理宿主可调用 `queryWorkItemResolutions(workItemId, afterVersion, limit)` 查看动作、原因、依据引用、操作人、首次处置时间及当时工作快照。首屏传 `0`，后续页用上一页末条 `result().version()`；按版本升序，版本不要求连续。同一请求重放不追加记录，后续核实不覆盖旧快照；核实执行风险不把原 UNKNOWN 或 Attempt 改为成功。查询不可用时抛错，不能按无历史处理。可编译用例见 [WorkItemResolutionHistoryTests](tests/src/test/java/com/wind/tianshu/WorkItemResolutionHistoryTests.java)。此能力同时提供管理HTTP/网页入口；访问范围由宿主确认，操作人字段本身不构成认证。

业务返回后，回报等待受本次 Attempt 固定期限约束；调用 `shutdown(reportGrace)` 时再取关闭宽限的更早期限，首次回报和已经发出的调用也受限。窗口结束保留结果未确认，不重新调用 Handler；Server 仍根据持久事实进行失效恢复或核实。只有 Handler 已返回才释放业务容量。自定义 WorkerOperations 实现应配置有限超时并响应中断；忽略中断的回报仍占通信资源，`awaitTermination` 会继续返回未退出，迟到的远端成功也不会被本地取消覆盖。无客户端磁盘 Outbox 保证。

Worker 完成全部能力声明后自动发送实例观察，旧构造器默认每十秒一次；需要调整时使用末尾带 `statusInterval` 的重载，该间隔独立于任务轮询和执行续租。通过 `WindJobQueries.queryWorkers(application, afterWorkerId, limit)` 查询最后快照：`WorkerStatus` 包含阶段、总容量、已占用容量和本地能力，`WorkerObservation` 包含接收时间及查询时的 Store 时间。`isRecent(maxAge)` 只判断观察是否新鲜；即使新鲜，也不证明业务健康或允许执行。容量包含领取预留和结果回报等待，不表示 Handler 已开始。

空闲、满载及排空时均可上报；旧序号或重复快照不会刷新观察时间。关闭先停止接单，业务/控制/结果回报任务实际结束后才尽力发送一次 STOPPED，再关闭观察线程。最终上报丢失时，Server 保留旧快照并随时间判旧；它不能推断进程已退出。慢观察调用不会占用业务或续租线程，但仍计入 `awaitTermination`，自定义通信实现必须有有限超时。可运行 [WorkerStatusTests](tests/src/test/java/com/wind/tianshu/WorkerStatusTests.java) 查看完整场景。

领取明确返回 ACCESS_DENIED、REQUEST_CONFLICT 或 NOT_FOUND 时，Worker 停止新接单并报告 DRAINING，已有授权继续执行和回报，尚未启动关闭宽限。宿主按诊断修正配置后，显式关闭旧 Worker、等待退出，再以新的运行时/进程 ID 恢复；同一实例不自动回到接单。STATE_CONFLICT、EXECUTION_EXPIRED 和结果未知仍按动态状态处理，未知领取重放原请求。

如果某片反复出现 `REJECTED`，先检查尝试期限、剩余租约和安全余量。例如 `attemptTimeout=1s` 配合默认 `safety-margin=1s` 时，Worker 扣除余量和通信耗时后无法开始。确认未开始的授权归还或到期回收后，仍可执行的片立即重新排队，等待更久的同处理器任务可优先领取。旧尝试保留且不消耗业务失败预算。若期限始终不足且未设整轮期限，可取消当前运行，修正配置后再触发。修改定义不会改变本轮快照。

短授权仍会让当前 Worker 对该处理器冷却 1、2、4、8、16、30 秒，之后保持 30 秒，确认有效开始许可后清零。实际重查还受轮询间隔影响。开始许可、未开始释放和回报遇到通信故障时，各自在原窗口内重放，释放重试窗口最多一秒。窗口不足时可能来不及重试，已发出的开始和释放请求仍受适配器超时约束。见[同处理器任务用例](tests/src/test/java/com/wind/tianshu/JdbcSchedulerStoreTests.java)及[领取恢复用例](tests/src/test/java/com/wind/tianshu/WorkerClaimRecoveryTests.java)。

数据流使用 `WindDataflowJobHandlers.singleBatch` 或 `streaming` 组合业务 `fetch/process`。业务提交标记、事务和幂等由业务系统承担，框架不保存逐条业务进度，也不保证从任意业务位置断点继续。

## 按历史快照重跑

Java 管理调用方通过 `WindJobScheduler.rerun` 选择已结束运行的原片号和工作版本。下面的 `source`、`current`、`sourceShard1`、`sourceShard3` 均为查询所得的来源 Run、当前定义和来源工作事实；普通任务同样使用唯一的第 0 片。

```java
RerunJobRequest request = new RerunJobRequest(
        source.jobKey(), source.runId(), current.version(),
        Map.of(1, sourceShard1.version(), 3, sourceShard3.version()),
        requestId, operatorId, "重新核算原业务日期的两个片");
JobRun accepted = scheduler.rerun(request);
JobRunRerun receipt = scheduler.findRunRerun(accepted.runId());
```

即使当前配置从 4 片改为 8 片，仍按原输入及 `1/4、3/4` 执行。返回新 runId 表示受理，状态另用 findRun 查询；相同完整请求重放返回首次受理快照，不会再次执行。网络或结果未知时保留原 requestId 和请求内容，不能换身份重试。定义暂停/退役、版本过期、同任务有未收尾运行或授权时，首次请求被拒绝。当前定义版本只用于治理前提，处理器/参数/分片/策略/计划快照均来自原运行；能力快照不恢复旧代码二进制。

所有所选片的旧执行风险必须先解除，UNKNOWN 还须先完成业务结果核实；原恢复档位不能替代这些条件。确认成功的片也可以被明确再次执行，业务仍负责重复副作用。重跑一个重跑时，只选择直接来源实际拥有的片；“全部”必须分页查完该集合，不能把首屏当全部或按原总片数补出不存在的片。

可执行用例见 [EmbeddedRerunTests](tests/src/test/java/com/wind/tianshu/EmbeddedRerunTests.java)：真实 Worker 写原日期结果、稀疏片执行、旧历史不变、并发重放、文件重开及回执写失败回滚。Java/Store、HTTP 与 Console 使用同一重跑规则；Worker v2 协议保持。

管理 HTTP 使用 POST `/{name}/runs/{sourceRunId}/reruns`，请求体只包含以下五个字段；版本取自本次查询结果：

```json
{"expectedDefinitionVersion":2,"sourceShardVersions":{"1":3,"3":3},"requestId":"rerun-20261107-1","operatorId":"operator","reason":"重新核算原日期两片"}
```

目标应用/任务/来源只在路径出现，额外或缺失字段均拒绝。选片键须为规范非负 int 十进制，版本为正 long 整数，单次选择1—1024片，请求不超过1MiB。202及原请求重放都返回首次受理快照；GET `/{name}/runs/{newRunId}/rerun` 返回 `JobRunRerun(request,run,recordedAt)`，无审计404，错误沿用400/409/503，方法不支持405。不提供参数覆盖或安全绕过字段。

网页在已结束运行下打开“历史重跑”，可明确勾选或“读取全部并选择”，再填写操作者/原因并确认重复执行影响。全选读完直接来源实际集合才生效，分页失败不提交部分集合；409保留输入并重读当前定义与所选片，确认后产生新请求。提交结果未知时刷新页面仍只重放原目标/完整请求。来源审计、直接来源跳转与当前运行结果分别展示。可执行接口用例见 [HistoricalRerunHttpTests](tests/src/test/java/com/wind/tianshu/HistoricalRerunHttpTests.java)，网页验证边界见 [Console说明](console/README.md#验证范围)。

## 配置修改与周期计划

使用 `createJob(key, spec, initialState)` 建立完整配置。`JobSpec` 包含处理器标识、默认参数、执行策略、逻辑分片和可选 `JobSchedule`；计划为 null 时只接受显式触发。例如 `new JobSchedule("0 */5 * * * *", "Asia/Shanghai", MisfirePolicy.FIRE_ONCE)` 表达每五分钟、上海时区、错过后合并一次。计划解析采用六字段含秒格式，不接受宏或年份；业务日期仍由输入明确提供。

修改调用 `updateJob(new UpdateJobRequest(key, expectedVersion, requestId, spec, operatorId, reason))`。同一更新请求重放返回第一次接受的结果，内容冲突或过期版本明确拒绝；定义、计划状态及前后审计同事务提交。`queryJobs` 按应用内任务名分页，`queryJobChanges` 按修改后版本查询更新记录。operatorId为管理边界提供的声明，字段本身不是认证。新增带请求身份的changeJobState/cancelRun保存各自接受审计；旧create/pause/resume/retire及cancelRun(String)仍保持原语义，不补造审计。

单片输入（应用/任务身份、Handler/契约标识、任务参数和本片参数）的 UTF-8 总量至多 **128 KiB**。创建、更新或首次手动覆盖超限返回 REQUEST_CONFLICT，不截断输入。完整领取批次的文本总预算为 129 KiB，包含内部运行/分片/尝试身份；capacity 仍是数量上限，大输入可能少领取，小输入继续批量。这个资源约束同样适用于直接 Java 接入，core 不依赖 HTTP 或 JSON。

旧记录仍可读取。旧超限分片在领取前记录一次未发权的 REJECTED；没有旧未知时工作结束为 FAILED，存在旧未知则以 UNKNOWN 结束本轮，正常工作仍可领取。旧已发批次超出预算时不缩减重放、不改历史，等待原授权按既有规则回收。旧超限任务配置不生成运行，Server 记录可定位的配置拒绝并继续其它计划；管理员应修正配置，不能只重试同一坏输入。

未声明 Handler 的周期任务按阻挡处理 SKIP/FIRE_ONCE，不创建空能力运行；声明后按原漏触发规则继续。更新后已有 Run 保留原参数、分片、能力和计划快照；新计划从存储生效时刻之后计算。暂停会清除待补偿意图，恢复从恢复时刻之后开始，不补暂停期间的周期。SKIP 跳过已错过时点，FIRE_ONCE 将多个时点合并为最后一个计划时点；当前只错过一个时点且尚未到下一个时点时，视为正常扫描延迟。若被未收尾运行、授权或旧任意工作风险阻挡，则按漏触发策略处理。Run.trigger 可区分 MANUAL、RERUN、SCHEDULED、MISFIRE_DELAY、MISFIRE_BLOCKED；延迟不等于已经确认进程停机。

Server 宿主显式调用 `startScheduling(interval, pageSize)` 启动计划扫描；恢复驱动仍通过 `startReconciliation` 启动。关闭时分别调用 `shutdownScheduling`、`shutdownReconciliation` 并等待各自退出。多个 Server 使用相同 Store，去重及时间资格在存储原子边界完成，不依赖某一实例的本地时钟或选主。扫描间隔需满足实际计划精度；间隔过长时 SKIP 可能持续跳过，不能把轮询配置当作准确触发的保证。

可将上方 Maven 命令中的测试名替换为 [JobConfigurationScheduleTests](tests/src/test/java/com/wind/tianshu/JobConfigurationScheduleTests.java)，验证正式定时任务驱动 Worker 处理业务数据、并发更新、旧快照、漏触发、暂停恢复、第二分片写入失败回滚和 DST。Cron 工具只在 server 外围使用，core 的 `ScheduleCalculator` 由组装层注入存储适配；未来 JDBC 不依赖 server 的实现类型。本机验证的解析器为 Spring 7.0.8；未引入 Spring Batch 或启动 Spring 容器。

## 通信与部署方向

当前按可信内网缺省不鉴权，不需要配置 Token、调用登录或登记接口。应用与每次启动的新进程 ID 只是声明身份；Server 按二者组合校验执行归属，不将其称为已经认证。完整流程及迁移边界见核心设计第 4.3—4.4、5.5、6.5 节。

Worker 通过 HTTP + JSON 领取任务，复用连接并限制单次请求时间。空闲时按 `wind.tianshu.poll-interval` 检查，默认 1 秒。已有应用沿用原配置值，升级后连续空领取会保持这个间隔。**升级前请核对短轮询配置**，例如 100 个空闲 Worker 在默认配置、请求较快时合计约每秒 100 次领取。主动缩短间隔会继续增加 Server 和存储负载。

满载时 Worker 停止新领取。某个分片完成并释放容量后，Worker 会立即检查后续工作。同时释放的多个位置可以由同一轮补齐。故障时沿原请求核对未确认的领取，无法开始的短授权只让对应处理器暂时冷却。手动触发成功返回表示已受理，实际开始还取决于领取时机、网络和可用执行容量。Cron 任务还需等待 Server 扫描到期计划。详见[通信与执行权边界](docs/core顶层设计.md#65-clientserver-通信心跳与通知)。

远程接入使用 [HttpSchedulerClient](client/src/main/java/com/wind/tianshu/client/http/HttpSchedulerClient.java)：构造参数为 `/worker/v2/` 服务地址、应用标识和请求超时。构造时生成进程 ID，直接用 `workerId()` 组装 `WindJobWorker`，无需 `connect()`；同一运行时内复用 Client 保持进程身份，新的运行时使用新实例。原来的 Handler 和能力绑定无需改动。先关闭并等待 Worker，再关闭 HTTP Client。HTTP 适配不代理管理接口，创建/查询任务仍由 Server 的管理用例承担。

Server 直接以 `WindJobHttpHandler(scheduler)` 挂载到 HTTP 宿主，缺省不安装认证能力。只保留 [WorkerRequestAuthenticator](server/src/main/java/com/wind/tianshu/server/http/WorkerRequestAuthenticator.java) 接口，宿主将来可通过另一个构造器提供检查；当前没有内置 Token、JWT、会话或自动启用逻辑。现在可使用上文独立main或WindJobServerHost完成监听、并发上限和关闭；网络访问范围及实际部署仍由宿主负责，未将本机验证视为生产准出。

[HttpSchedulerClientTests](tests/src/test/java/com/wind/tianshu/HttpSchedulerClientTests.java) 可用上方命令将 `-Dtest` 改为 `HttpSchedulerClientTests` 执行。它需要绑定本机回环端口，验证无凭据接入、归属与请求重放、回报提交后响应失败、可选认证钩子、超时、消息校验及实例状态。状态沿用 `/worker/v2/status`，没有新增注册中心或认证。测试仍使用同一 JVM 和 H2；替换 Server 处理器模拟共享存储下的副本切换，不等同于真实负载均衡、跨进程重启或生产部署验证。缺省模式不提供防止主动身份冒用的认证保证。

### 扩展调度存储和 Worker

使用内置 H2 或共享 JDBC 的应用无需实现存储接口。需要自定义持久化时，实现 [ShardedJobStore](core/src/main/java/com/wind/tianshu/spi/ShardedJobStore.java)。普通任务也按单片处理。任务和运行的管理、执行授权、历史查询必须使用同一个存储边界。多个 Server 每个实例各自管理连接和线程，在同一份共享数据上裁决请求。

```java
// 调用方已打开共享存储。返回的 Host 管理 HTTP、扫描和健康采样。
static WindJobServerHost startServer(ShardedJobStore store, InetSocketAddress address) {
    return WindJobServerHost.start(store, address, 4, Duration.ofSeconds(10));
}
```

宿主关闭时先调用 `host.close()`，确认退出后再关闭借出的存储和连接池。关闭超时时继续持有资源，等待在途操作退出后重试关闭。

直接组装 Java 调度端时，按调用方需要传递同一个运行时的不同能力。自行组装需要管理扫描生命周期。使用上面的 Host 时无需重复创建运行时。

```java
var runtime = new WindJobRuntime(store, clock, Duration.ofSeconds(30));
WindJobManagement management = runtime;
WindJobQueries queries = runtime;
WorkerOperations workerOperations = runtime;
```

只读页面用 `WindJobQueries`。管理操作用 `WindJobManagement`，变更状态和取消时提交原请求身份与版本。新 Worker 只需实现或使用 `WorkerOperations` 的七个操作，包含能力声明和实例观察。旧 HTTP Server 不支持 status 时仍会返回失败，Worker 保留诊断并继续处理任务。直接接入和双 Host 示例见 [MultiServerHostTests](tests/src/test/java/com/wind/tianshu/MultiServerHostTests.java)。

已有 `SchedulerStore`、`WindJobScheduler`、`SchedulerClient` 和 `WindJobServer` 的 Java 调用签名保留。部分方法移到父接口或父类，使用 `getDeclaredMethod` 或按声明类拦截调用的代理需验证继承方法的查找。新存储免去旧任意工作、旧后继断言和无请求身份治理的八项实现义务。接管已有库仍须识别存量授权、请求回执与历史，不能把旧工作推断成单片。

自定义 Store 升级时，请核对 `createJob(JobKey, JobSpec, JobDefinitionState)`。WindJobRuntime 的正式创建请求统一调用该入口。若只在六参重载中实现了额外逻辑，请将它移到完整配置入口。Java 方法签名保留，依赖具体类声明方法的反射或代理需单独验证。

恢复优化没有给 `SchedulerStore` 新增必实现方法。内嵌和共享 JDBC 均实现可选的 [JobRunRecovery](core/src/main/java/com/wind/tianshu/spi/JobRunRecovery.java)。旧实现可沿用默认的 `queryRecoveryCandidates`，它会先调用 `queryOpenRuns` 读取整页。需要隔离损坏的运行快照时，应从持久键建立候选，并把解析留到逐条处理时。仅暴露 `ShardedJobStore` 或 `SchedulerStore` 的代理或自定义实现仍按页遍历全部工作，不具备 JDBC 的候选过滤及逐行解析能力。

启用文件日志归档时，首次写入或查询尚未归档的尝试需要读取原执行归属。JDBC 通过可选的 [AttemptOwnerLookup](core/src/main/java/com/wind/tianshu/spi/AttemptOwnerLookup.java) 一次查回。原有 Store 或代理可继续提供 `findAttempt`、`findWorkItem`、`findRun`。这三项须支持历史尝试，不能只认当前授权。已有归档重开后沿用归档头中的应用、原 Worker 和保留期限。共享 JDBC 具备归属查询能力，shared 部署仍未提供跨节点日志归档。

存储适配和调度驱动使用 `reportAttempt(request)`、`expireAttempt(attemptId, workerId)`、`stopWorkItem(workItemId)`。带版本和 nextState 的三个旧写入口已标为 Deprecated。首次推进且版本和执行条件满足时，缺失或错误的后继断言都会返回 STATE_CONFLICT。相同的已受理回报优先重放。见[核心设计第 6.1 节](docs/core顶层设计.md#61-规则只有一个实现责任)。

旧 `/worker/v1/` 路径不再提供，v2 拒绝旧版本消息；旧认证实现及认证 Store 方法已移除，但没有自动删除旧身份、运行或回执数据。仓库内调用方已迁移，外部旧 Client 需在排空或核实在途运行后协调升级，不自动混用两种接入语义。

轻量部署选项使用一个活动 Server、H2 内嵌文件存储和多个 Worker，无需独立数据库服务。正式适配为 `wind-tianshu-jdbc` 的 `EmbeddedSchedulerStore`，共享 MySQL 的多 Server 模式继续保留。核心接口和业务 Handler 不因部署模式改变。Java适配、独立启动与镜像配方已落地，镜像构建/运行和实际持久卷验收尚未完成，原测试 H2SchedulerStore 不进入生产路径。

宿主首次初始化使用 `EmbeddedSchedulerStore.create(dataDirectory, mapper, calculator)`，后续重启使用 `open(...)`；恢复缺库会拒绝启动。`calculator` 可由现有 `SpringCronScheduleCalculator` 提供，mapper 为 Jackson 3 `JsonMapper`。将结果作为 `SchedulerStore` 传入 `WindJobServer`；Client 无需调整。完整可编译的双 Worker 使用路径见 [EmbeddedSchedulerStoreTests](tests/src/test/java/com/wind/tianshu/EmbeddedSchedulerStoreTests.java)。停机时先停止接入与计划/恢复扫描，等待本地在途请求结束，再关闭 Store；关闭不删除数据。

该实现独占目录，所有调用串行完成事务与同步后返回；结果不明时当前实例返回 UNAVAILABLE，宿主关闭后重新打开，以原请求身份核对。首版每次查询也经过同步边界，已有下述有界混合样本，尚无生产吞吐结论。数据目录必须专用且持久化，不允许分号或反斜杠路径；本轮仅本机文件系统验证，未完成 Windows、共享文件系统、真实 PVC、设备断电或版本升级验收；本机停机冷复制与隔离恢复证据见下文。不自动导入旧实验库或迁移已有数据。

### 默认启动延迟与无 Worker 等待实测

[DispatchLatencyProbe](tests/src/test/java/com/wind/tianshu/support/DispatchLatencyProbe.java) 使用正式共享 JDBC 适配、H2 内存库、Server Host 和真实 HTTP Worker。容量和逻辑片数都设为 1，轮询、续租、安全余量、实例上报和请求超时采用 Starter 默认时序。每种模式独立运行，等同一 Worker 连续空闲至少 35 秒，在一次空领取返回后立即提交任务或创建每秒 Cron 计划。Cron 首轮受理后暂停后续计划。

| 2026-12-16 本机 JDK 25 单次观察 | 手动触发 | Cron |
| --- | ---: | ---: |
| Worker 启动到已有任务进入 Handler | 58 ms | 52 ms |
| 连续空闲时间内的空领取次数 | 35.256 秒内 36 次 | 35.249 秒内 36 次 |
| 选样前一次空领取返回到下次请求 | 1,004 ms | 1,000 ms |
| 手动提交到 HTTP 受理返回 | 4 ms | — |
| 手动提交到进入 Handler | 1,007 ms | — |
| Cron 计划时刻到存储受理 | — | 929 ms |
| 存储受理到领取 | 999 ms | 188 ms |

两次均无领取失败，等待任务和测量任务各执行一次，业务结果、分片与尝试均核对成功。无 Worker 时，设置 2 秒整轮期限的任务由 Host 收尾为 FAILED，未生成 Attempt。未设置 `runTimeout` 的任务保持 OPEN／READY，随后由启动的 Worker 完成。定义已登记但执行实例暂时不可用时，如需限制排队时间，应考虑整轮期限，它还包含后续执行时间。

历史版本 `fee2471` 的实测在空领取间隔超过 25 秒后投递，手动提交到业务开始为 30,109 ms，Cron 受理到领取为 29,126 ms。两版选样条件不同。以上数据用于区分等待阶段，无法据此推断平均值、p95 或生产启动时限。进程内耗时用单调时钟，计划、受理和领取差值用同一数据库的时间。

复现前从根目录使用项目JDK25编译并运行相关用例（依赖需已缓存）：

```sh
mvn -o -B -ntp -pl tests -am test \
  -Dtest=WindJobWorkerPollingTests,JdbcSchedulerStoreTests \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dmaven.test.skip=false -Dtest.ignore.failure=false -Dtests.fork.count=1
```

随后在IDE运行该main并分别传入manual、cron，或用本轮新生成报告的类路径串行执行（先设置 JAVA_HOME 为项目 JDK，每种模式会自然空闲至少 35 秒）：

```sh
python3 - <<'PYCODE'
import json, os, subprocess, sys, xml.etree.ElementTree as ET
report = ET.parse('tests/target/surefire-reports/TEST-com.wind.tianshu.JdbcSchedulerStoreTests.xml')
classpath = report.find("./properties/property[@name='java.class.path']").get('value')
for mode in ('manual', 'cron'):
    result = subprocess.run([os.path.join(os.environ['JAVA_HOME'], 'bin', 'java'), '-cp', classpath,
                             'com.wind.tianshu.support.DispatchLatencyProbe', mode],
                            text=True, capture_output=True, timeout=240)
    print(result.stdout, end='')
    print(result.stderr, end='', file=sys.stderr)
    result.check_returncode()
    events = [json.loads(line.removeprefix('TIANSHU_DISPATCH '))
              for line in result.stdout.splitlines() if line.startswith('TIANSHU_DISPATCH ')]
    assert not any(event['event'] == 'claim-failed' for event in events)
    assert sum(event['event'] == 'verified' for event in events) == 1
    assert events[-1]['event'] == 'closed' and events[-1]['resourcesExited']
PYCODE
```

`verified` 表示业务及历史核对成功且全程没有领取失败，`closed` 表示实验资源已关闭。实验只覆盖单机低负载的 H2 内存库和回环 HTTP，未测跨主机、大量 Worker 同时空闲或文件存储的实际负载。

### 有界混合负载与历史占用

[EmbeddedLoadTests](tests/src/test/java/com/wind/tianshu/EmbeddedLoadTests.java)通过正式文件Store和真实HTTP双Worker验证：积累128轮已结束历史后，各Worker容量2，8片处理64条业务记录，其中一片首次失败后重试；一个长片仍在执行时8个普通任务完成，并发查询历史无漏无重。关闭重开后，运行与尝试历史保持完整。这是给定负载的行为验证，不证明普遍调度公平性、生产吞吐或长期容量。

2026-11-03本机JDK25/H2 2.4.240三次执行（定向一次、Surefire/Failsafe各一次）的观察如下，重复测试不翻倍计数：

| 在线历史轮数 | 文件占用观察 |
| --- | --- |
| 0 | 184,320 bytes，约0.18 MiB |
| 32 | 8,142,848—8,228,864 bytes，约7.77—7.85 MiB |
| 128 | 42,164,224—42,291,200 bytes，约40.21—40.33 MiB |

整个样本含历史构造及混合执行约8.47—9.73秒，混合结束正常关闭后文件为770,048 bytes，约0.73 MiB。在线占用与关闭后占用不可混用，不能据此线性外推每轮历史成本或预计最大容量。持续运行的磁盘峰值、空间回收及请求延迟仍需专门验证；本轮不增加自动清理、保留期配置或存储优化。

### Worker 扩缩验证

[WorkerScalingTests](tests/src/test/java/com/wind/tianshu/WorkerScalingTests.java)以同一JVM中的三个真实HTTP Worker验证2→3→1组合：固定6个逻辑片，扩容只领取剩余工作；前两实例进入DRAINING时旧授权仍归原执行者，第三实例能执行独立探针任务但不能接管旧片。只有旧Handler安全退出并提交YIELDED后，最后实例才在原Run、原分片续做，12条业务记录各处理一次，历史及代次保留。

这是固定片、同进程实例组合的行为证据，不证明跨主机发布、均匀分配、任意负载公平性或同场景动态改变分片配置；分片配置快照仍由既有配置用例单独验证。

### 默认文件回收机制与有界实验

当前H2 2.4.240缓存源码确认：默认旧块保留时间为45秒；本项目WRITE_DELAY=0关闭自动写入后台线程。CHECKPOINT SYNC执行提交与同步，不等同于压缩；合格旧块可在后续提交时释放供文件内重用，文件长度是否缩小还取决于尾部空间和压缩。正常close采用默认200毫秒限时压缩，不能保证每次得到同样大小。官方语义见 [RETENTION_TIME](https://h2database.com/html/commands.html#set_retention_time) 和 [SHUTDOWN](https://h2database.com/html/commands.html#shutdown)，精确版本证据以本地2.4.240源码为准。

[EmbeddedReclaimProbe](tests/src/test/java/com/wind/tianshu/support/EmbeddedReclaimProbe.java)是显式main实验，不增加普通JUnit每次运行时长。3段各128轮、两次50秒空闲，全程保持正式Store默认设置。单次本机实验约119秒：128/256/384轮查询后文件分别为42,811,392／63,815,680／86,560,768 bytes；两个50秒空闲期间长度不变；各写段增量约40.43／19.73／20.96 MiB。后段增量变小与旧块复用机制一致，不是直接测量内部空闲块或证明容量已趋稳。关闭后约3.69 MiB，再开关后约1.88 MiB，384轮历史及3份抽样回执均保持。

复测前用JDK25执行完整测试或单独WorkerScalingTests，确保tests已编译且报告新鲜。然后在IDE中运行上述main，传入一个新的实验目录；它拒绝初始化已有非空目录，不清理旧数据。实验约2分钟，若使用命令行可复用本次Maven报告的真实类路径（先设置JAVA_HOME）：

```sh
python3 - /absolute/new-probe-directory <<'PY'
import os, subprocess, sys, xml.etree.ElementTree as ET
report = ET.parse('tests/target/surefire-reports/TEST-com.wind.tianshu.WorkerScalingTests.xml')
classpath = report.find("./properties/property[@name='java.class.path']").get('value')
subprocess.run([os.path.join(os.environ['JAVA_HOME'], 'bin', 'java'), '-cp', classpath,
                'com.wind.tianshu.support.EmbeddedReclaimProbe', sys.argv[1]], check=True, timeout=180)
PY
```

本轮不调小retention、不修改同步确认、不执行生产SHUTDOWN COMPACT或清历史。已定位保留窗口、后台维护和压缩的区别，但未取得长期容量SLO；后续仅在明确规模和延迟目标后评估查询同步成本等优化，不能用缩小文件替代持久性保证。

### 停机冷备与隔离恢复

当前最小路径是停机冷备，不提供在线备份API：

1. 暂停新的管理触发和计划，停止Worker领取；等待业务实际退出及回报收敛。停止请求、Pod状态或租约过期均不能代替这一确认。
2. 正常关闭Server，等待HTTP、计划/恢复扫描及Store实际结束。关闭超时或存储结果未知时，先处理原目录中的未决事实，不能把复制操作当作修复。
3. 原目录保持离线，复制完整专用数据目录到新的备份位置；记录程序版本、备份时刻和校验和，保留原目录。目录锁不是备份的有效性证明，也不能在复制期间重新启动源Server。
4. 验证恢复时再从备份复制到新的空工作目录，先使用同版EmbeddedSchedulerStore.open及查询入口核对任务、配置审计、运行、分片、尝试和原请求回执，不启动Host扫描，不能用init重建。核对通过后关闭该查询实例，再用serve启动。serve会立即启动计划与恢复扫描，即使没有Worker也可能改变到期授权和计划事实，不能视为只读核对。
5. 切换前确认旧Server和旧Worker已经隔离；同一目录的独占锁不能防止原目录与副本分别启动。源库、备份和恢复副本不得同时服务同一批业务。

调度备份不包含业务库或外部系统。恢复早于实际业务进度的快照会丢失备份后的调度回执、计划游标及结果，可能重新触发已产生副作用的工作；须由业务幂等、持久进度或对账处理，不能把文件恢复等同业务回滚。恢复不修改原Attempt期限或把ACTIVE统一改READY，过期后的未知仍按冻结恢复策略处理。

[EmbeddedBackupTests](tests/src/test/java/com/wind/tianshu/EmbeddedBackupTests.java)在本机临时目录验证了关闭Store后的冷复制、同版隔离重开、事实/回执保留及业务续做；真实停机过程中的旧进程隔离、主机切换、热复制、设备掉电、PVC快照、跨版本恢复、备份介质损坏和灾难恢复时限仍未验证。文件增长测量是给定样本的观察，当前不自动清理历史和回执。

[EmbeddedStorageLifecycleTests](tests/src/test/java/com/wind/tianshu/EmbeddedStorageLifecycleTests.java)已验证7个真实子JVM场景：正常重开、提交前/后异常退出、空闲独占、缺库拒绝和原授权恢复。可用上方Maven命令替换测试名运行。该实验复用测试Store与固定Clock，确认文件进程行为，不代表生产时钟、设备断电或实际持久卷验收。

此前 MySQL 受理探针与DDL仅位于 tests，验证完整分片/计划变化的原子性，并已验证精确身份、秒/纳秒时间映射及参数文本往返。已确认首版JDBC的普通索引标识最多256个Java UTF-16单元，Worker归属最多512；超限拒绝、不截断，业务参数预算及旧数据不自动改变。关系表、锁后取时、文件独占和恢复边界见[存储设计](docs/core顶层设计.md#72-存储归属与访问边界)。正式 `JdbcSchedulerStore` 已复用统一关系操作并按任务事务实现；上述旧探针继续作为设计证据。生产MySQL实际执行、索引/锁/驱动配置及数据库故障切换仍需目标环境验收。

K8s 环境通过 Service DNS 接入 Server，其他环境使用配置地址或已有发现适配；core 不引入注册中心 SDK。Server已有独立入口和镜像配方，Console已有独立静态模块及镜像配方；业务应用可依赖Client或Starter。当前只验证本机Java运行，K8s部署仍需实际卷与发布验证。
