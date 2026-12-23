# Wind Tianshu · 天枢

面向常驻 Java/Spring 服务的分布式任务调度底座。以 ElasticJob 能力为基线，采用「无状态 Server 集群 + 内嵌 Worker（长轮询拉取）+ 单一关系库」结构，不需要注册中心；K8s 只是部署载体。

- 目标与取舍：[项目宗旨](docs/项目宗旨.md)
- 概念、机制与实施状态：[设计](docs/设计.md)

> 当前处于 v2 重构中（分支 `refactor/v2`），旧实现保留在 tag `legacy-v0`。各模块的可用状态见设计第 10 节。

## 模块

| 模块 | 作用 |
| --- | --- |
| `api` | 业务处理器接口：`WindJobHandler`、`WindDataflowJobHandler`、`WindJobContext` |
| `protocol` | Worker 与 Server 之间的 HTTP 协议 DTO |
| `client` | 嵌入业务应用的 Worker |
| `spring-boot-starter` | Spring Boot 自动装配 |
| `server` | 调度服务（触发、领取、回收、管理 API） |
| `tests` | 跨模块端到端验证 |
| `console` | 管理网页（React，独立构建） |

## 快速开始

启动 Server（默认端口 8080，H2 文件库 `./data/tianshu`）：

```sh
java -cp "server/target/wind-tianshu-server-1.0.0-SNAPSHOT.jar:<依赖>" com.wind.tianshu.server.TianshuServer
```

环境变量：`TIANSHU_PORT`、`TIANSHU_JDBC_URL`、`TIANSHU_JDBC_USER`、`TIANSHU_JDBC_PASSWORD`。镜像交付在 R7 完成。

Spring Boot 应用接入：

```yaml
spring.application.name: order
wind.tianshu.server-url: http://tianshu:8080
```

```java
@Bean
WindJobHandler settle() {   // Bean 名称即处理器名称
    return context -> settleService.settle(context.shardIndex(), context.shardTotal(), context.jobParameter());
}
```

创建并触发任务：

```sh
curl -X POST localhost:8080/api/v1/apps/order/jobs -H 'Content-Type: application/json' \
  -d '{"name":"settle","handler":"settle","cron":"0 0 2 * * *","shardingTotal":4,"maxAttempts":3}'
curl -X POST localhost:8080/api/v1/apps/order/jobs/settle/trigger -H 'Content-Type: application/json' \
  -d '{"requestId":"manual-20261223-1"}'
```

完整接入示例见 [WorkerEndToEndTests](tests/src/test/java/com/wind/tianshu/tests/WorkerEndToEndTests.java) 与 [SpringBootStarterTests](tests/src/test/java/com/wind/tianshu/tests/SpringBootStarterTests.java)。

## 构建

```sh
mvn -o -B -ntp clean verify -Dmaven.test.skip=false -Dtest.ignore.failure=false -Dtests.fork.count=1
```

需要 JDK 25；父 POM 默认跳过测试，必须显式打开。端到端测试会监听本机回环端口。
