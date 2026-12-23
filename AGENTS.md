# 天枢项目行动约定

## 项目依据

- 先读[项目宗旨](docs/项目宗旨.md)，再读[设计](docs/设计.md)。宗旨记录目标与取舍，设计记录现行概念、机制和切片状态；源码与测试确认实现状态。
- 以 ElasticJob 能力为基线；坚持抽象简洁、部署与接入简单、默认云原生且不绑定 K8s。
- 这是 Wind 基础设施项目，使用 `wind-middleware` parent 与 `${revision}`；不套业务项目的 face/biz/impl 分层。
- 旧实现保留在 tag `legacy-v0`，只作为行为参照；v2 不做兼容与数据迁移。

## 设计与实现

1. 每个改动先说明消费者、目的、不变量和可观察结果，选择完整满足需求的最简单实现。不为形式增加接口、工厂、策略、配置或透传服务。
2. 规则在 `server` 的 `domain` 包实现（领域对象自带状态转换）；`store` 只做 SQL 与映射，不编排用例；`service` 划定事务并编排用例。不新增存储 SPI。
3. 业务只依赖 `api`；`protocol` 只放 Worker 协议 DTO；Server 内部模型不进入 `api`/`protocol`。
4. 对外业务能力使用 `Wind` 前缀（`WindJobHandler`、`WindJobContext`、`WindJobWorker`）；领域模型和内部类型不加前缀。异常根类为 `WindJobException`。
5. 状态只用设计第 3 节定义的枚举；新增状态、字段或协议前先更新设计并说明它解决的问题。
6. 文档只记录现行结论，不累积历轮过程；影响概念、协议或接入方式的改动同步更新 `docs/设计.md`。

## 必须保持的调度语义

- Job、Run、Shard、Attempt 各有身份；重试不改写历史，重跑生成新 Run。
- 触发防重依赖条件更新加唯一键；领取、续租、回报以 `attemptNo` 为 fencing 条件；多 Server 并发执行任一循环都必须安全。
- 结果未知记为 `LOST`，不冒充成功、失败或未执行；未开始即收回的分片不消耗重试预算。
- 应用启动不得创建或覆盖任务配置。
- 不承诺业务恰好一次；业务幂等是接入前提。

## Java/Wind 约规

- JDK 25；源码设计、实现与 CR 读取 `wind-coding-conventions` 的通用 Java 规则；项目不是业务服务，Wind 业务分层专项不适用。
- 中文注释与文档；公共类型和方法说明职责、边界、失败语义。测试方法使用 `testXxx` 命名，测试类以 `Tests` 结尾。
- 当前没有共享的 IDEA Code Style；按邻近代码保守编辑，不全仓格式化。

## 验证

- 从项目根目录用 JDK 25 执行（父 POM 默认跳过测试，必须显式打开）：

  ```sh
  mvn -o -B -ntp clean verify -Dmaven.test.skip=false -Dtest.ignore.failure=false -Dtests.fork.count=1
  ```

  当前机器已验证的 Maven 为 `/Users/wuxp/Development/apache-maven-3.6.3/bin/mvn`，JDK 为 `/Users/wuxp/Library/Java/JavaVirtualMachines/temurin-25.0.4.1/Contents/Home`。离线构建要求依赖已缓存，缺依赖与代码失败分开报告。
- 测试验证外显行为：状态、持久化事实、协议响应与并发/故障边界；不断言私有调用顺序。领域规则用纯单元测试，存储与用例用 H2 内存库，跨进程场景放在 `tests`。
- 项目规则不授予推送、部署、生产数据或破坏性操作权限。
