# 璇玑控制台（Wind Job Console）

控制台基于 React 19、TypeScript、Vite 与 Ant Design 6 构建，采用 **「观象授时」东方星象器物视觉体系**。Java 管理客户端与页面共用 [管理 REST 契约](../docs/设计.md)，浏览器只访问 `/wind-job/api/v1/`，无需访问 Worker 端点或调度数据库。

## 本地运行

使用 Node.js 20.19+ 或 22.12+，先启动 [Server](../README.md)。在仓库根目录执行以下命令：

```sh
npm --prefix console ci
WIND_JOB_SERVER_URL=http://127.0.0.1:8080 npm --prefix console run dev
```

打开 <http://127.0.0.1:8090>：

1. **三态自适应登录门禁**：
   - **内网免密模式**（Server 未配置 `WIND_JOB_AUTH_TOKEN` 与 `WIND_JOB_CONSOLE_USERS`）：免登录直接进入工作台，顶栏支持设置操作人署名（默认保存于当前浏览器，用于填充操作审计 `X-Operator`）。
   - **独立控制台账号或共享令牌模式**：Server 配置 `WIND_JOB_CONSOLE_USERS="wuxp:secret"`（推荐，实现人机凭证分离与实名审计）或 `WIND_JOB_AUTH_TOKEN` 后，未登录时自动呈现「璇玑 · 观星台」登录门禁页；验证通过后签发仅保存在当前标签页 `sessionStorage` 的短期无状态 HMAC 会话票据，顶栏可随时退出会话。
2. **命名空间级应用管理与二级定界**：左侧首项「应用管理」一屏巡检当前命名空间下所有接入应用的中文名称、负责人、启用任务数、在线节点容量（无在线节点时高亮预警）与失败运行数；支持新建应用（可同时登记新命名空间）、编辑元数据、安全退役删除空应用，并一键下钻至指定应用的「任务管理」「运行历史」或「在线 Worker」。
3. **任务管理与检索**：支持按任务中文名称或英文标识实时模糊搜索，以及按启停状态、触发类型筛选；新建或在线编辑 Cron 六字段表达式、固定频率、完成后延迟及静态分片策略。
4. **运行历史、分片下钻与链路跳转**：运行列表同时展示任务中文名称与英文标识，支持关键字加运行状态组合过滤；进入分片明细按尝试代次查阅深色终端执行日志与异常堆栈，支持一键复制 32 位 `traceId` 或按 Server 配置的 `WIND_JOB_TRACE_URL_TEMPLATE` 外跳全链路平台。

## 构建与部署

```sh
npm --prefix console run build
WIND_JOB_SERVER_URL=http://127.0.0.1:8080 npm --prefix console run preview
```

构建先执行 TypeScript 类型检查，静态产物输出到 `console/dist/`。独立 Nginx 镜像以非 root 用户运行并保留同源反向代理。
