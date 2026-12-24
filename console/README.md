# 天枢控制台

控制台使用 React、TypeScript、Vite 和 Ant Design。Java 管理客户端与页面共用 [管理 REST 契约](../docs/设计.md)，浏览器只访问 `/tianshu/api/v1/`，无需访问 Worker 端点或调度数据库。

## 本地运行

使用 Node.js 20.19+ 或 22.12+，先启动 [Server](../README.md)。在仓库根目录执行以下命令，已有依赖可跳过第一步。

```sh
npm --prefix console ci
TIANSHU_SERVER_URL=http://127.0.0.1:8080 npm --prefix console run dev
```

打开 <http://127.0.0.1:8090>。可信内网默认无需令牌。Server 启用鉴权或页面提示 401 时，点击顶栏“访问令牌”，输入不含空格的可见 ASCII 令牌并保存，无需输入 `Bearer` 前缀。令牌只保存在当前页面内存中，刷新或关闭页面后需重新输入。

保存后，管理请求自动携带 `Authorization: Bearer <token>`。在同一入口点击“清除令牌”即可恢复无令牌访问。更换或清除令牌后，页面重新读取应用列表，不会重放之前的写操作。仅向可信的 Server 提交令牌，部署时使用 HTTPS，勿将令牌写入构建变量。

输入应用标识，点击“切换”。已有应用可从输入框的候选列表选择。页面按浏览器本地时区展示时间，计划时区由作业定义控制。

1. 在“作业管理”新建作业，处理器名称须与 Worker 的 `getName()` 一致。Cron 使用六字段表达式，固定频率和完成后延迟以秒填写。静态分片参数是以分片序号为键的 JSON 对象，例如 `{"0":"east","1":"west"}`。
2. 点击“立即触发”可传入仅对本次生效的 JSON 参数和可选延迟。受理后查看运行详情。停用会停止后续计划，已创建的运行仍需单独取消。
3. 在“运行历史”按运行状态筛选记录，进入分片明细查看触发来源，按尝试代次读取日志。每次尝试的副本最多 1,000 行、64 KiB，截断处标记 `[TRUNCATED]`。失联记为结果未知。取消需要业务协作退出，重跑会创建新的运行，执行前需确认外部副作用可以安全重复。
4. 在“在线 Worker”核对处理器与并发容量，在“操作审计”查看已受理的人工操作。页面通过 `X-Operator` 声明操作来源为 `console`。默认内网部署不提供用户认证。

新建要求目标不存在，编辑按读取时的版本提交。遇到版本冲突，编辑器保留草稿并读取当前配置，核对后关闭弹窗重新编辑。网络超时不代表写入失败，先核对运行历史或审计记录。页面不会自动重试命令。

## 构建与部署

```sh
npm --prefix console run build
TIANSHU_SERVER_URL=http://127.0.0.1:8080 npm --prefix console run preview
```

构建先执行 TypeScript 类型检查，静态文件输出到 `console/dist/`。Vite 开发和预览均代理管理 API，目标默认为 `http://127.0.0.1:8080`。独立 Nginx 镜像保留同源代理，`TIANSHU_SERVER_URL` 只能配置可信的 HTTP(S) 服务根地址。

```sh
docker build -t wind-tianshu-console:local console
docker run --rm -p 8090:8080 -e TIANSHU_SERVER_URL=http://tianshu-server:8080 wind-tianshu-console:local
```

如需在不同来源的静态站点直接访问 Server，构建时设置 `VITE_TIANSHU_API_ORIGIN` 为 Server 的 HTTP(S) 根地址。在 Server 启动环境中设置 `TIANSHU_ALLOWED_ORIGIN` 为前端的完整来源（协议、主机、端口，不带尾部斜杠）。静态站点的 CSP 需在 `connect-src` 中允许该 Server。随附的 Nginx 与预览配置默认仅允许同源请求。
