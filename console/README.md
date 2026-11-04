# 天枢控制台

面向可信内网的任务工作台，直接消费 Server 的 `/management/v1/`。浏览器不连接调度数据库，不承担执行授权、恢复或配置生效规则。

本模块采用 React + TypeScript + Vite + Ant Design，独立开发、构建并输出静态资源，不加入 Maven reactor。状态使用 React 自带的 useState/useRef；不引入 MobX、路由库、查询框架或通用状态层。当前提供应用范围下的任务列表、创建、配置修改、启停退役、手动触发、取消请求及运行／分片／尝试查询；同时可查配置、状态和取消操作记录。日志、历史重跑、人工核实与 Worker 管理视图尚未提供，结果摘要不能替代完整业务日志。

## 本地启动

先按根 README 初始化并启动 Server。使用 Node.js 20.19+ 或 22.12+（本机验证为20.20.2）及 npm，在仓库根目录执行：

```sh
npm --prefix console ci
TIANSHU_SERVER_URL=http://127.0.0.1:8080 npm --prefix console run dev
```

打开 `http://127.0.0.1:8090`，填写与 Worker 声明一致的应用标识。Vite只监听回环地址；可用 `-- --port 8091` 指定端口。后端地址由服务端开发配置读取，必须是 HTTP/HTTPS 根地址，不编译为浏览器可配置的任意请求地址。请求通过同源代理转发，写入不自动重试。

```sh
npm --prefix console run typecheck
npm --prefix console run build
TIANSHU_SERVER_URL=http://127.0.0.1:8080 npm --prefix console run preview
```

构建结果在 `console/dist/`，生产预览也默认使用8090端口。提交 `package-lock.json`，依赖安装以 `npm ci` 复现；不提交 node_modules 或 dist。应用列表与处理器目录尚无管理查询入口，所以目前由操作者填写真实标识。创建后如需触发，业务 Worker 必须先声明相应处理器。

## 代码组织

- `src/App.tsx`：单页任务工作台、查询选择、待确认命令及异步响应归属。
- `src/JobEditor.tsx`：操作表单、草稿、二次确认和版本冲突核对。
- `src/api.ts` 与 `src/types.ts`：既有管理协议的请求、错误、编码、类型及待确认请求存取。
- `src/main.tsx` 与 `src/styles.css`：应用入口、Ant Design配置和工作台布局。

没有独立前端领域层、Service/Repository包装或全局Store。组件只处理网页状态，调度规则仍由Server裁决。旧的原生DOM脚本和自写Node开发代理已经移除，仅保留Vite工程；原pending schema 1仍可读取并原样重试。

## 独立镜像

构建上下文是本目录。多阶段镜像先通过 npm ci、类型检查与Vite构建，再仅将 dist 复制到Nginx阶段；最终运行镜像不含Node或前端源码：

```sh
docker build -t wind-tianshu-console:local console
docker run --rm -p 8090:8080 -e TIANSHU_SERVER_URL=http://tianshu-server:8080 wind-tianshu-console:local
```

`tianshu-server` 须能从容器网络解析。`TIANSHU_SERVER_URL` 必须为可信配置的根地址，不包含 URI 路径、查询、凭据、空白或 Nginx 指令字符。可通过构建参数 `NODE_IMAGE`、`NGINX_IMAGE` 使用已核验的基础镜像摘要。代理保留原请求的百分号编码，禁止自动切换上游重试命令。当前环境未提供 Docker/Nginx，镜像构建及该代理配置的实际容器运行尚未验证；本机浏览器验证使用Vite生产预览及同源代理。Ant Design运行时注入样式，因此style-src允许内联样式；script-src仍仅允许同源脚本，不允许内联脚本或任意脚本执行。

## 操作语义

- 手动触发返回的是运行受理结果，须刷新运行事实确认是否完成；取消受理也不证明业务已退出。暂停只阻止新运行，退役不删除历史或强制停止在途执行。
- 配置以原版本条件提交。409 时保留表单输入；可显式读取当前版本并核对差异，再确认用新版本提交，不能自动覆盖别人的修改。
- 网络断开、超时或 503 可能发生在提交之后。控制台在发送前将完整待确认命令存入当前标签页的 `sessionStorage`，刷新页面后仍可原样重试，不改变目标、请求身份或参数。成功或明确拒绝才清除。关闭标签页会清除此会话，请先核对未确认操作；其中包含业务输入，勿在共享浏览器留下未处理的会话。
- “默认参数”与显式空文本覆盖分开。Cron 使用六字段表达式，设置计划时须明确时区。普通任务配置默认暂停，避免创建后立即按错误计划执行。
- 按 Server 游标加载更多，运行标识顺序不代表受理时间顺序；查询错误不会冒充空结果。单次取消记录暂展示最多 100 条，完整历史仍可通过管理 API 分页取得。
- 应用/任务路径段 `.`、`..` 无法通过浏览器路径可靠表示，此入口拒绝创建或访问，继续使用 Java 管理入口；不修改 Server 的身份契约。超出 JavaScript 安全整数范围的版本和游标也拒绝发送。
- 缺省不鉴权，应用与操作者仍是内网声明身份；网络访问范围由部署环境保证。本模块不自行增加登录、Token 或用户系统。

## 验证范围

浏览器验证使用 `tests` 中的 `ConsoleTestServer`：正式 Server 宿主、HTTP Worker、文件 Store 和业务 H2 表。页面无预置演示任务。覆盖创建、配置、触发与实际成功、取消、各层详情、审计、含空格游标、已提交但丢响应后的原请求重放，以及版本冲突核对。React迁移另验证旧pending v1恢复、应用/运行切换的迟到响应隔离、运行详情503后重试及标签面板关联。桌面 1440×1000 和窄屏 390×844 使用系统 Chrome/Playwright 验证；未宣称跨浏览器、读屏、生产部署或完整可访问性认证。

当前依赖由锁文件固定：React19.3.1、Ant Design6.6.8、Vite8.3.5、TypeScript7.0.2。生产构建的单个JavaScript产物约633kB（gzip约205kB），Vite给出默认500kB分块提示；当前单页不为消除此提示增加拆包配置或动态加载层，后续根据真实页面增长再评估。构建成功不代表已完成容器部署。
