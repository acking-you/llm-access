# llm-access-antigravity

独立的 Antigravity Cloud Code 数据面。它直接复用 llm-access 的 Cursor
provider 栈：Postgres 账号池、OAuth session、并发/RPM 限制、代理、刷新、模型
目录、usage journal、监控和管理 API 都与 Cursor 使用同一套实现，进程只切换
到 Antigravity provider/upstream namespace。

- `/api/oauth/*`：Google Authorization Code 登录、远程 callback ticket 和账号同步。
- `/admin/antigravity-gateway/*`：账号、分组、usage、刷新和代理管理 API。
- `POST /v1/messages`、`POST /v1/messages/count_tokens`：Anthropic 兼容接口。
- `POST /v1/responses`：Responses 兼容接口（由共享协议层转换）。
- `GET /v1/models`、`GET /healthz`。

启动前只需设置共享 Postgres 控制库环境变量（见 `llm-access-cursor` 的
`ServeConfig`）。OAuth manager 内置 Antigravity Manager 使用的 Google OAuth
client，默认监听 `127.0.0.1:19194`，所以从浏览器管理页面点击登录后会自动打开
Google 授权并接收回调、保存 token、同步账号；不需要复制 callback，也不需要手工
配置 OAuth。使用自有 Google OAuth client 时才需要覆盖
`ANTIGRAVITY_OAUTH_CLIENT_ID`、`ANTIGRAVITY_OAUTH_CLIENT_SECRET` 和匹配的
`ANTIGRAVITY_OAUTH_REDIRECT_URI`。可选设置 `LLM_OAUTH_ANTIGRAVITY_ADMIN_URL`
让 OAuth manager 指向独立数据面。

内置 client 是 Google loopback desktop client，因此免配置登录要求浏览器能访问
OAuth manager 的 `127.0.0.1:19194` 或 `localhost:19194`；远程部署时使用 SSH 端口转发。
公网 HTTPS 反向代理不能直接作为内置 client 的回调地址，除非换成已注册的 Web OAuth
client 并覆盖上述三个环境变量。

```bash
llm-access-antigravity serve --bind 127.0.0.1:19095
```

请求使用 Manager 源码中的 `loadCodeAssist` 项目发现和
`v1internal:generateContent` envelope，并实现主/日 endpoint failover、项目降级、
OAuth refresh、真实 SSE 流、tool/image/thinking/JSON schema 映射；没有把 Manager
的 Electron IPC 或加密 SQLite 当作远程接口。
