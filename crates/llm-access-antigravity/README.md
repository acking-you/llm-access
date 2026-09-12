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

启动前设置共享 Postgres 控制库环境变量（见 `llm-access-cursor` 的 ServeConfig），
以及 `ANTIGRAVITY_OAUTH_CLIENT_ID`、`ANTIGRAVITY_OAUTH_CLIENT_SECRET`。远程部署
必须把 Google 控制台中完全匹配的 `ANTIGRAVITY_OAUTH_REDIRECT_URI` 设为公网
HTTPS callback；登录页会生成 URL，用户在任意设备完成登录后把 callback URL
粘贴回管理页，token 会进入共享 OAuth session/账号表。可选设置
`LLM_OAUTH_ANTIGRAVITY_ADMIN_URL` 让 OAuth manager 指向独立数据面。

```bash
llm-access-antigravity serve --bind 127.0.0.1:19095
```

请求使用 Manager 源码中的 `loadCodeAssist` 项目发现和
`v1internal:generateContent` envelope，并实现主/日 endpoint failover、项目降级、
OAuth refresh、真实 SSE 流、tool/image/thinking/JSON schema 映射；没有把 Manager
的 Electron IPC 或加密 SQLite 当作远程接口。
