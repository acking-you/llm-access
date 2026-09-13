# llm-access-antigravity

独立的 Antigravity Cloud Code 数据面。Antigravity 拥有自己的协议 crate、registry、
OAuth 和管理入口；账号池、Key/Group 策略、并发/RPM、代理、usage journal 与监控
复用 provider-neutral 的 llm-access 控制面，不依赖 Cursor provider crate。

- `/api/oauth/*`：Google Authorization Code 登录、远程 callback ticket 和账号同步。
- `/admin/antigravity-gateway/*`：账号、Key、分组、usage、刷新和代理管理 API。
- `POST /v1/messages`、`POST /v1/messages/count_tokens`：Anthropic 兼容接口。
- `POST /v1/responses`：Responses 兼容接口（由共享协议层转换）。
- `GET /v1/models`、`GET /healthz`。

默认模型为 **Gemini 3.8 Flash**，上游准确 ID 是 `gemini-3.8-flash-tiered`。
Messages、count_tokens 和 Responses 请求省略模型、传入空模型或 `default` 时均选择
该模型；显式指定其他模型时保留原选择。`GET /v1/models` 将默认模型放在首位，
返回顶层 `default_model` 和对应条目的 `is_default=true`。接入客户端应选择此默认项，
不要把某个旧模型写死为 Antigravity 默认值。已有客户端缓存的模型偏好需要更新。

启动前只需设置共享 Postgres 控制库环境变量（见
`llm_access::managed_data_plane::config::ServeConfig`）。OAuth manager 内置 Antigravity Manager 使用的 Google OAuth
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


### Hosted web search

Both Messages (`web_search_20250305`) and Responses (`web_search`) support
hosted search alongside client functions. Cloud Code rejects native grounding
mixed with function declarations, so the gateway executes its own search
function using a separate Google-grounded RPC on the same model and selected
account. Search results, citations, replay context and aggregate RPC usage are
returned through the public protocol. Ordinary model output remains streamed.

Search defaults to five invocations per request. Messages `max_uses` supports
0–20. Domain and location restrictions are rejected explicitly because this
Cloud Code integration cannot enforce them. Search errors never become
successful empty results. Search-only requests use Google grounding directly.
