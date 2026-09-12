# llm-access-antigravity

独立的 Antigravity Cloud Code 网关。它复用了 `llm-access-cursor-protocol` 的
Responses 请求降级逻辑，提供以下 HTTP 接口：

- `GET /api/oauth/google/start`：生成远程 Google Authorization Code URL。
- `GET|POST /api/oauth/google/callback`：校验一次性 state，交换并保存 token。
- `GET /api/oauth/google/status`：返回脱敏登录状态。
- `POST /v1/messages`：Anthropic Messages 兼容接口。
- `POST /v1/responses`：OpenAI Responses 兼容接口。
- `GET /v1/models`、`GET /healthz`。

启动前设置 `ANTIGRAVITY_OAUTH_CLIENT_ID`、`ANTIGRAVITY_OAUTH_CLIENT_SECRET`，并为
远程部署设置 Google 控制台中完全匹配的
`ANTIGRAVITY_OAUTH_REDIRECT_URI`（建议 HTTPS 公网地址）。可选设置
`ANTIGRAVITY_API_KEY` 保护 API 和 OAuth 管理端点。

```bash
llm-access-antigravity serve --bind 127.0.0.1:19095
```

令牌保存在 `ANTIGRAVITY_STATE_FILE` 指定的本地文件，写入采用临时文件替换并设置
`0600` 权限。请求使用 Manager 源码中的 `loadCodeAssist` 项目发现和
`v1internal:generateContent` envelope；没有把 Manager 的 Electron IPC 或加密 SQLite
当作远程接口。
