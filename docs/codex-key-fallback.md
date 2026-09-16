# Codex key 独立模型链

在 `/console/codex/keys` 创建或编辑 Key，开启「仅使用备用模型链」。每个 Key 保存自己的有序模型列表；默认关闭，开启后的默认顺序为 Cursor / `grok-4.6` → Antigravity / `gemini-3.8-flash-tiered`。

创建 `POST /admin/llm-gateway/keys` 和修改 `PATCH /admin/llm-gateway/keys/{id}` 都接受可选的 `codex_fallback`：

```json
{
  "codex_fallback": {
    "enabled": true,
    "targets": [
      { "provider_type": "cursor", "model": "grok-4.6" },
      { "provider_type": "antigravity", "model": "gemini-3.8-flash-tiered" }
    ]
  }
}
```

`codex_fallback` 是整个策略对象；修改时提交完整对象。省略该字段保持原值，`enabled: false` 关闭独立链。列表允许 1–8 项，可排序，同一渠道和模型不能重复。Provider 仅允许 `cursor` 和 `antigravity`。不接受 Key 级 URL 或凭据。

每项的连接信息来自现有全局审核 Fallback 配置：Cursor 首项和 `moderation_fallback_additional_targets`。优先匹配相同渠道与模型的配置，没有时使用该渠道的首个配置，并替换为此 Key 指定的模型。管理员需先配置对应服务和内部 Key；缺少连接配置会记录失败并尝试下一项。模型名称由目标渠道验证。

## 请求与审核

此模式在查询 Codex 账号组之前接管请求。Codex 组为空、账号不可用、Codex RPM 满或已有 Codex 会话亲和性均不参与模型选择。Key 认证、额度、全局请求限流和 Key 并发/起步间隔仍生效；Key 限制来自认证快照，不为每次生成查询管理接口。

支持 `/v1/responses`、`/v1/chat/completions` 及其 Codex 网关别名；Messages 使用 `/api/codex-gateway/v1/messages`（公共 `/v1/messages` 仍属于 Kiro）。支持流式输出。`GET /v1/models` 返回本 Key 的模型链。WebSocket 握手返回 426，要求客户端使用 HTTP Responses 并发送完整上下文。已建立的 WebSocket 每次新请求重新检查 Key 策略；开启后返回 `websocket_http_required` 并关闭连接，不再发送新的 Codex 请求。

正式审核始终运行，包括用户/工具结果审核、动态工具调用的 cyber 审核和已有会话封禁检查。命中后的结构化复核使用同一 Key 的模型链，无需专用 Codex 审核账号。审核超时、格式错误和其他审核失败保持 fail-closed。已明确复核的拒绝沿用现有审核 Fallback 规则；未经确认的封禁不会转发。审核不是对每个未命中请求都额外发起一次模型调用。

审核由源网关执行。Cursor / Antigravity 验证配置中的内部凭据及完整追踪标记后，不再对内部调用重复扫描关键词，避免审核提示词被当作待封禁内容。普通 Key 即使伪造追踪头也继续执行原有审核策略。

普通 HTTP 客户端无需额外提供 Codex 会话头。独立链在审核前执行与普通 Codex 入口相同的 CPA 会话标识处理：保留显式身份，否则按调用者和请求根上下文派生身份，供审核线程和缓存关联使用，不需要查询 Codex 账号。

`Content review is temporarily unavailable` 表示结构化审核未能完成，具体原因见 Usage 的 `codex_content_review.review_failure_kind` / `review_failure_message`。它不是所有模型调用错误的统一文案；业务模型链耗尽时仍返回最后一个目标的错误。

重用现有模型链执行器：当前渠道重试及可用账号池耗尽后再尝试下一项；服务错误、RPM 不足或流开始前的失败都可切换。正文或工具输出一旦提交，不再换模型。全部失败返回最后一个错误，绝不回到 Codex 账号。

Antigravity 将客户端工具的 JSON Schema 放入 `functionDeclarations[].parametersJsonSchema`，不把完整 JSON Schema 写入 Google 受限的 `parameters` proto 字段。`$schema`、嵌套数值约束和引用等内容原样保留，由上游验证。

Codex 专用 `/responses/compact`、Guardian、文件、实时及生图接口不在此模式支持范围内，明确拒绝并且不调用 Codex。需要原生压缩的客户端须使用本地压缩或关闭此选项。

## Usage 溯源

每次模型尝试沿用源/内部两侧的独立 Usage：源 Key 记录用户侧 token/计费，内部 Key 记录实际 provider 账号、成本及账号重试；失败记录与成功记录都保留。连接失败等尚未进入目标服务的尝试只有源记录。

- `special_request_type`: `codex_key_fallback` / `codex_key_fallback_provider`。
- `moderation_fallback.trace.trigger`: `key_route`（主动路由）或 `key_route_review`（模型复核）；原审核拒绝回退仍为 `moderation`。
- 同一生成链共享 `invocation_id`；每步各自拥有 `source_usage_event_id` 和 `cursor_usage_event_id`（历史字段名，亦可关联 Antigravity）。
- `model` 保留客户端模型，`mapped_model` 记录实际目标模型。
- `moderation_fallback_chain` 包含步骤、目标数、此前失败的模型/渠道/状态/错误与 Usage ID。
- `codex_key_route` 明确记录配置模型链与 `codex_account_dispatch: false`。

控制台 Usage 显示「Key 模型链」「模型链审核」标记、目标渠道与模型、此前失败原因和源/内部事件跳转。未发起复核时不会伪造 Review ID。

## 存储与发布

迁移 `0098_codex_key_fallback.sql` 在 `llm_key_route_config` 中增加 JSONB 策略。创建、修改、管理列表、SQL 认证、认证缓存和本地 dispatch replica 都携带同一策略；旧 Key 默认关闭。

主 API 执行新路由；Cursor/Antigravity 服务需要新版本来识别 `key_route` / `key_route_review` 内部追踪标记，并沿用受信内部 Key 校验。独立生图服务需要新版本来拒绝开启该选项的 Key。控制台需发布对应前端；usage worker 不需要因这一诊断 JSON 扩展重启。源代码提交不代表已经部署。
