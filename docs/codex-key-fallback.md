# Codex key 独立模型链

> 本页保留早期列表模式的演进记录。当前入口、Codex 账号池节点、审核、流式切换和图形交互以 [Fallback 路由图](fallback-routing-graph.md) 为准；不要据此页的早期描述推断当前 `enabled` 或入口行为。

在 `/console/codex/keys` 创建或编辑 Key，开启「仅使用备用模型链」。每个 Key 保存自己的有序模型列表；默认关闭，开启后的默认顺序为 Cursor / `grok-4.6` → Antigravity / `gemini-3.8-flash-tiered`。

创建 `POST /admin/llm-gateway/keys` 和修改 `PATCH /admin/llm-gateway/keys/{id}` 都接受可选的 `codex_fallback`：

```json
{
  "codex_fallback": {
    "enabled": true,
    "first_output_timeout_seconds": 10,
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

开启独立模型链后直接调用配置中的模型，跳过源网关的关键词审核、动态工具 cyber 审核、结构化模型复核和审核封禁检查。`moderation_enabled` 与 `moderation_fallback_enabled` 在此模式下不生效，关闭独立链后恢复原有策略。Key 认证、额度、并发与 RPM 限制仍然执行。

Cursor / Antigravity 校验配置中的内部凭据及完整追踪标记后，也不再对受信内部调用执行关键词审核。普通 Key 即使伪造追踪头仍执行原有审核策略。独立链请求不新增 Review ID 或审核 Usage；历史审核记录保留。目标服务全部失败时返回最后一个目标的错误，不包装为内容审核失败。

重用现有模型链执行器：当前渠道重试及可用账号池耗尽后再尝试下一项；服务错误、RPM 不足或流开始前的失败都可切换。正文或工具输出一旦提交，不再换模型。全部失败返回最后一个错误，绝不回到 Codex 账号。

Antigravity 的 Gemini 路径将客户端工具的 JSON Schema 放入 `functionDeclarations[].parametersJsonSchema`，不把完整 JSON Schema 写入 Google 受限的 `parameters` proto 字段。`$schema`、嵌套数值约束和引用等内容原样保留，由上游验证。Claude 路径使用 Google `parameters`，转换引用并去除不支持的 `$schema`、`encrypted` 等 Schema 注解；参数名和 default/example 中同名业务数据保留。

Gemini 工具历史优先原样回传已保存的 `thoughtSignature`。从 Cursor/Grok 等其他模型切换而来的历史，或客户端没有回传签名时，若某个模型步骤的首个工具调用缺少签名，则使用 Google 官方支持的 `skip_thought_signature_validator` 导入标记，避免 `Function call is missing a thought_signature` 400。工具名称、参数、结果和普通对话历史保留；不会覆盖已有签名，也不会给同一步骤后续的并行调用添加签名。此兼容保留可见历史，但无法恢复原模型未提供的内部推理状态。Usage 内部事件的完整上游请求中可查看哪些步骤使用了导入标记。参见 [Google 工具历史迁移说明](https://ai.google.dev/gemini-api/docs/generate-content/thought-signatures#faqs)。

历史 thinking 块若携带网关标记的 Grok、Codex 或 Kiro 推理签名，Gemini 仅接收其中可读的 thinking 文本；这些外来签名不会写入 Google 的 `thoughtSignature`。没有可读文本的外来 thinking 块被省略。原生 Gemini 签名、工具参数与结果以及普通文本中的同名字段或签名字串保持原样。

Codex 专用 `/responses/compact`、Guardian、文件、实时及生图接口不在此模式支持范围内，明确拒绝并且不调用 Codex。需要原生压缩的客户端须使用本地压缩或关闭此选项。

## Usage 溯源

A Codex request writes one source-key Usage record for the entire automatic fallback chain. Its ID matches the public `x-llm-usage-id`; its status, error and stream outcome describe the final request result. The original request body appears once. `codex_request_chain.attempts` retains ordered failures, successes, models, accounts, token counts and routing diagnostics inside that record. Attempt IDs are correlation IDs, not separate Usage-detail URLs.

Managed providers continue to record their actual internal account costs. `request_accounting` preserves the source key and native account/model pricing deltas from every billable attempt, including partial failed generations; fallback observations are excluded from source-key charges. Consolidation therefore changes request/error counts without changing quota accounting or upstream costs. The request is persisted after the response ends (or is cancelled) and all provider usage finalizers have finished. Old per-attempt records remain readable; this change does not rewrite historical Usage.

- `special_request_type`: `codex_key_fallback` / `codex_key_fallback_provider`。
- `moderation_fallback.trace.trigger`: `key_route`（主动路由）；`key_route_review` 仅用于旧版审核记录或被其他请求显式选作复核模型的内部调用；原审核拒绝回退仍为 `moderation`。
- 同一生成链共享 `invocation_id`；每步各自拥有 `source_usage_event_id` 和 `cursor_usage_event_id`（历史字段名，亦可关联 Antigravity）。
- `model` 保留客户端模型，`mapped_model` 记录实际目标模型。
- `moderation_fallback_chain` 包含步骤、目标数、此前失败的模型/渠道/状态/错误与 Usage ID。
- `codex_key_route` 明确记录配置模型链、`codex_account_dispatch: false` 与 `gateway_moderation: "bypassed"`。

控制台 Usage 显示「Key 模型链」「模型链审核」标记、目标渠道与模型、此前失败原因和源/内部事件跳转。未发起复核时不会伪造 Review ID。

## 存储与发布

迁移 `0098_codex_key_fallback.sql` 在 `llm_key_route_config` 中增加 JSONB 策略。创建、修改、管理列表、SQL 认证、认证缓存和本地 dispatch replica 都携带同一策略；旧 Key 默认关闭。

主 API 执行新路由；Cursor/Antigravity 服务需要新版本来识别 `key_route` / `key_route_review` 内部追踪标记，并沿用受信内部 Key 校验。独立生图服务需要新版本来拒绝开启该选项的 Key。控制台需发布对应前端；usage worker 不需要因这一诊断 JSON 扩展重启。源代码提交不代表已经部署。

## Cursor Usage 估算

Cursor Key 和 Codex 源 Key 的创建/修改接口接受 `cursor_cache_hit_rate_bps`：整数 0–10000，100 表示 1%。默认 0，PATCH 省略保持原值，设置 0 恢复保守估算。控制台显示为 0–100% 的百分比输入。

只在实际 Cursor Agent 传输缺少缓存计数时使用此比例；Grok 原始 usage 不变。上游 input/output 缺失时使用本地估算，已报告的计数（包括 0）始终优先。成功请求的响应、Usage 记录与 token 汇总使用相同计数；`usage.estimation` 和日志的 `cursor_usage_estimation` 标注估算字段及比例，原始可选计数保留在 `cursor_usage`。失败请求不生成估算用量。源 Key 的比例只通过验证内部凭据的调用传递，不接受公开请求头覆盖。

模型尝试先遍历全部可用账号，不再用固定的三账号重试上限提前结束账号池。并发/RPM 拒绝属于账号级限制，本次请求跳过该账号，不消耗它的其他模型额度。已提交内容后不重放。

独立链中连续且连接同一服务、使用同一内部 Key 的 Antigravity 模型合并为一次账号选号。选号读取上游快照中每个账号、每个模型独立的 `remaining_fraction` 和 `reset_at`；确认额度为 0 且尚未重置的模型不发送请求，额度未知或已到重置时间的模型仍允许尝试。例如配置 Gemini → Claude，A 号 Gemini 为 0、Claude 有额度时，A 的首选直接变为 Claude，B 的首选仍可为 Gemini；再按各账号首选模型的剩余额度排序选号。所有账号的首个可用模型均失败后，才尝试各账号剩余的后续模型（如 B 的 Claude），每个账号/模型组合至多尝试一次。模型切换仅限该 Key 明确配置的链，不额外加入模型。

源 Usage 的 `mapped_model` 取最终实际响应模型；内部 Usage 的 `transport_attempts` 保留账号、模型、额度选号理由、并发/RPM 拒绝及上游失败。额度来自最近一次上游快照，未把未知余额当成 0。

迁移 `0099_cursor_key_cache_rate.sql` 增加整数配置列。需先应用迁移，再更新 API、Cursor、Antigravity 和控制台；无需重启 usage worker。

## 思考等级、首包和缓存复用

所有类型的 API Key（Codex、Kiro、Cursor/Grok Bot、Antigravity）均通过 `reasoning_mode` 选择思考策略，创建和编辑页都提供以下选项：

| 值 | 界面选项 | 行为 |
| --- | --- | --- |
| `default` | 仅作默认值 | 客户端等级、固定预算和关闭思考优先；缺少设置时补充 Key 等级。Kiro 原生模型的显式思考别名也优先于 Key 默认值。 |
| `passthrough` | 跟随客户端 | Key 不补充等级，保留客户端选择与原有模型默认行为。 |
| `force` | 强制覆盖 | 替换客户端等级与预算，即使客户端关闭思考也采用 Key 等级。 |
| `cap` | 限制上限 | 缺省使用 Key 等级；更高等级降至上限，保留更低等级、关闭思考和更小预算。 |

`reasoning_effort` 取值 `low`、`medium`、`high`、`xhigh`、`max`，默认 `medium`。策略在协议转换与模型校验前执行，覆盖 Codex HTTP/WebSocket、Kiro 原生池与直连 Anthropic、Cursor/Grok Bot、Antigravity。具体等级转换和支持范围仍由上游协议决定；选择“跟随客户端”不等于关闭模型自身的默认思考。

迁移 `0113_key_reasoning_mode.sql` 将现有 Kiro Key 设为 `default`，其余现有 Key 保留 `force`；新建 Key 默认 `default`，已选等级不变。需要先应用迁移，更新主 API 和独立 Cursor/Antigravity 数据面服务，再更新控制台。跨池 fallback 使用源 Key 策略，只有受信内部请求可以传递该策略；图中明确配置的节点等级继续强制生效；源 Key 使用 `cap` 时，节点只能进一步收紧上限，不能提高客户端较低的选择。

编辑页的“限制为 medium 及以下”开关设置 `reasoning_mode=cap`、`reasoning_effort=medium`；关闭后恢复 `default` / `medium`。新建页可选择“限制上限”。客户端 `high` / `xhigh` / `max`、Kiro 模型思考别名、Responses 会话内配置更新均受限制。固定 token 预算采用网关已有预算档位作为上限：low 1024、medium 8192、high 24576、xhigh / max 32768；这些是网关预算规则，不代表不同供应商的命名等级完全等价。不支持上限等级的模型返回校验错误；自动 Grok 池不会使用无法保证 effort 的 Grok Bot。迁移 `0118_key_reasoning_cap.sql` 扩展数据库约束，不改变现有 Key 策略；使用前需更新迁移、相关数据面服务和控制台。

上限策略只调整本次请求的协议控制字段，不改历史消息、思考签名、工具定义或工具参数。它限制推理消耗，实际缓存复用仍依赖稳定历史前缀、会话 ID 与账号亲和性，不能以缓存 token 估算代替实测命中率。

`codex_fallback.first_output_timeout_seconds` 默认 10，允许 1–300 秒，`null` 关闭。存在后续 Antigravity 时，每次 Cursor/Grok 调用从发起请求开始等待首个非空上游响应体包；思考、正文和上游心跳都算首包，网关自行发送的 keepalive 不算。收到首包即解除这个期限，后续生成可以超过 10 秒；流式和非流式语义一致，非流式在内部流式收集后返回完整 JSON。首包超时会取消当前尝试、跳过余下 Cursor 目标并继续 Antigravity；Antigravity 不应用此期限。收到部分正文后发生上游错误，仍按同一模型链继续 fallback。旧配置缺少此字段时采用 10 秒。

首段正文立即转发，不再等待结束或工具事件。失败尝试的预备事件不会混入获胜响应。Responses 保留统一的 response ID、顺序事件、工具 call_id/arguments 和 `response.completed.response.usage`：`input_tokens` 包含缓存，`input_tokens_details.cached_tokens` 是缓存子集，`output_tokens` 和 `total_tokens` 与之对应。估算仍独立标记，不伪装成真实缓存。

Cursor / Grok / Antigravity 按当前模型剩余额度降序选择，已知正余额排在未知余额之前，忙碌或失败再依次换号。同额度账号按 Key 隔离的稳定会话顺序选择，避免每轮随机破坏复用。Grok Messages 与 Responses 都保留客户端 `prompt_cache_key`，缺失时使用稳定会话标识；补齐 Codex 的 `session-id` / `session_id` 识别。Cursor Agent 继续使用原生 conversationState / KV 增量续接，不向原生协议添加未定义的缓存参数。

Usage 的 `moderation_fallback_chain.previous_attempts` 保留超时 504 与先前 Usage ID；主动取消的内部流通过这些 ID 关联。`key_reasoning_effort` 记录配置，`timing_phases_ms.first_visible_output_elapsed_ms` 区分真实内容与 `first_sse_write_ms` 的首次 SSE 写出。NewAPI 当前 `frt` 计的是首个接受的事件，并非客户端看到正文的时间；Chat Completions 转发还会暂存一帧，因此两个数不能当作同一指标比较。

发布前应用迁移 `0100_key_reasoning_effort.sql`，随后更新 API、Cursor、Antigravity 和控制台；usage worker 不需要重启。
