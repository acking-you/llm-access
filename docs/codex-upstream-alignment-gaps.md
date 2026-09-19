# Codex 上游协议对齐差距

对照基准:本地 `~/rust_pro/codex` 检出 `78245b47af`(2026-09-19,`rust-v0.156.0-alpha.7` 之后)。
本仓 Codex 线协议基准是 `DEFAULT_CODEX_CLIENT_VERSION = "0.154.0"`
(`crates/llm-access-core/src/store/mod.rs`)。两者相距 642 个 commit。

本文只记录影响 **API 调用线协议** 的差异,不含上游沙箱、TUI、插件等与网关无关的改动。
每项标注上游落地版本,便于判断是否已经影响线上。

## 1. Guardian 端点撤销,改走 `/responses` + 识别头(已对齐)

上游 #45736(`rust-v0.155.0-alpha.9`)删除了 `codex-api/src/endpoint/guardian*`,
reviewer 与 classifier 统一打 `/responses`,靠请求头区分:

| 用途 | 头 | 上游调用点 |
|---|---|---|
| 同步审查(reviewer) | `x-codex-guardian: reviewer` | `ext/guardian-v2/src/sync_reviewer/mod.rs:98` |
| 异步打分(classifier) | `x-codex-guardian: classifier` | `ext/guardian-v2/src/async_scorer/sampler/connection_pool.rs:280` |

上游在 `core/src/client.rs` 里按该头分支的行为:

- `set_guardian_metadata`(`client.rs:1121`):始终先删除入参里的
  `guardian_credits_requested` 与 `parent_response_id`;仅 reviewer 才回填
  `parent_response_id`;**非** reviewer 且满足 ChatGPT 认证等条件时才写
  `guardian_credits_requested: "true"`。即 classifier 走计费申请路径,reviewer 不走。
- reviewer 强制 `service_tier = None`(`client.rs:1683`、`client.rs:1838`)。
- reviewer 不发 `x-codex-routing-hint`(HTTP 与 WS 两处同构)。
- `features.guardianv2.free_guardian` 保留作配置兼容,但不再作为路由开关,计费由后端决定。

本仓现状:

- `crates/llm-access-codex/src/request/path.rs` 仍把 `/v1/guardian`、
  `/v1/guardian-classifier` 当作独立 upstream 路径。
- `crates/llm-access-codex/src/request/prepare.rs:343-345` 用 `guardian` 标志让这两个路径
  共用 Responses schema,但 `upstream_path` 原样保留 `inference_path`,即仍向上游打
  `/v1/guardian*`。
- `CODEX_UPSTREAM_PASSTHROUGH_HEADERS`(`crates/llm-access/src/provider/codex_auth.rs:20`)
  **不含** `x-codex-guardian`,全仓无该头任何引用。
- `codex_websocket.rs:385-397` 与 `:538-539` 用路径后缀判定 guardian,并据此剥
  `x-codex-routing-hint`。
- `prepare.rs:364-367` 对 guardian 剥 `service_tier`,但对 reviewer 与 classifier 不作区分。

影响:新版客户端的 guardian 请求落到我们 `/v1/responses` 后,区分头被丢弃;
我们自己仍向上游请求一个上游已不再声明的路径。这是唯一可能已在线上表现为失败的项。

### 已完成的改造

引入 `CodexGuardianRole`(`crates/llm-access-codex/src/request/path.rs`),角色而非路径成为
Guardian 的唯一判据:

- **角色解析**:`x-codex-guardian` 为准;legacy 路径(`/v1/guardian` → reviewer、
  `/v1/guardian-classifier` → classifier)仍为旧客户端保留,但与显式头冲突时返回 400。
  非 Responses 端点带该头同样拒绝。HTTP 走 `prepare.rs::resolve_guardian_role`,
  WebSocket 走 `codex_websocket.rs::resolve_websocket_guardian_role`。
- **上游路由**:两种角色统一打 `/v1/responses`。`PreparedGatewayRequest.original_path`
  保留客户端路径以便用量归因,`upstream_path` 改为 `/v1/responses`。
- **识别头**:HTTP 与 WebSocket 都发送 `x-codex-guardian: reviewer|classifier`。
- **按角色区分的行为**:仅 reviewer 剥离 `service_tier` 并抑制 `x-codex-routing-hint`;
  classifier 保留两者。这同时意味着 classifier 的 `priority` 请求保留 fast 计费乘数
  (2x),reviewer 为 1x。
- **`preserve_instructions` 显式化**:`apply_codex_model_transport_profile` 不再从路径
  推断 Guardian,改为由调用方按已解析的角色传入,因为 Guardian 流量现在本身就走
  `/responses`。
- **本仓自有内容审核归类为 classifier**:`structured_review.rs` 的复核请求发送
  `x-codex-guardian: classifier`。它对请求内容做安全分类,而不是审批某个待执行动作,
  因此属于异步打分角色而非同步 reviewer。

`PreparedGatewayRequest` 新增 `guardian_role` 字段承载该角色。

验证:`llm-access-codex` 202 项、`llm-access` 908 项通过,workspace 全量 3069 项通过,
`cargo clippy --workspace --all-targets --locked -- -D warnings` 零告警。

## 2. Workspace routing 头(已对齐)

上游 #45812(`rust-v0.155.0-alpha.9`)新增 `x-openai-account-routing-override`
(`model-provider/src/workspace_routing.rs:12`)。客户端按解析到的 workspace 改写 backend
origin 并带该头,WS 连接缓存 key 也把它算入,路由请求拒绝 HTTP 重定向。

本仓零命中:既不接收也不透传。多 workspace / 企业账号路由信息会在网关处丢失。

### 已完成的改造

**没有**简单加入 `CODEX_UPSTREAM_PASSTHROUGH_HEADERS`,因为上游对该头做了值域约束
(`workspace_routing.rs:57-64`):只允许 `us` 与 `us_cr`,`NO_CONSTRAINT` 表示**不发**该头,
其它值直接报错。盲目透传会把无法识别的区域约束当作不透明值送到后端。

`codex_auth.rs` 新增 `codex_account_routing_override()`:仅当客户端给出 Codex 自己
会发的值时才转发,`NO_CONSTRAINT` 和未知值一律丢弃。HTTP 与 WebSocket 两条路径都接入。

上游对 routed 请求还要求拒绝 HTTP 重定向——本仓 `provider/client.rs:26` 已是
`redirect::Policy::none()`,这一半本来就满足。

## 3. `service_tier: flex` 语义(已确认并补测)

上游 `ServiceTier` 现为两档(`protocol/src/config_types.rs:539`):
`Fast → "priority"`、`Flex → "flex"`;#46230(`rust-v0.156.0-alpha.7`)改成在缺少 catalog
或 fast-mode 支持时也保留用户配置的 Flex。

本仓 `crates/llm-access-codex/src/request/policy.rs` 只认 `fast`/`priority`:
`flex` 原样透传、计费乘数 1,`ForceOff` 也只剥 fast/priority。

### 结论:`ForceOn` 覆盖 flex 是有意行为,保留

我一度把 `ForceOn` 改成放过 flex 以贴合上游,但这会破坏既有用例
`force-on should override a slower tier`(`request/mod.rs`)。该用例名称明确表达了这是
运营策略:`ForceOn` 的语义就是「把这个 Key 钉在 priority 档」,与上游客户端「尊重用户
配置的 tier」不是同一层决策——上游是客户端替用户表达意图,我们是运营方对 Key 施加策略。
因此已还原,仅补充文档说明。

`ForceOff` 与 `Passthrough` 保持放过 flex,这与上游一致;已补测锁定该语义
(含 body 实际未被改写、`stripped` 为假、计费乘数为 1)。

## 4. 图片 `file_id` 引用(已兼容,无需改动)

上游 #45794 / #45543 把 `ContentItem::InputImage` 改为 flatten 的 `ImageReference`,
两个变体:`Inline { image_url }` 与 `File { file_id }`(`protocol/src/models.rs`)。

本仓 `validate_responses_media_urls`(`request/native_responses.rs:785`)只在存在
`image_url` 时校验 data URL,`file_id` 形式直接放过,错误文案也已提到 `file_id`。兼容。

## 5. 旧 remote compaction 实现删除(保留无害)

上游 #44255 / #44273(`rust-v0.155.0-alpha.1`)删除 `codex-api/src/endpoint/compact.rs`
与 `core/src/compact_remote.rs`,只保留流式 v2——走普通 `stream()`,由 turn metadata 的
`request_kind = "compaction"` 标记(`core/src/compact_remote_v2.rs:387`)。

本仓仍支持 `/v1/responses/compact` 并有专门的字段裁剪 `is_compact_responses_field`。
新客户端不再打该路径,保留不会出错;但我们没有实现 `request_kind` / `compaction`
这组 turn metadata 字段,见第 7 条。

## 6. Turn metadata 字段集(基本已对齐)

上游 `core/src/responses_metadata.rs:27-57` 现有 key 包含:
`agent_name`、`request_kind`、`compaction`、`tool_namespaces_info`、
`turn_started_at_unix_ms`、`history_ingest_requested`、`analytics_enabled`、
`parent_turn_id`、`root_turn_id`、`subagent_kind`、`turn_trigger`、`sandbox_mode`、
`auto_review_enabled`、`node_repl_auto_review_required`、`node_repl_disabled`、
`workspaces`、`forked_from_ordinal_exclusive`。

本仓 `request/account_session_identity.rs` 显式重写的只有 `installation_id`、
`session_id`、`thread_id`、`turn_id`、`window_id`、`window_number`、
`context_window_id`、`thread_source`、`sandbox`、`parent_thread_id`、
`forked_from_thread_id`、`guardian_classifier_source_thread_id`,其余整体透传。
`request/turn_metadata.rs` 的 header 投影(只剔 `tool_namespaces_info`)与上游
`compatibility_headers()` 同构。此项无需改动。

## 7. `supports_reasoning_effort_updates` 能力位(已接入,行为待上游启用)

上游 #46530(`rust-v0.156.0-alpha.7`)新增该模型能力位
(`protocol/src/openai_models.rs:487`),决定模型是否接受 `configuration_update` 形式的
reasoning effort 变更;不支持的模型必须使用请求级 effort 并忽略历史里保存的 update 项。

注意上游 `models-manager/models.json` 里该字段 **全部缺省**(= false),所以目前实际行为
仍是「都走请求级参数」。本仓 `codex_models.json` 与 `CodexModelTransportProfile`
没有这个字段,`configuration_update` 项目前原样透传(`astra_tests.rs:80` 有覆盖)。
短期无行为差异,等上游给某个模型打开该位时才会分歧。

### 已完成的改造与一个重要发现

`CodexModelTransportProfile` 现在解析该字段,`supports_reasoning_effort_updates`
进入受信模型画像。

发现:因为**没有任何**上游模型打开该位,`client.rs:878-882` 的实际效果是 Codex 目前
**总是**把 `configuration_update` 从请求副本里过滤掉(持久化历史保留不变)。而我们是原样
转发的,这意味着客户端在历史里塞一条 `configuration_update` 就可能盖过运营方在 Key 上
设置的 `KeyReasoningEffort`。

我一度按上游实现了过滤,但它破坏了三个既有用例(`astra_tests.rs` 两个、
`alignment_tests.rs` 一个),这些用例明确断言**保留** durable configuration。这是本网关
有意支持的持久化 effort 能力,不是漂移,所以已还原,未擅自删除该功能。

当前状态:字段已接入但不改变行为,并加了一个 canary 测试
(`no_pinned_model_yet_accepts_durable_reasoning_effort_updates`)断言所有固定画像该位为
false。一旦上游给某个模型打开它,该测试会主动失败,届时需要你决定:继续为该模型转发
durable effort 项,还是改为服从请求级 effort。

**需要你决策的点**:`configuration_update` 能否覆盖 Key 级 `KeyReasoningEffort`?
如果运营策略应当优先,那么无论上游能力位如何,我们都该在应用 Key effort 时过滤掉客户端
传入的 durable 覆盖项。这是策略问题而非对齐问题,我没有替你改。

## 8. 已确认对齐的部分

- **模型目录**:本仓 `codex_models.json` 与上游 `models-manager/models.json` 对
  `gpt-6-astra` 的字段集合完全一致(无多无缺,值亦相同)。上游多出
  `gpt-daybreak-blue-latest` / `gpt-daybreak-red-latest` 两条 entry,我们通过
  `access_programs.cyber` 走 daybreak,路线不同但可用。
- **顶层字段 allowlist**:`request/fields.rs` 与上游 `ResponsesApiRequest`
  (`codex-api/src/common.rs`)的序列化字段逐个吻合,含 `access_programs`。
- **`access_programs`**:`{"cyber": "standard"}` 与上游 `AccessPrograms` 一致,
  `daybreak_blue` / `daybreak_red` 也认。但我们用 `force_default_access_programs`
  强制覆盖为 standard,客户端无法自选。
- **WebSocket**:`openai-beta: responses_websockets=2026-02-06`、
  `x-openai-internal-codex-responses-lite`、`x-codex-routing-hint`、
  `ws_request_header_x_openai_internal_codex_responses_lite` 均已对齐。
  上游另有 `x-codex-ws-stream-request-start-ms` 与
  `ws_request_header_traceparent` / `tracestate` 两组 client_metadata key,我们没有
  (traceparent 走 HTTP 直通头)。
- **`reasoning.context`**:`auto` / `current_turn` / `all_turns` 已支持。
- **SSE**:`codex_sse.rs:77` 只解析累积所需的少量事件,其余 `_ => {}` 透传,
  上游新增的 `response.new_tool_event`、`response.cancelled`、`response.output_audio.*`、
  `response.reasoning_text.delta` 等不会被吞掉。

## 处理顺序

1. ~~**Guardian**(第 1 条)~~——已完成,见该节「已完成的改造」。
2. ~~**workspace routing 头**(第 2 条)~~——已完成,带值域校验。
3. ~~`flex` 与 `ForceOn` 的交互语义(第 3 条)~~——已确认 `ForceOn` 覆盖为有意行为并补测。
4. ~~`supports_reasoning_effort_updates` 字段占位(第 7 条)~~——字段已接入 + canary 测试;
   `configuration_update` 与 Key effort 的优先级待决策,见该节。
5. `DEFAULT_CODEX_CLIENT_VERSION` 抬到 0.155/0.156 需要配 migration(现有序号至
   `0102`),必须与以上协议改造一起做,不能单独抬版本号。
