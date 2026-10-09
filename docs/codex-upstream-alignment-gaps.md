# Codex 上游协议对齐差距

当前对照基准：`openai/codex` 的 `2351d9e1b608e6f9d9a3699b71d7eb39ee41cfa4`
（2026-10-09），默认客户端版本 `0.162.0`。本次修复见第 12 条；第 1–11 条为历史记录，
其中旧请求形状、版本及测试数量不能作为当前实现或已部署版本的证明。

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

## 7. 持久化 reasoning 配置（已对齐）

当前上游目录为 `gpt-6-astra`、`gpt-6.1-sol` 开启
`supports_reasoning_effort_updates`。网关保留 `configuration_update` 输入项，
与请求级 reasoning 使用同一份模型校验，支持无符号整数预算及命名 effort。

Key 策略适用于持久化配置：`force` 同时覆盖请求级 effort 与输入中的配置更新，
防止历史项覆盖运营方强制设置；`default` 和 `passthrough` 保留客户端显式设置。
未新增运营配置，也不删除历史输入项。

## 8. 已确认对齐的部分

- **模型目录**:本仓 `codex_models.json` 与上游 `models-manager/models.json`(`49e95cc73f`)
  逐字段一致,仅排除 `gpt-daybreak-blue-latest` / `gpt-daybreak-red-latest` 两条 entry——
  我们通过 `access_programs.cyber` 走 daybreak,路线不同但可用。运行时目录由第 10 条的
  注册表维护,内置文件只是种子。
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

## 9. `78245b47af..49e95cc73f` 增量

| 上游改动 | 线协议影响 | 本仓处理 |
|---|---|---|
| #47332 新增 `gpt-6-sol` / `gpt-6-luna` | 两者都是 Lite(`code_mode_only`、272K/872K 上下文),`minimal_client_version` 0.155.0;`shell_type` 为 `shell_command`,关闭 plugin/app 使用说明;Luna 无 `ultra` 档 | 已同步内置目录;运行时由运维显式同步注册表(第 10 条) |
| #47130 `gpt-5.6-sol` 去掉 `ultrafast` 档;#47085 描述与优先级调整;#47118 Code Mode 工具消息可由目录覆盖 | 仅目录数据 | 随目录同步,网关原样透传目录字段 |
| #47327 图片生成失败时保留 request ID | 客户端在失败响应上也读 `x-codex-imagegen-request-id` | 已对齐:`llm-access-codex-image` 在成功与失败响应上都转发该头 |
| #47162 Guardian v2 classifier 应用 workspace routing | classifier 请求也带 `x-openai-account-routing-override` | 无需改动:第 2 条的 `codex_account_routing_override()` 已覆盖 HTTP 与 WS 全部 `/responses` 请求 |
| #47081 MCP attribution 累积 | 只发往 `api.openai.com` 与 ChatGPT 自有域名 | 无需改动:经网关的客户端不会发送该元数据 |
| Guardian thread context / extra policy / SQLite 清理(#47125、#47272、#47275、#47302、#47303) | 客户端本地行为 | 无线协议变化 |

实验性 `rust-v0.156/0.157` alpha 不是抬 `DEFAULT_CODEX_CLIENT_VERSION` 的依据;新模型只要求
0.155.0,当前 0.155.1 已满足。

## 10. 模型目录注册表(运维一键同步)

此前模型列表完全由内置 `codex_models.json` 决定:上游发布新模型后,`/v1/models`、
`/api/llm-gateway/model-catalog.json` 都会把它过滤掉,请求校验也返回
「unsupported Codex model」,每次都要手工同步文件并发版。

现在 `llm-access-codex::models` 维护一个进程级 `CodexModelRegistry`:

- **种子**:内置 `codex_models.json`,离线或从未同步时照常工作。
- **同步目录**:`install_synced_model_catalog` 把一份已合并的同步目录叠加到内置目录上,
  同 slug 以同步目录为准;每次安装整体替换上一份同步目录。
- **合并**:`merge_synced_model_catalog` 把新拉到的目录合并进已持久化的目录。只新增或更新,
  不删除——单个账号的目录可能缺少其它账号能用的模型,而上游本身会拒绝账号无权使用的模型。
  `gpt-reserve` 是账号专属模型,从不进入共享目录。
- **校验**:与上游解码器一致,整份目录要么全部接受要么全部拒绝;任一模型同时缺少
  `model_messages.instructions_template` 与 `base_instructions` 即拒绝整份目录。
  指令模板按字面使用(上游已删除 personality 变量替换),模板缺失时才回退到 legacy
  `base_instructions`。
- **并发**:先完整解析,再在写锁内替换 `Arc` 快照;请求准备只取读锁拿画像。

同步只由运维显式触发(`crates/llm-access/src/model_catalog_sync.rs`),没有后台定时器,
请求路径也不再顺带写注册表:

- **接口**:`GET /admin/llm-gateway/model-catalog` 返回当前目录(模型、来源
  `bundled`/`upstream`)与最近一次同步信息(账号、client_version、ETag、时间);
  `POST /admin/llm-gateway/model-catalog/sync[?account_name=]` 立即同步并返回
  `fetched_models`/`added`/`updated` 及同步后的目录。控制台入口:Codex →「模型目录」。
- **请求头**:与 Codex CLI 拉 `/models` 一致——`client_version` 查询参数、`version`、
  `originator`、`User-Agent: codex_cli_rs/<ver>`、Bearer 与 `chatgpt-account-id`
  (FedRAMP 账号带 `x-openai-fedramp`)。版本取运行时配置的 `codex_client_version`。
  上游已删除 `x-codex-installation-id`,不再发送。
- **账号**:未指定时沿用公开目录的选择逻辑(剩余额度最多的 active 账号);单次超时 30 秒。
- **持久化**:合并结果写入 `llm_upstream_model_catalogs`(migration `0111`,每个 provider 一行)。
  顺序是先装入注册表再落库;落库失败时返回错误并注明「已在本节点生效但未持久化」。
- **启动**:每个节点启动时从该表恢复同步目录;存量目录解析失败会让启动失败,而不是静默回退。
- **多节点**:同步只立即作用于处理该请求的节点,其它节点在下次启动时加载持久化目录。

`/v1/models` 仍按请求账号与上游目录取交集,只是不再写共享注册表。

Kiro 用同样的设计:`GET/POST /admin/kiro-gateway/model-catalog[/sync]` 调用
`List-Available-Models`(IDE 控制面请求头),未指定账号时按名称依次尝试最多 3 个启用账号。
上游模型若已被某个内置 id 映射覆盖则不重复注册;其余作为 `upstream` 内置模型按原 id
精确路由(避免 `map_model` 的前缀匹配把 `claude-sonnet-4.7` 映射成 4.5),也可作为自定义
别名的目标。控制台入口:Kiro →「模型目录」页顶部。控制面被隔离(只配置了 Runtime 上游)时拒绝同步。

没有实现上游的 `X-Models-Etag` 触发式刷新:该 ETag 按账号变化,在多账号网关上会导致刷新风暴。

价格不随目录自动出现:新模型的默认价格仍需 migration(本轮 `0110` 为 Sol / Luna 补齐),
或由运营在控制台价格页配置;价格页「检查缺价模型」会列出目录里未定价的 Codex 模型。

## 11. `0.159.1` 协议对齐（2026-09-30）

| 范围 | 最终行为 | 验证入口 |
|---|---|---|
| 模型与版本 | 更新到上述源码快照；包含 GPT-6.1 Sol，继续排除专用 Daybreak 条目；migration 0115 更新已知旧默认版本，保留运营方其它版本值 | `models.rs`、`numeric_reasoning.rs` |
| 数值 reasoning | HTTP Responses、Chat Completions、WebSocket 保留 JSON u64；拒绝负数、浮点数、布尔值；Key force 仍优先 | `numeric_reasoning.rs` |
| WS 中断 | 接受当前连接活动 response 的 `response.interrupt`；不新增 RPM/生成计费；`interrupted` 为正常终止，保留用量，允许继续生成 | `provider/tests/protocol_alignment.rs` |
| 错误语义 | `invalid_prompt` 单独分类，不封禁会话或提交策略违规复核；`flex_unavailable` 保留 503，不自动重试或进入模型后备链 | `tests/key_fallback.rs`、`protocol_alignment.rs` |
| Retry-After | HTTP 503 同账号重试从收到响应头时计算剩余等待，接受秒数与 HTTP-date；有效但已过期的建议是零等待；SSE 错误不继承成功握手的等待头 | `protocol_alignment.rs` |
| 限额元数据 | `limit_window_minutes` 按上游 u16 边界解析并进入诊断；原始错误体保留 | `protocol_alignment.rs` |
| Cookies | 相同解析后代理配置的 HTTP/WS 共用基础设施 Cookie；仅允许 ChatGPT HTTPS/WSS 与已知 Cookie 名，代理凭据参与隔离 | `chatgpt_cookies.rs` |
| 文件与图片编辑 | `images[].file_id` 与 inline image 二选一；上传创建、完成、Responses 与图片编辑绑定同一 key、账号及上游身份；共享 Postgres 存储支持服务重启和独立图片服务 | `protocol_alignment.rs`、`protocol_alignment_tests.rs` |
| 文件端点 | ChatGPT 上传创建/完成走 `/backend-api/files`；图片编辑仍走 `/backend-api/codex/images/edits`；自定义 `/v1` 上游保持其标准文件路径 | `numeric_reasoning.rs` |
| GPT-6.1 Sol 计费 | migration 0115 添加标准价格，保留运营覆盖；计费桶覆盖 fast、flex 和超过 272K 的长上下文倍率 | `store/usage.rs`、`protocol_alignment_tests.rs` |

GPT-6.1 Sol 的价格依据 [官方模型页](https://developers.openai.com/api/docs/models/gpt-6.1-sol)：
每百万 tokens 输入 $2、缓存读取 $0.10、缓存写入 $2.50、输出 $10。

迁移和上线边界：

- 先运行数据库迁移，再更新 API 和独立图片服务；文件所有权是两者共享的新表。
- 新上传会在返回上传 URL 前保存所有权。旧上传没有可靠的账号归属记录，需要通过同一
  gateway key 重新上传；不能根据客户端提供的 `file_id` 猜测或跨账号试探。
- 文件所有者必须仍在 key 授权路由中。账号被禁用、移出路由或更换身份时明确拒绝，
  不把文件引用转给其它账号。不同账号的文件不能混合在同一次请求中。
- 文件引用覆盖消息内容和结构化工具输出；引用请求停止跨服务后备，显式跨服务图在入口
  拒绝这类请求。OAuth 刷新后的实际账号身份也必须与所有者一致。
- 持久化目录仍以显式上游同步结果为准。发布后使用模型目录同步接口刷新账号实际能力，
  并检查新版本、目录来源及 GPT-6.1 Sol 的账号可用性；代码升级不代替线上目录同步。
- API、图片服务、usage worker 仍独立发布；本轮分别涉及协议处理、图片文件引用和计费桶，
  上线时三者都应更新到匹配版本。本次源码修改没有执行生产部署或模型目录写入。

上游 app-server/TUI、沙箱、MCP OAuth 与本地审批 UI 不属于本网关线协议。
Guardian、Reserve、Responses Lite 前缀及通用工具/事件透传继续使用既有实现。

本轮验证：

- 独立本地 Postgres 下 `cargo test --workspace --locked --jobs 8`：3,420 项通过，
  3 项已有的可选测试保持 ignored（两项 Valkey 集成、一项手动分配基准）。
- 临时 schema-only Neon 分支：文件所有权跨连接持久化、key 隔离、冲突拒绝、级联清理、
  新模型价格、旧默认版本迁移与自定义版本保留，两项集成测试通过。
- `cargo clippy --workspace --all-targets --locked --jobs 8 -- -D warnings`、逐文件
  rustfmt、`git diff --check`。本地审查覆盖账号身份、跨服务转发、流式错误和迁移边界。
- HTTP/WS 和图片端到端验证使用本地模拟上游；尚未通过生产账号验证真实上游调用。


## 12. 2026-10-09 请求协议修复

### 请求历史和身份

原生 Responses 输入由客户端维护。工具可见性、developer 更新、工具调用 namespace 和
reasoning 文本都是可重放历史，网关不能根据相邻位置猜测用途再覆盖它们。
兼容入口生成的基础指令与显式旧式 `instructions` 使用 developer 输入项；旧 compact
端点保留自身的顶层 instructions 格式。

| 审计项 | 当前处理 |
|---|---|
| F01–F02：fork 的 session/cache 分离 | `session-id` 可与 metadata.session_id 不同。普通根 fork 的继承缓存与父 session 使用同一账号、Key 范围的别名；metadata 保留 fork 自身身份。子代理和 Guardian 仍按根 session 路由。 |
| F03–F04：增量工具和 WS delta | Lite 接受历史中多个、后置的 `additional_tools`，保留顺序、developer 更新及已有 item ID；不补空工具目录。混合顶层工具和历史工具目录仍拒绝，避免猜测可见性。 |
| F05：基础指令位置 | 普通 HTTP/WS 不再发送旧式顶层 instructions。原生 input 中的基础指令原样保留；旧式入口的受管基础指令转为输入消息。 |
| F06：持久化 effort | 仅在模型支持且启用 Lite 时保留 `configuration_update`；Key 的 force/cap 策略仍适用于有效配置更新。 |
| F07–F08：历史字段 | 保留原生 function/custom call 的 namespace 与 reasoning.content。已识别的跨提供商损坏加密历史继续走定向恢复。 |
| F09：图片处理范围 | 只处理消息 content、工具返回 output 内的媒体项；工具 schema、参数和遥测中的示例 JSON 不作为图片请求。 |
| F14：上下文上限 | 删除整份 JSON 字符数除四的硬拒绝。请求字节上限仍生效；上下文是否超限由上游实际 tokenizer 判断，错误继续按 context 类返回。 |

强制非 Lite 或跨提供商转换不能无损表示多次工具可见性变化，仍显式拒绝此类历史；
不会把多个历史目录合并成一个全局目录。

### 握手和错误时序

Responses WebSocket 先按握手中的 session/thread 完成账号准入、身份投影与上游连接，
再向客户端返回 101。上游响应的 turn state、reasoning-included、model 等头可在真实
握手中返回；上游 426 在升级前转交，允许官方客户端立即改走 HTTP。账号认证或可重试
连接失败可在 101 前按原有预算切换账号。101 后固定账号和会话，所有推理帧仍需通过
内容审核及 RPM 准入。仅在首帧正文中携带身份的第三方客户端收到 426，须使用 HTTP
或在握手中提供身份。上传文件必须属于该会话已选账号；需要按首帧 file_id 重新选账号时使用 HTTP。路由 hint 中的付费档位与正文使用同一账号策略。

流中错误的 `response.error.headers`、`error.headers`、顶层 headers 中的 Retry-After
现在参与重试。HTTP 200 的握手 Retry-After 不被误用作后来流错误的等待时间。
重建 Responses 错误事件仅输出允许的 retry-after，按剩余等待时间计算，不转发任意
错误 headers。原生 WS 错误帧继续原样转发。

Responses HTTP/WS 不再附加直接的 `x-codex-installation-id`；installation 仍保留在
官方 turn metadata 中。WS 不再发送额外 `conversation_id`。其他辅助端点的头不受影响。

### Ultrafast 与版本迁移

Ultrafast 使用独立 service tier：ForceOff 移除该付费档位，Passthrough/ForceOn 保留
显式 ultrafast，避免降为 priority。Key token 倍率为 6，账号成本与 journal 汇总保留
ultrafast/long_context_ultrafast 档位。6 倍依据 API token 价格，不混用订阅额度消耗的
8 倍规则。参考 [模型价格](https://developers.openai.com/api/docs/models/gpt-6.1-sol) 与
[Ultrafast 指南](https://developers.openai.com/api/docs/guides/ultrafast-mode)。

迁移 0120 只将已知旧默认 `0.159.1` 升至 `0.162.0`，保留运营方其他固定版本。
新 journal 档位要求 reader 同步支持：发布时应先升级 usage worker，再升级 API；
本次源码修改不包含生产发布。

### 验证入口

- `llm-access-codex/tests/upstream_wire_fidelity.rs`：固定上游格式的历史、delta、fork、媒体、配置和倍率回归。
- `provider/tests/codex_alignment.rs` 与 WebSocket 集成测试：真实本地 HTTP/WS、账号切换、容量、续接和握手错误。
- Postgres protocol migration、account pricing、journal V2 roundtrip：隔离数据库迁移与账务边界。

本轮本地验证（2026-10-09）：

- `cargo test --workspace --offline --locked --jobs 4`：3487 通过、0 失败、4 个已有 ignored。Postgres 使用临时本地实例，包含迁移 0120 的真实执行；3 个 Redis/Valkey 集成测试与 1 个手动分配基准未执行。
- `cargo clippy --workspace --all-targets --offline --locked --jobs 4 -- -D warnings`：通过。Cargo 仍报告依赖 `redis 1.6.0` 的既有 future-incompatibility 提示；本次没有调整该依赖。
- 重放原审计的 35 个 HTTP/WS 请求转换样例并逐项断言：fork 的 header/cache 关系、增量 developer 文本、历史字段、schema 与 ultrafast 均符合修复后的约定。保留 5 个非 Lite 历史工具变化拒绝，以及 1 个既无历史也无前缀的空 warmup 拒绝；这不是 35 次线上推理。
- 真实本地 HTTP/WS 集成覆盖 101 响应头、升级前 426、握手账号失败切换、后续帧身份固定、内容审核与 RPM。未部署或向生产上游发送验证请求。

固定上游：[client.rs](https://github.com/openai/codex/blob/2351d9e1b608e6f9d9a3699b71d7eb39ee41cfa4/codex-rs/core/src/client.rs)、
[Responses 类型](https://github.com/openai/codex/blob/2351d9e1b608e6f9d9a3699b71d7eb39ee41cfa4/codex-rs/codex-api/src/common.rs)、
[历史类型](https://github.com/openai/codex/blob/2351d9e1b608e6f9d9a3699b71d7eb39ee41cfa4/codex-rs/protocol/src/models.rs)。

## 13. ID 生命周期与还原边界（2026-10-09）

继续对照 Codex `2351d9e1b6` 后修复三项边界：

- 显式 ID 的 UUID 映射改为持久化台账（迁移 121）。LRU/TTL 只决定热缓存命中；新增映射先落库再发送。旧缓存及已准入 thread 别名在恢复屏障内导入；缓存淘汰、停机或并发冷启动不再让同一个 turn/context-window 变号。
- `max_root_sessions=0` 只关闭打包，仍记录绑定和响应归属。WebSocket 首帧与后续帧都拒绝不属于当前账号和线程的 `previous_response_id`。
- 响应 ID 还原改为协议路径白名单，不递归修改 JSON Schema、工具内容或普通业务 JSON。原生 item/call/response ID 保留原值。

验证入口：`provider/tests/codex_identity_ledger.rs`（冷热缓存、恢复、落库失败、本地 HTTP）、`provider/tests/codex_alignment.rs`（关闭打包时的真实 WS 续接与非法引用）、`postgres/tests/session_capacity_tests.rs`（隔离数据库并发与重连）、`account_session_identity.rs`（metadata 与业务 JSON 边界）。账号隔离、每账号 installation 和显式配置的会话打包策略继续保留。

大请求的 ID 投影继续在受限 CPU 工作线程执行；台账 I/O 单独异步等待，不持有缓存锁或 CPU 工作许可。

最终本地验证：`cargo test --workspace --offline --locked --jobs 4` 共 3,492 项通过、0 失败，4 项原有忽略用例（3 项需要 Valkey、1 项手动基准）；Postgres 使用隔离实例，新增并发/重连用例实际通过。`cargo clippy --workspace --all-targets --offline --locked --jobs 4 -- -D warnings` 通过。
