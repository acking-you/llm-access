# Codex Turn State 采集与注入

管理入口：`/console/codex/turn-state`。状态 API：`GET /admin/llm-gateway/turn-state`，沿用管理鉴权。

后台采集由 `AdminRuntimeConfig.codex_turn_state.collection_enabled` 控制，默认开启；`refresh_mode` 默认 `standby`。每个 Codex Key 的 `codex_turn_state_enabled` 默认开启，决定是否从账号票据池获取并注入。关闭某个 Key 的注入不会关闭账号采集；关闭采集不会立即废弃已有有效票据。

Codex 请求首次使用账号时注册采集目标。API 现有 `refresh_scheduler` 的工作线程维护这些目标，不新建独立采集线程。账号闲置超过 `idle_lifetime_seconds` 后释放；未使用的账号不会产生探测开销。共享调度器的库存刷新周期影响新账号开始采集的时间，页面显示其最近扫描时间。原有 `LLM_ACCESS_BACKGROUND_STATUS_REFRESH_ENABLED` 和节点角色限制仍然适用。

## 账号边界与票据维护

同一账号下跨 Key、跨请求模型共用最多五张票据（包括当前使用的 active）；`collection_model` 仅决定后台探测使用的模型。账号身份、工作区路由及上游地址隔离票据，凭证更新后清除旧票据。HTTP 从请求头注入；WebSocket 从每次 `response.create.client_metadata` 注入。所有经过 Codex 派发的请求都受同一个 Key 开关控制，Guardian 与 compact 不豁免。Compact 同时识别独立 `/responses/compact` 路径和 Responses V2 的 `input[].type=compaction_trigger`，并识别 compaction 请求元数据。

`state` 出口策略复用采集票据的代理；也可选择账号原出口、固定代理或采集组的另一可用代理。WebSocket 第一次发送前按选定出口建立连接；长连接后续请求若新票据出口不同，passthrough 模式记录 `websocket_egress_mismatch` 并不注入，strict 模式拒绝该次请求。

完整成功的后台探测和正常业务响应都可补票。HTTP JSON、SSE 与 WebSocket 必须确认响应完成，再校验账号归属、出口、块数和有效期；只收到 HTTP 200、metadata、未完成响应、断流或失败响应不会入池。后台开关仅控制主动探测，关闭后正常业务仍可补票。

池内去重，空位优先补齐，满五张时仅接受有效期更长的票据，并优先替换最早到期的一张。Standby 模式补齐五张并提前更新临期票据；on-demand 模式只在没有可用票据时主动采集，业务回票仍受五张上限约束。正常业务响应可使已使用的异常票据失效，但不会因票据状态重放业务请求。旧请求的响应通过版本与指纹比对，不会删除更新的 active 票据。401/403 暂停相同凭证的采集，429 遵守 Retry-After 与冷却；采集同时受账号并发、RPM 和全局请求限制约束。

判定参数来自 ccodex：Personal 10 blocks，Team/Business 12 blocks，TTL 3600 秒、提前刷新 1200 秒、过期保护 30 秒，并根据上游 Date 校时。票据始终作为不透明内容；块数与 TTL 是本地判定规则，不是上游公开保证。其他采集预算、超时、闲置清理及出口策略均可在页面修改。

## 代理组

`AdminRuntimeConfig.proxy_groups` 中每组仅保存已有代理槽位 ID；连接地址、认证及节点覆盖继续由 llm-access 原代理池管理。在 Turn State 页面选择成员，再将组设为采集代理组。不选择组时沿用账号出口；显式指定的组停用或没有可用成员时暂停采集，不改走其他出口。被组或固定出口引用的代理槽位不能直接删除。

## 可观测与存储

页面显示每个账号的票据数量及五张上限、按到期顺序排列的票据指纹、版本、块数、剩余有效期、当前使用标记、来源（后台/业务）、采集出口、时钟偏移、采集/接受/注入数量、拒票次数、暂停原因、下轮时间；同时显示每个 Key 的命中、未命中、关闭注入次数，以及 compact 请求/注入次数；最近 200 条补票事件区分后台探测和业务回票，记录入池结果与被替换票据指纹及进程累计探测 token 和缺失 usage 次数。超时或上游未报告 token 时明确标记用量未知，不记作已确认零消耗。探测是实际上游请求，会消耗账号用量，不归到任意业务 Key 的账单。

每个业务 usage 的 `routing_diagnostics_json.codex_turn_state` 保存最终尝试的注入结果，`codex_turn_state_attempts` 保存各次尝试。字段包括账号、请求模型、请求类型、`is_compact`、`is_guardian`、实际注入布尔值、票据来源/指纹/版本/时间、采集出口和注入出口及未注入原因；Usage 列表显示 Compact 和注入结果标记；详情明确显示是否 Compact、是否注入。`codex_turn_state_collection` 记录该次业务回票是否入池、原因、票据指纹、替换对象和池内数量。采集事件另有结构化服务日志，含账号、模型、出口、HTTP 状态、耗时和 token。

票据、账号/Key 统计与最近补票事件仅在当前 API 进程内存中，重启后重新建立；历史业务注入记录沿现有 usage journal/analytics 管线持久化。完整票据不在状态 API、采集日志或新增 usage 诊断中输出，`x-codex-turn-state` HTTP 头按敏感字段脱敏。

配置与 Key 开关通过 PostgreSQL 迁移 0104 持久化，并贯通认证缓存、进程内路由副本和托管派发快照。
