# Codex `x-codex-turn-state` 机制与三方处理对照

> 历史分析：本文记录引入票据池前的实现与当时的实验。当前 llm-access 已实现账号票据池；
> 自迁移 112 起，后台采集和每个 Key 的注入与准入默认关闭，升级时现有开关也关闭一次。
> 当前行为见 [Turn-state 票据选择与后台采样](codex-turn-state-scheduling.md)。


对照三份源码:

| 来源 | 路径 | 语言 | 角色 |
|---|---|---|---|
| 官方客户端 | `~/rust_pro/codex` @ `78245b47af` | Rust | 定义契约 |
| ccodex-sleep-state | `~/rust_pro/ccodex-sleep-state` @ `b18fabf` | Go | 逆向 + 主动维护 |
| 本仓 llm-access | `deps/llm-access` | Rust | 多账号网关,防跨账号泄漏 |

## 1. 官方定义:按轮次的粘性路由令牌

`x-codex-turn-state` 是一个**完全不透明**的 sticky-routing token。整个 codex 源码树里没有
任何一处解析它的内容——只有 `String` clone、`HeaderValue::from_str` 和 map 插入。
唯一的语义说明在 `codex-rs/core/src/client.rs:2227`:

> `x-codex-turn-state`: sticky routing token captured earlier in the turn.

### 存储:turn 级 `OnceLock`

`codex-rs/core/src/client.rs:298`

```rust
turn_state: Arc<OnceLock<String>>,
```

挂在 **turn 级**的 `ModelClientSession` 上。`OnceLock` 意味着**首值胜出**:上游后续再返回
新值会被静默丢弃。`core/tests/suite/compact_remote.rs:1560` 专门断言了这点
(*"later response headers do not replace the first value in the OnceLock"*)。

三个采集点,都写同一个锁:

- HTTP/SSE 响应头 — `codex-api/src/sse/responses.rs:64-71`
- WS 握手响应头 — `codex-api/src/endpoint/responses_websocket.rs:526-533`
  (官方 core 始终传 `None`,此路径对 core 而言是死代码)
- WS 流内事件 — `responses_websocket.rs:747-751`,仅当事件 `type` 严格等于
  `response.metadata` 时从其 JSON `headers` 字段取值

### 回传:两种传输,WS 刻意不走握手头

- **HTTP**:请求头 `x-codex-turn-state`(`core/src/client.rs:2228-2246`)
- **WS**:`response.create.client_metadata["x-codex-turn-state"]`(`client.rs:1911-1913`)

上游 commit `640d61b121` 解释了为什么 WS 不用握手头:

> Turn state is scoped to one logical turn, but the WebSocket path currently exchanges it
> through upgrade headers, which are scoped to the physical connection. A connection may be
> reused across turns, so its handshake cannot represent the turn lifecycle reliably.

### 作用域与生命周期

**per-turn,轮内每个请求都重放**。不是 per-session,也不是 per-request。
`core/tests/suite/turn_state.rs:60-66` 验证:轮内请求 0 无头,请求 1 带 `ts-1`,
下一轮首个请求又回到 `None`。

| 事件 | 是否重置 |
|---|---|
| 新 turn | 是(新建 `ModelClientSession`) |
| 认证归属变更 | 是,显式清空(`client.rs:1539-1543`) |
| 切换模型 / effort / service_tier | **否**,继续重放同一 token(`step_settings.rs:877`) |
| 上游返回新 token | **否**,首值胜出 |
| WS 连接跨轮复用 | 连接复用但 token 不跟随,下一轮从零开始(`turn_state.rs:135`) |
| HTTP fallback | 否,只清 WS 缓存 |

契约在 `client.rs:276-296` 写得很重:

> Create a fresh `ModelClientSession` for each Codex turn. Reusing it across turns would replay
> the previous turn's sticky-routing token into the next turn, which **violates the
> client/server contract and can cause routing bugs**.

### 无法从源码确证的部分

token 实际编码了什么、服务端按什么路由——服务端不在该仓库内,「sticky routing」是整个
代码树唯一的语义线索。客户端「首值胜出」是**客户端自己的选择**并被写成契约,
没有服务端代码可以证实服务端也这样要求。

一处潜在不一致:HTTP 侧读真实响应头,WS 侧要求事件 `type` 严格等于 `response.metadata`,
而同一文件别处(`responses_websocket.rs:732`)把 `codex.response.metadata` 当作 metadata
事件种类——带前缀的拼法不会产出 turn state。上游是否两种都发,从该仓库看不出来。

## 2. ccodex-sleep-state:逆向信封 + 主动维护状态机

这是三方中唯一对 turn-state 做**专门维护**的实现。它的核心假设是:turn-state 与上游路由
质量相关,因此可以主动「采集」到一个形状合格的 token,并把出口固定在它身上。

### 2.1 逆向出的信封结构

`internal/turnstate/token.go`

```go
raw, err := base64.RawURLEncoding.Strict().DecodeString(core)
if err != nil || len(raw) < 73 || raw[0] != 0x80 || (len(raw)-57)%16 != 0 {
    return t, errors.New("unrecognized state envelope")
}
issued := binary.BigEndian.Uint64(raw[1:9])
if issued < 1577836800 || issued >= 4102444800 {
    return t, errors.New("state timestamp out of range")
}
```

推断出的布局:

| 偏移 | 含义 |
|---|---|
| `raw[0]` | 固定 `0x80`,魔数/版本字节 |
| `raw[1:9]` | 大端 u64 Unix 时间戳(签发时间),范围校验 2020–2100 |
| 57 字节 | 固定开销(1 + 8 + 48;48 很像 16 字节 IV + 32 字节 HMAC-SHA256) |
| 其余 | N × 16 字节,即 AES 块 |

`Blocks = (len(raw) - 57) / 16`,这就是所谓「块数」。

### 2.2 群里流传的 292 / 332 究竟是什么

它们就是 **10 块与 12 块 token 的 base64 长度**,经算术验证完全吻合:

| 账号类型 | blocks | raw 字节 | base64(RawURL,无填充)长度 |
|---|---|---|---|
| personal | 10 | 217 | **292** |
| team | 12 | 249 | **332** |

规则来源 `internal/gateway/account.go:23`:personal `Blocks: 10`,team `p.Blocks = 12`。

**该项目自己明确否认了一个流传的误解**(`docs/gpt-load-design.md:17`):
GPT-Load 的 `292–332` 是**模型输出的数字数量范围**,与 turn-state 长度毫无关系,
不能互为证据。

### 2.3 双槽状态机

`internal/turnstate/store.go`,一个 `active` + 一个 `ready` 预备槽:

```go
type Store struct {
	holdActive    bool
	policy        Policy
	active, ready Snapshot
	version       uint64
	strikes       int
	candidates    uint64
}
```

准入规则 `Policy.Accept`(`token.go`):

```go
return t.Value != "" && t.Blocks == p.Blocks &&
	!t.Issued.After(now.Add(30*time.Second)) &&
	now.Before(t.Issued.Add(p.TTL-30*time.Second))
```

即同时要求:块数匹配账号规则、签发时间不超前于当前 30 秒以上、且距 TTL 到期还剩 30 秒
以上安全边界。默认 `TTLSeconds: 3600`、`RefreshSeconds: 1200`(`settings.go:66`)。

晋升条件 `promote()`——`ready` 顶替 `active` 需满足指纹不同,且满足其一:

1. `active` 已不合格,或
2. `strikes >= 2`(连续两次观测到异常),或
3. 非 hold 模式下 `active` 即将在 `Refresh` 窗口内到期,且 `ready` 比它更新

并发设计在注释里写明:

> Store has one publisher. Response observations cannot mutate active state.
> Snapshot values are immutable; a request never rereads them halfway through.

`Snapshot` 带 `Version` 单调递增,配合 `RejectAndPromote` 的注释:

> RejectAndPromote changes only future admissions. In-flight snapshots remain
> immutable and a stale response cannot invalidate a newer active state.

这解决了一个真实竞态:一个慢响应回来时,active 可能已经换代,旧响应不得作废新状态。

### 2.4 两种维护模式

`Engine.Run`(`internal/gateway/engine.go:161`)是一个 **30 秒 ticker**:

```go
if (e.onDemand.Load() && !s.state.Status(now).Usable) ||
   (!e.onDemand.Load() && (s.state.NeedsRefresh(now) || !s.state.Status(now).Ready)) {
	e.refresh(ctx, s, false)
}
```

| 模式 | 配置值 | 行为 |
|---|---|---|
| 按需固定 | `on_demand` | `HoldActive(true)`,只在 active 不可用时才采集,探测最少 |
| 提前备好 | `standby` | 额外保证 `ready` 槽有货,并在 `Refresh` 窗口内提前轮换 |

`HoldActive` 会抑制 `promote()` 里那条「即将到期就换」的分支,即固定使用当前 token 直到
它真的不可用。旧配置未写该字段时保留 `standby`(`settings.go:72`)。

后台选取会话时先 pin 住(`backgroundWork`),注释说明了原因:

> Without this pin an idle-boundary request could remove the session (and its credential limit)
> between selection and refresh, leaving a probe attached to a stale guard.

### 2.5 采集(probe)请求长什么样

`engine.go:357`。采集**不是特殊探针,而是一次真实的最小生成请求**:

```go
body := map[string]any{
    "model": model, "instructions": "Reply with OK.",
    "input":  []any{map[string]any{"type": "message", "role": "user",
        "content": []any{map[string]any{"type": "input_text", "text": "Reply with OK."}}}},
    "stream": true, "store": false, "parallel_tool_calls": true,
    "include": []string{"reasoning.encrypted_content"},
}
// POST {upstream}/responses
```

源码注释点明两个刻意选择:

> Match the Codex Responses envelope used by the source gateway. Do not force a lower
> reasoning effort than the upstream default for collection.

即信封必须与真实客户端一致(否则上游可能签发不同的 state),且**不降低 reasoning effort**
——采集请求必须长得像真实请求。

**它使用客户端自己的凭据。** `s.headers` 是建会话时按白名单从真实请求抄下来的
(`engine.go:133`):

```go
[]string{"Authorization", "ChatGPT-Account-Id", "User-Agent", "Version", "Originator", "OpenAI-Beta"}
```

所以采集等于「以你的身份替你先发一条 `Reply with OK.`」——**会消耗你的额度**,这是该方案
的固有成本。

采集**不带任何会话链**:`"store": false`,无 `previous_response_id`、无 `prompt_cache_key`。
注释:*"A probe has no prior state and no conversation/session chain."*

重定向被显式拒绝:`CheckRedirect` 返回 `http.ErrUseLastResponse`。

#### 验收顺序:先读完流,再判断响应头

`engine.go:387-406` 的顺序很讲究:

```go
token, parseErr := turnstate.Parse(resp.Header.Get(turnstate.Header))
// Read the bounded stream before classifying the state header: a failed
// response may omit state entirely, and must not trigger exit rotation.
data, readErr := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
...
if resp.Header.Get(turnstate.Header) == "" { return ..., errProbeMissingState }
if parseErr != nil { return ..., errProbeInvalidState }
```

失败分类颗粒度细,这正是面板能指出「卡在哪一步」的来源:

| 分类 | 含义 |
|---|---|
| `errProbeTransport` | 网络/代理不通 |
| `errProbeUpstream` | 非 200(带 `Retry-After` 解析) |
| `errProbeIncomplete` | 流未正常结束,或超过 1 MiB 上限 |
| `errProbeMissingState` | 响应正常但**没有** state 响应头 |
| `errProbeInvalidState` | 有响应头但信封解不开 |
| `shape_mismatch` | 解出来了,但块数不符账号规则 |
| `state_time_rejected` | 形状对,但时间窗口不合(超前或近到期) |

SSE 分类逻辑刻意对齐官方实现,注释给了确切出处:

> These stable codes follow the official Codex SSE classifier, not response prose:
> openai/codex rust-v0.154.0 codex-rs/codex-api/src/sse/responses.rs.

### 2.6 探测调度与出口轮换

`refresh()`(`engine.go:205`)的保护措施相当细:

- **单飞**:`s.probing` 是一个 chan,并发调用者等待而非重复探测
- **冷却**:`CooldownSeconds: 180`,`defer` 里无条件延长 `nextProbe`
- **全局并发闸**:`e.probeSlot` 信号量
- **epoch 校验**:`injectionEpoch` 变化则丢弃本轮结果,防止配置已改仍写入旧状态
- **轮换游标**:`s.cursor` 逐个出口轮询,上限 `MaxProbes: 6`
- **账号级停止优先**:401/403/429 立即 `return`,注释写明
  *"Preserve upstream account limits rather than converting them to a generic 'no state' error"*
- **不赌下一个出口**:流内错误事件同样立即结束本轮
  *"A completed error event is an upstream decision, not a reason to gamble on another exit."*

探测成功后 `Offer(token, route, now)` 把 token 与**出口索引**一起存入。

### 2.7 注入(inject)逻辑:状态与出口绑定

`internal/gateway/handler.go`

```go
snapshot, usable := s.state.Acquire(time.Now())
if inject && !usable {
	e.refresh(r.Context(), s, true)          // 首次请求触发引导采集
	snapshot, usable = s.state.Acquire(time.Now())
}
...
if (inject || compact) && usable {
	route = snapshot.Route                    // 出口跟随 state
}
...
pr.Out.Header.Set(turnstate.Header, snapshot.Token.Value)
```

**关键点:出口跟随 token**。粘性路由要生效,必须让重放 token 的请求从当初取得它的同一个
出口发出——这正是整个工具的设计核心。

#### 注入门槛

```go
inject := generation && !compact && !e.disabled.Load()
```

三个条件缺一不可。注释说明了为什么排除压缩:

> Compaction has its own upstream protocol. Do not require a synthetic generation probe or
> apply response-state shape rules to its result.

即压缩请求**既不触发采集,也不对其响应做形状校验**;但若已有合格 state,压缩仍会沿用对应
出口(`(inject || compact) && usable` 那一行)。

#### 客户端自带的 state 会被覆盖

注入时直接 `Set`(而非 `Add`),覆盖客户端可能自带的值;同时删掉 `Originator`、`Version`
再按会话统一设置。测试 `gateway_test.go:95` 专门塞入 `untrusted-client-state` 验证它被换掉。

这在多层代理下是必要的:客户端自己也可能持有上一轮的 token,不能让它污染本工具维护的状态。

#### 首次请求触发引导采集

`inject && !usable` 时调 `refresh(ctx, s, true)`(`bootstrap=true`)。bootstrap 模式下
采集到**第一个**合格 state 就返回,不追求预备槽(`engine.go:344`:
`if bootstrap || e.onDemand.Load() || successes >= 2 || ...Ready`)。

同时把会话标记 `s.activated = true`,此后后台 ticker 才会把它纳入维护范围
(`backgroundWork` 里要求 `s.activated`)。**即没有真实请求过的会话不会被后台探测**,
呼应 `Run` 的注释:*"Run does no work until a real Codex request supplies credentials."*

#### 无可用 state 时的兜底

由 `StateFallback` 决定:

| 策略 | 行为 |
|---|---|
| `passthrough` | 不注入,原样转发一次,响应标记 `X-Sleep-State-Mode: fallback-passthrough` |
| `strict`(转发内核空策略默认) | 503 `state_unavailable` + `Retry-After` |

`passthrough` 的注释强调了一次性语义:

> The user's generation has not been sent yet. Forward it once without injection; never replay
> it after an upstream response or account limit.

### 2.8 响应观测与不重放原则

```go
if inject && resp.StatusCode >= 200 && resp.StatusCode < 300 &&
   s.state.Observe(resp.Header.Get(turnstate.Header), snapshot, time.Now()) {
	// Never replay a generation request: it may already have run upstream.
	resp.Body.Close()
	s.state.RejectAndPromote(snapshot, time.Now())
	return errShape
}
```

`Observe` 返回「可疑」时累加 `strikes`,两次即触发晋升。注意它**拦正文但不重放**——
错误文案明确写了「本次可能已计费,不自动重放」。这是正确的取舍:生成请求可能已在上游执行。

### 2.9 该项目自身的克制

`token.go` 第一行:

> Package turnstate treats encrypted state as opaque. **Shape is a heuristic, never a signature
> check or a measurement of model quality.**

README 亦写明「不是百分百有效」、不增加额度、本轮**没采到合格 292**。`relay` 模式完全不跑
state 机制,并主动剥离官方身份头与 turn-state(`docs/architecture.md:100`)。

## 3. 本仓 llm-access:不透明的归属凭证

我们既不解析也不采集,只解决一个多账号网关特有的问题:**防止 turn-state 跨账号泄漏**。

`crates/llm-access/src/provider/codex_capacity.rs:548`

> Sticky routing belongs to the account that first accepted a token.
> Remember ownership across requests: Codex retains its first token for the whole turn, so
> checking only the immediate failover is insufficient.

做法是对 `sha256(owner_len || owner || token)` 记住首个接受该 token 的账号身份:

```rust
let observed_owner =
    owners.get_or_insert(key, || previous_identity.unwrap_or_else(|| identity.to_string()));
observed_owner != identity
```

身份不符时,`codex_capacity_routing.rs:462-472` 把 token 从**两处**剥掉——请求头与
`client_metadata`,置位 `strip_account_bound_turn_state`,并记入
`codex_identity_projection` 诊断。

正常路径下 header 原样透传(`codex_auth.rs:561-563`)。`docs/codex-session-capacity.md:116`
说明该归属表是**进程内**的,不跨多个独立 API 进程协调。

## 4. 不同账号的 turn-state 能复用吗?

**不能。三份源码在这一点上完全一致,且各自都做了强制隔离。**

### ccodex:按凭据哈希分区,每个分区独立状态机

`engine.go:95-98`

```go
sum := sha256.Sum256([]byte(auth + "\x00" + h.Get("ChatGPT-Account-Id")))
credentialKey := hex.EncodeToString(sum[:])
key := credentialKey + "\x00" + model
```

每个 `session` 持有**独立的 `turnstate.Store`**(`engine.go:147`),所以隔离粒度是:

```
(Authorization + ChatGPT-Account-Id) × model
```

换账号、换 token、甚至同账号换模型,都落到另一个 Store,state 不共享。
测试 `TestModelsKeepIndependentStateAndProbeTheirOwnModel` 锁定该行为。

注意一个相关设计:凭据级的限流记录(`e.limits`)**按 credentialKey 而非 session 保存**,
且被拒绝的凭据不会被清理:

> Discard idle, unrestricted credential bookkeeping; a rejected credential stays remembered so
> changing models cannot reset an upstream rejection.

即换模型不能绕过上游对该账号的 401/403/429 停止。

### 官方客户端:换认证归属即清空

`core/src/client.rs:1539-1543`

```rust
if owner_changed {
    self.turn_state = Arc::new(OnceLock::new());
}
```

字段注释给了明确理由:

> An auth ownership change clears it so the new owner gets fresh routing state.

### 本仓:防止 failover 把 token 带到另一个账号

多账号网关会主动做账号 failover,因此要防的是「A 账号取得的 token 被重放到 B 账号」。
`codex_capacity.rs:548`:

> Sticky routing belongs to the account that first accepted a token. Remember ownership across
> requests: **Codex retains its first token for the whole turn, so checking only the immediate
> failover is insufficient.**

`sha256(owner_len || owner || token)` 记住首个接受该 token 的账号身份,不符即从请求头与
`client_metadata` **两处**剥离。

### 为什么从机制上必然不能复用

三方一致不是巧合,可以从信封结构推出来:

token 由服务端签发,且**绑定在签发时那条认证身份上**。把 A 的 token 发给 B 的请求,
最好情况是上游忽略它(粘性路由白做),坏情况是被判定凭证不一致而报错,甚至被视为异常行为。

信封里那 48 字节固定开销(很像 16 字节 IV + 32 字节 HMAC-SHA256)意味着它是**加密且带
完整性校验**的:客户端既无法伪造也无法改写,只能原样重放。

再加上官方那条 per-turn 契约(*"must not send it between different turns ... violates the
client/server contract and can cause routing bugs"*)——**跨账号复用比跨轮复用更严重**:
跨轮只是过期,跨账号是身份错配。

### 一个实际推论:两层叠加时的相互作用

若在本仓网关前面跑 ccodex,会出现两层对「账号」理解不一致的情况:

- ccodex 按**它所见的凭据**(即发给我们网关的那把 Key)分区并维护 state
- 我们网关内部还会在多个真实 Codex 账号之间做 failover

当我们把请求转给了另一个 Codex 账号时,`foreign_turn_state` 会把 ccodex 注入的 token 剥掉。
**这是正确行为**(否则就是跨账号泄漏),但表现出来是「ccodex 的粘性路由在我们网关后面失效」。

要让它生效,需要我们侧对该会话保持账号亲和性——这正是
[`codex-session-capacity.md`](codex-session-capacity.md) 与
[`codex-identity-routing.md`](codex-identity-routing.md) 描述的会话亲和性机制在做的事。
两者目标一致时可以叠加,但 ccodex 无法单方面强制我们网关不换账号。

## 5. ccodex 运行时架构:会话、调度与常见误解

以下由实机运行验证(WSL、Codex CLI 0.155.0、`gpt-6-astra`),不只读源码。

### 5.1 没有 per-session 后台任务

`internal/gateway/engine.go` 里**没有任何 `go func`**。不存在「为每个会话创建后台任务」,
只有一个全局 ticker,**串行**处理:

```go
func (e *Engine) Run(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	for {
		case now := <-ticker.C:
			work := e.backgroundWork(now)   // 扫全部会话
			for _, s := range work {        // 逐个、串行
				if <需要刷新> { e.refresh(ctx, s, false) }
				release(s)
			}
	}
}
```

### 5.2 会话不是「被发现」的,是请求顺带建的

`borrow()` 在每个请求路径上做一次 map get-or-create:

```go
sum := sha256.Sum256([]byte(auth + "\x00" + h.Get("ChatGPT-Account-Id")))
key := credentialKey + "\x00" + model
if s := e.sessions[key]; s == nil { /* 建新的 */ }
```

没有任何主动发现机制。所谓「新会话」实际是**新的(凭据 × 模型)组合** —— 实践中最常见的
成因是 Codex 的 OAuth token 刷新,`auth.json` 一变 Authorization 就变,哈希随之改变。

实测:一晚之内出现 3 个会话,对应 token 刷新两次。

### 5.3 采集有两条路径,其中一条是同步阻塞的

| 路径 | 触发 | 上下文 | 阻塞请求? |
|---|---|---|---|
| A bootstrap | 生成请求发现无可用 state | `r.Context()` | **是** |
| B 后台 | 30s ticker 判定需刷新 | 服务 ctx | 否 |

路径 A 挂在**该 HTTP 请求的生命周期**上:

```go
if inject && !usable {
	e.refresh(r.Context(), s, true)   // 同步,在请求处理线程内
	snapshot, usable = s.state.Acquire(time.Now())
}
```

含义:票过期后的第一个生成请求会**承担采集延迟**(上限 `ProbeSeconds: 20`),
且客户端断开会取消采集。这是某些请求异常慢的一个真实来源。

### 5.4 后台维护的三个前提

```go
} else if !idle && available && s.activated {
```

| 条件 | 含义 |
|---|---|
| `!idle` | 最近 `idleLifetime = 30min` 内用过 |
| `available` | `busy == 0 && probing == nil` |
| `activated` | **曾被真实生成请求激活过** |

`activated` 只在 `inject` 分支置位,所以**只拉过 `/models` 的会话永远不会被后台探测**,
其 `last_probe` 停留在 Go 零值 `0001-01-01T00:00:00Z`。

会话生命周期:创建(任意请求)→ 激活(首个生成请求)→ 被维护 → 空闲 30 分钟后从 map 删除。
上限 24 个会话 / 8 个凭据。

### 5.5 诊断信息的读法

`status` 输出中每个会话的 `phase` 与 `diagnostic`:

| phase | 含义 |
|---|---|
| `ready` | 有可用 state,正在注入 |
| `waiting_for_state` | 无 state 且当前没有探测在跑 |

`diagnostic` 为空时,`diagnosticMessage()` 走 `default` 分支返回
「尚无采集结果。收到该模型请求后才会开始有限探测。」——这表示**从未探测过**
(而非探测失败),配合 `last_probe` 是否为零值即可确认。

判断某次请求是否注入,看日志 `request_finished` 的 `state_version`:非 0 即已注入,
0 表示无票(`passthrough` 兜底或该分区从未采到)。

### 5.6 转发是流式的

`handler.go` 的反向代理设置 `FlushInterval: -1`,即 Go 语义下的「每次写入立即 flush」。
实测穿过该代理的一次长回复:**484 个 SSE chunk 在 4.61 秒内逐块递增到达**,
非一次性吐出。

唯一会整体缓冲的是 `bridgeCompactResponse`(`compact.go:62`,`io.ReadAll`),
仅在「远程压缩 + 官方上游」时生效,因为需要检查压缩响应是否正常结束。
普通生成请求(`compaction=False`)不走该路径。

因此「长时间无输出后突然全部出现」通常不是传输阻塞,而是模型推理阶段本身很长
(尤其 `model_reasoning_effort = xhigh` 且 `reasoning summaries = none` 时推理期无可见输出)。

### 5.7 实机诊断:时钟偏差导致合格 state 被拒(已修复)

现场症状:面板/日志反复出现

> state 已过期或时间异常;请检查本机时间,等待冷却后重新采集。

而该次采集的**块数完全合格**(`state_blocks: 10, expected_blocks: 10`)。

#### 根因

`Accept()` 原实现把上游签发的 `Issued` 与**本机时钟**比较,容差仅 30 秒:

```go
!t.Issued.After(now.Add(30*time.Second))   // 条件A:拒绝「未来」token
now.Before(t.Issued.Add(p.TTL-30*time.Second))  // 条件B:提前 30s 停用
```

实测本机时钟慢约 36–38 秒(三次采样 -37/-38/-37,RTT 1–2s;宿主与 WSL 时钟一致)。
于是刚签发的 token 在本机看来「来自 36 秒后的未来」,条件 A 判定 `36 <= 30` 为假 → 拒收。

**两个条件都报同一句文案**,且日志不含 `issued`,因此无法区分「过期」与「太新」——
这是该问题难以定位的直接原因。

#### 两个 30 秒的性质不同

| | 防的是 | 失败后果 |
|---|---|---|
| 条件 A(未来容差) | 本机慢 / 上游快 | **永久拒收,时钟不修永远采不到**(死锁) |
| 条件 B(到期保护) | token 使用途中过期 | 少用 30s 余量,**可自愈**(下次采集换新的) |

条件 A 的根本问题在于**参照系错了**:token 由上游签发,上游发出它即意味着有效;
本机时钟恰恰是这条链上最不可信的一环。而 HTTP 响应头里本就带着服务端时间,信息就在手边却未使用
(原实现全仓无任何时钟校正,`Issued` 的 5 处使用全部直接对比本机 `now`)。

#### 修复

引入 `turnstate.Clock`,从每个上游响应的 `Date` 头学习偏差:

```go
func (c *Clock) Observe(serverDate, local time.Time)  // 学习
func (c *Clock) Adjust(local time.Time) time.Time     // 本机时刻 → 上游时刻
```

- 两处喂数据:探测响应(`engine.go`)与实时响应(`handler.go`)
- Store 的 5 个入口全部 `s.clock.Adjust(now)`;**保留调用方传入的时刻**而非丢弃,
  以免破坏可测试性与按指定时刻判断的调用方
- 未来容差放宽到 **1 小时**,到期保护保留 30 秒;两者改为命名常量
  `futureTolerance` / `expiryGuard`
- 安全边界:`Date` 偏差超 24 小时则忽略,防止异常响应任意移动准入;
  `Parse` 原有 2020–2100 日历范围检查不变
- 日志新增 `state_issued`、`clock_skew_seconds`、`clock_skew_known`

修复位于个人分支 `acking-you/ccodex-sleep-state`,commit `78ffbbe`。

#### 修复效果(实测)

```
✅ 00:03:44 accepted blocks=10/10 skew=36s known=True issued=2026-09-19T16:04:20Z
```

该 token 的 `issued` 比本机时间超前约 36 秒,**修复前必然被拒**。
随后请求 `state_version` 由 `0` 变为 `1`,注入生效。

对照修复前的宿主日志:56 条请求**全部** `state_version: 0`,从未注入成功过。

#### 附带发现:块数是逐请求变化的

同一账号、同一模型、同一出口(`direct`)在约 40 分钟内的观测:

| 时间 | 块数 | 结果 |
|---|---|---|
| 23:23:45 | 10 | accepted |
| 23:57:03 | 11 | shape_mismatch |
| 00:00:15 | 11 | shape_mismatch |
| 00:01:04 | 11 | shape_mismatch |
| 00:03:44 | 10 | accepted |
| 00:04:12 | 11 | shape_mismatch |

6 次中 2 次为 10 块,命中率约 1/3,且 **28 秒内同一出口可给出不同块数**。

两点推论:

1. 块数**不是账号或时段的固有属性**,持续重试确实有意义,不必靠放宽规则「解决」。
2. 反过来,这也削弱了「10 块 = 正常、11 块 = 降智」的判据——一个逐请求随机的量,
   很难同时是稳定的质量指标。日志无法回答这个问题。

单出口是实践中最大的限制:`MaxProbes: 6` 但只有 `direct` 一条路时,每轮只能重试同一出口,
拿不到 ccodex 设计中「换出口碰运气」的收益。

## 6. 三方对照

| 维度 | 官方 codex | ccodex-sleep-state | 本仓 llm-access |
|---|---|---|---|
| 是否解析内容 | 否,完全不透明 | **是**,逆向信封(魔数/时间戳/块数) | 否,只做哈希归属 |
| 作用域 | per-turn | per(凭据 × 账号 × 模型)会话 | per 账号身份 |
| 首值胜出 | 是(`OnceLock`) | 否,双槽 + 版本化晋升 | 不适用 |
| 主动采集 | 否 | **是**,30s ticker + 探测轮换 | 否 |
| 与出口绑定 | 不适用 | **是**,`route = snapshot.Route` | 否 |
| 形状校验 | 无 | 块数必须匹配账号规则 | 无 |
| 失败处理 | 交由服务端 | strict 503 / passthrough 放行,绝不重放 | 剥离后正常转发 |
| 跨账号复用 | 换认证即清空 | 按凭据哈希分区,不共享 | 检测到异主即剥离 |
| 采集成本 | 无 | **消耗账号额度**(以客户端身份发 OK) | 无 |
| 时间判定基准 | 服务端自己 | 原为本机时钟(已修为上游 `Date`) | 不判定时间 |
| 后台任务模型 | 无 | 单个 30s ticker,串行,无 per-session goroutine | 无 |

## 7. 评价与风险

**ccodex 的工程质量确实过硬。** 双槽 + 版本化快照解决了慢响应作废新状态的竞态;单飞 + 冷却 +
epoch 校验防止探测风暴与配置竞态;账号级 401/403/429 优先于状态逻辑;「已发出的请求绝不重放」
这条贯彻得很彻底。这些都是真实踩过坑才会有的设计。

**但核心假设仍是推测性的。** 「形状合格 ⇒ 路由更好 ⇒ 不降智」这条链,codex 源码不提供任何
支持,该项目自己也明确不声称能消除降智、不对质量打分。信封读法在结构上自洽,但仍是黑盒推断:
**上游一旦更改信封格式,292/332 这些长度常量会立即全部失效**,而失效表现是「采不到合格
state」,在 strict 模式下等于全部请求 503。

对本仓的启示:我们当前「不解析、只防跨账号泄漏」的定位是稳妥的,不建议引入形状校验作为准入
条件。若未来需要可观测性,可以只做**诊断记录**(观测块数分布),明确不作为路由或质量判据。

实机验证进一步支持这个结论:块数在同一账号/模型/出口下逐请求变化(命中率约 1/3),
一个这样的量很难同时充当稳定的质量判据。把它作为**准入条件**会让机制在上游行为漂移时
直接失效——这正是 §5.7 记录的故障形态(当时叠加了时钟偏差,导致连合格票也收不下)。

同时也应记下这类实现的一个通用教训:**校验的参照系比校验本身更重要**。
原实现用本机时钟去判定上游签发的时间戳,校验逻辑本身没错,错在基准不可信;
而可用的权威时间(响应 `Date`)就在同一个响应里。诊断字段的缺失(不记 `issued`、不记 skew)
又把一个 5 分钟能定位的问题变成了需要翻日志比对的问题。
