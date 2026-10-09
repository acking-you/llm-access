# Codex API 的会话身份映射与账号路由

本文面向维护 Codex 网关、排查账号选择和缓存行为的开发者与运维人员。它解释一条请求从客户端身份进入网关，到选择账号、生成上游身份、记录响应归属的完整过程。

**核心关系：客户端拥有逻辑会话，网关决定承载账号，上游看到按账号与网关 Key 隔离后的身份。** 普通子代理共享根 session 和默认缓存 key，各自保留独立 thread；容量挂载会改变根归属，但不合并输入历史。

- 身份映射基线：`llm-access d02ec8608212fd03a2fc20f24e4938ccc0eee967`。2026-09-16 更新准入队列、流前置事件缓冲和一级会话打包，对照本地 `prism-codex 177b497`。
- UUID 生成规则对照：本地 Codex CLI `17a9df60e4`（2026-09-29）。2026-09-30 将网关新会话映射迁移为有界 UUIDv7 缓存。
- 2026-10-09 按 Codex `2351d9e1b6` 更新 fork 缓存路由与 WebSocket 握手顺序；迁移 121 将显式 ID 从缓存寿命中分离，并收窄响应还原路径。
- 本文描述当前源码；部署版本以 `/version` 和发布清单为准。默认值是源码默认值，账号可有运维覆盖。
- 本文讨论 `/v1/responses`、其 WebSocket、compact 和 Guardian 路径；Chat Completions / Messages 只在兼容身份派生部分涉及。鉴权、内容审核和用量计费仍独立执行。
- [离线阅读版](codex-identity-routing.html)：此前版本的静态快照；2026-10-09 的协议修订以本文为准。
- [会话容量配置手册](codex-session-capacity.md)：管理接口与运行配置的简明参考。

## 目录

1. [身份模型与不变量](#identity-model)
2. [请求的完整路径](#request-flow)
3. [客户端身份解析与兼容派生](#identity-intake)
4. [账号命名空间与缓存映射](#identity-projection)
5. [账号路由的分层计算](#route-selection)
6. [容量准入与子代理挂载](#session-admission)
7. [HTTP、WebSocket 与失败重试](#transport-retry)
8. [内部审核与响应身份恢复](#review-restore)
9. [状态生命周期与部署约束](#state-lifecycle)
10. [诊断方法与设计取舍](#operations)
11. [源码索引与验证边界](#source-index)

<a id="identity-model"></a>
## 1. 身份模型与不变量

### 1.1 三个不同的命名空间

| 层次 | 标识 | 所有者与用途 |
|---|---|---|
| 客户端逻辑层 | 原始 session、thread、parent、turn | 客户端会话树；网关用它们做逻辑关联、黏性和会话拒绝判断 |
| 网关账号层 | `rpm_identity`、Key ID、binding | 决定哪个账号承载请求、预留哪些容量、响应属于谁 |
| 上游协议层 | 映射后的 session、thread、cache key | 写入上游 HTTP 头、WebSocket 帧和 Responses metadata |

`rpm_identity` 优先取上游 `account_id`，缺失时使用本地账号名。它不同于用于展示的 `account_name`。两个本地别名若指向同一个上游身份，会共享 RPM 和会话容量状态；不同 Key 则拥有不同的逻辑身份映射。

本文采用固定符号：`A` 为上游账号身份，`K` 为网关内部 Key ID，`R` 为客户端根线程，`T` 为当前线程，`P` 为直接父线程，`H` 为已经映射的宿主根 ID。`K` 不是用户的原始 API 密钥字符串。

### 1.2 ID 的职责

| 字段 | 含义 | 本设计的处理 |
|---|---|---|
| metadata 中的 `session_id` | 整棵代理树的根会话 | 解析后按账号映射；挂载时可采用宿主根 |
| 请求头 `session-id` | Responses 缓存路由 | 普通根使用映射后的缓存 key；子代理/Guardian 使用最终根 session |
| `thread_id` / `thread-id` | 单个执行线程 | 独立映射，不因共享 session 而合并 |
| `parent_thread_id` | 直接父线程 | 使用与父线程相同的节点映射函数 |
| `forked_from_thread_id` | 历史从哪个线程分叉 | 保留其独立语义并映射；不等同于直接父线程 |
| `turn_id`、`parent_turn_id`、`root_turn_id` | 轮次及轮次归因 | 按节点命名空间映射 |
| `prompt_cache_key` | 缓存分组 | 默认跟随最终 session；显式独立分组使用缓存命名空间 |
| `response.id`、`previous_response_id` | 上游响应及续接引用 | 保留原值，另记账号与线程归属 |
| `parent_response_id` | Guardian 对来源响应的引用 | 保留协议引用，不拿来代替 session/thread |
| `installation_id` | 账号的安装身份 | 使用账号配置中的固定值，先于会话映射执行 |
| `x-codex-turn-state` | 上游不透明路由状态 | 不做 UUID 转换；发现属于其他账号时剔除 |

### 1.3 官方 Codex 的代理树

官方用 UUIDv7 创建新 thread。根 session 等于根 thread；普通子代理继承根 session，创建自己的 thread。恢复会话时恢复持久化身份，旧版子代理 rollout 的 session 兼容修正由 Codex 处理。

```mermaid
flowchart TB
  R["根代理 R<br/>session = R<br/>thread = R<br/>cache = R"]
  C["子代理 C<br/>session = R<br/>thread = C<br/>parent = R<br/>cache = R"]
  D["子代理 D<br/>session = R<br/>thread = D<br/>parent = R<br/>cache = R"]
  G["孙代理 G<br/>session = R<br/>thread = G<br/>parent = C<br/>cache = R"]
  R --> C
  R --> D
  C --> G
```

不变量是“共享根、独立线程、直接父引用一致”。Guardian 属于缓存分组例外：普通 Guardian 使用 `guardian:<来源线程>`；Guardian v2 分类器使用 `guardian-v2:<来源线程>`，即使审核线程重建，分组也不随审核线程改变。

<a id="request-flow"></a>
## 2. 请求的完整路径

账号尚未选出时，不能生成最终上游 ID：映射函数需要 `A`，容量准入还可能为请求指定 `H`。因此，逻辑身份解析与上游投影分为两个阶段。

```mermaid
flowchart TB
  C["客户端请求<br/>headers + body / WS frame"] --> I["解析逻辑身份<br/>R、T、P、缓存 key"]
  I --> F["必要时执行 CPA 兼容派生"]
  F --> S["装载 Key 允许的候选账号<br/>额度预排序"]
  S --> B["查询会话黏性、已有绑定<br/>或响应归属"]
  B --> A["正常准入；必要时尝试挂载<br/>检查健康、RPM、并发与节奏"]
  A --> L["原子预留会话租约<br/>得到最终 assignment"]
  L --> P["固定账号 installation<br/>投影 session / thread / cache"]
  P --> U["开始上游尝试<br/>提交 RPM 与根暴露记录"]
  U --> O["记录 response 归属<br/>恢复回显的客户端 ID"]
  O --> D["返回客户端并释放租约"]
  U -. "允许重试且尚未输出" .-> B
```

图中省略了独立的请求鉴权、审核、Key 配额和用量处理。会话准入成功只代表获得了本地发送资格，不代表上游推理成功。

HTTP 与 WebSocket 最终共用 `session_input`、`select_capacity_route` 和 `project_account_identity`。每次切换账号都从原始逻辑请求重新投影，不会在已经映射过的 UUID 上再套一层映射。

<a id="identity-intake"></a>
## 3. 客户端身份解析与兼容派生

### 3.1 当前请求优先于连接握手

网关先校验握手/HTTP 头，再把当前请求的 `client_metadata` 投影到临时解析视图，最后重新校验。HTTP 正文 metadata 提供当前身份；WebSocket 升级后固定 root/thread/parent，正文可以更新 turn 等每轮信息，但不能改换连接身份。正文内部相互矛盾的字段会被拒绝。

| 输入 | 解析规则 |
|---|---|
| `session-id` 与旧别名 `session_id` | 两者同时存在时必须一致 |
| `thread-id` 与旧别名 `thread_id` | 两者同时存在时必须一致 |
| `client_metadata["x-codex-turn-metadata"]` | JSON 字符串；当前帧的嵌套身份优先于旧握手 |
| `client_metadata.session_id` / `.thread_id` | 当前请求的平铺字段；与正文嵌套值冲突时拒绝 |
| `x-codex-parent-thread-id` | 独立解析父线程，供账号继承及映射使用 |
| 只有 thread、没有 session | 以显式 thread 作为可用的会话身份 |

显式 ID 去除首尾空白后必须非空、最多 256 字节且不含控制字符，不要求用户必须传 UUID。非法 JSON、无效字段类型及同层冲突返回 400。仅在 JSON 顶层随意增加 `session_id`，不等同于正式 `client_metadata.session_id`。

### 3.2 CPA 的派生优先级

CPA 是兼容缺少完整 Codex 身份的调用方的适配层。它可能生成缓存 key，也可能补齐会话身份；**已有 `resolved_session_id` 不会被它覆盖**，因此生成的缓存 key 与逻辑 session 可以不同。

| 次序 | 条件 | 行为 |
|---|---|---|
| 1 | 有有效 `prompt_cache_key` | 保留该 key；仅在尚无 session 时，将它补作 session |
| 2 | WebSocket 有执行会话且缺缓存 key | 按调用者和连接级执行 ID 查找 UUIDv7；重连会生成新的执行 ID |
| 3 | HTTP 兼容派生允许且能取出首轮用户内容 | 对调用者作用域、格式、指令摘要和首轮内容生成 SHA-256，查找有界缓存中的 UUIDv7 |
| 4 | 不能按内容派生 | Chat Completions 有调用者级兜底；其他格式可能保持无派生 key |

内容派生中的每段指令取前 50 个字符，用户部分取第一条用户输入的规范化内容；它不对不断增长的整段对话重新计算身份。这也意味着内容派生不能精确区分同一调用者发起的所有独立会话。

还有一个当前实现边界：CPA 的“显式身份阻止内容派生”检查没有覆盖所有 `client_metadata` 形式。只在正文 metadata 中传 session、同时省略缓存 key 的 HTTP 请求，仍可能得到内容派生缓存 key；显式 session 本身保留。WebSocket 省略缓存 key 时则优先采用连接级派生。接入方需要稳定的跨连接分组时，应明确提供 session、thread 和所需缓存 key，避免依赖这些不同的补齐分支。

### 3.3 原始身份与黏性键

普通请求使用原始 session 构建黏性键；当请求同时有直接父线程和当前 thread 时，使用当前 thread 构建自己的黏性键，并建立 thread 索引，方便后代查找父线程的账号。

```text
affinity_key = len(K) + ":" + K + 原始逻辑 ID
```

长度前缀防止简单拼接歧义，Key 作用域防止两个用户恰好传相同 session 时相互串用。黏性是账号选择偏好，不是权限，也不是把所有子线程的拒绝状态合并成一份。

<a id="identity-projection"></a>
## 4. 账号命名空间与缓存映射

### 4.1 有界 UUIDv7 映射

节点与缓存使用不同的域分隔字符串，对每段参数做长度前缀编码后计算 SHA-256。指纹仅作查找键；首次访问分配 UUIDv7，后续在保留期内复用：

```text
N(A, K, x) = ledger.resolve(SHA256(length_prefix(["account-node", A, K, x])))
C(A, K, q) = ledger.resolve(SHA256(length_prefix(["account-cache", A, K, q])))
hot cache miss -> ledger lookup / atomically insert UUID::now_v7()
ledger commit -> serialize canonical IDs -> upstream
```

同一账号、Key 和原始节点使用持久化台账 `llm_codex_identity_aliases` 中的唯一 UUID。新增映射必须在发送上游前落库；多个分配者并发提出不同 UUID 时，数据库返回同一既有值。请求内的候选值与台账不一致时，从原始请求按最终映射重新生成 headers、metadata、输入 turn 引用及回显还原表，避免混用两套 ID。数据库错误会在上游调用前中止请求。

共享 UUID 热缓存复用 `codex_session_affinity_max_entries`（默认 20,000，硬上限 65,536），按 LRU 淘汰；显式身份的热缓存空闲 TTL 默认 6 小时。淘汰、TTL 到期或将容量/TTL 设为 0，都只会使后续请求重新查询台账，不再改变显式 session、thread、turn、context-window 或缓存分组的映射。台账只保存作用域指纹和 UUID，不保存客户端原始 ID 或凭据，也不按路由缓存 TTL 清理。

CPA 内容派生身份仍使用默认 30 分钟的短期缓存。单次投影最多保留 4,096 个不同引用，超限返回 400。新别名使用 UUIDv7；已保留的历史 UUID 继续使用。installation 保持账号固定的 v4，已有 item/call/response ID 保持原值，生成的 Lite 前缀 ID 使用 v5；`window_id` 仍是 `<thread_id>:<window_number>`。

### 4.2 正常分配与挂载分配

| 场景 | 上游 session | 上游 thread | 上游 parent | 默认缓存 key |
|---|---|---|---|---|
| 新根线程 `R = T` | `N(A,K,R)` | `N(A,K,R)` | 无 | 最终 session |
| 原生子代理 `T` | 已知父/根 binding 的 session，否则 `N(A,K,R)` | `N(A,K,T)` | `N(A,K,P)` | 最终 session |
| 网关挂载的新独立线程 | 宿主 `H` | `N(A,K,T)` | `H` | `H` |
| 挂载线程的原生后代 | 继承父 binding 中的 `H` | 后代自己的节点映射 | 直接父线程映射 | `H` |

binding 查询先看直接父线程，再看客户端根线程，因此网关已经挂载过的父线程，其后代能继续继承宿主根，而不会重新变成原始独立根。

```mermaid
flowchart LR
  subgraph Client["客户端的两棵独立会话"]
    R["根 R"]
    T["新根 T"]
    G["T 的子代理 G"]
    T --> G
  end
  subgraph Wire["容量挂载后的上游关系"]
    H["宿主 H = N(A,K,R)"]
    MT["thread = N(A,K,T)<br/>session = H"]
    MG["thread = N(A,K,G)<br/>session = H"]
    H --> MT --> MG
  end
  R -. "正常映射" .-> H
  T -. "容量挂载" .-> MT
  G -. "继承父 binding" .-> MG
```

图中的连线只表示协议身份关系。网关不会把宿主的输入历史拼到新会话里，也不会为它虚构来源 turn 或 response。

### 4.3 缓存分组分支

投影读取当前请求的原始缓存 key `q` 和原始 session `R`：

```text
若 q != R 且为普通根线程： 上游缓存 key = N(A,K,q)
若 q != R 且为子代理/审核： 上游缓存 key = C(A,K,q)
否则：                    上游缓存 key = 最终分配的 session
```

这里的 `q` 已经经过前面的请求适配/CPA 阶段。不能把该分支误读为“客户端只要省略缓存 key，最终一定采用根 session”。

普通 Codex 的 `q = R`，所以父子共享映射后的根缓存。Guardian 的 `q = guardian:P`，所以审核线程虽可变化，`C(A,K,q)` 在同账号、同 Key 下仍稳定。普通根 fork 继承父缓存时走 N，因此与父会话共享别名，而 metadata 仍描述 fork 自身。账号切换后缓存命名空间会改变。

缓存 key 的稳定只建立分组关系。真实命中还依赖输入前缀、模型、缓存保留和服务端路由；本地映射测试不能证明实际命中率。OpenAI 公共 API 的[缓存文档](https://developers.openai.com/api/docs/guides/prompt-caching)可以解释这些概念，但不能据此假定 ChatGPT Codex 后端支持公共 API 的所有缓存参数。

### 4.4 投影覆盖范围

投影同步更新直接请求头、平铺 `client_metadata`、序列化 turn metadata。`x-client-request-id` 使用最终 thread。turn、context window、Guardian 来源线程等节点引用统一调用 `N`，输入项仅改写明确的 `internal_chat_message_metadata_passthrough.turn_id`。

形如 `<thread>:<数字代次>` 的 window ID 保留代次，替换为最终 thread 前缀；其他 window ID 使用节点映射。网关生成、尚未带 ID 的补充前缀项基于最终 **thread** 生成 ID；客户端已经持久化的 item ID 保留，不随重连或账号投影覆盖。

compact 保留其支持的映射缓存 key 和输入引用，正文不添加 `client_metadata`。完整 turn metadata 留在正文，兼容请求头采用精简 ASCII 形式，移除体积较大的工具命名空间信息。

<a id="route-selection"></a>
## 5. 账号路由的分层计算

### 5.1 候选范围与额度预排序

首先由 Key 的路由配置确定候选集。`fixed` 指向一个账号；`auto` 使用已配置的非空账号组或名单，缺省时使用可用账号集合。一个只包含单账号的组不会因为策略名叫 auto 就拥有跨账号故障切换能力。后续黏性、重试和挂载都在解析后的候选范围内。

API 热路径从进程内 dispatch replica 装载候选；备用存储路径可经过 Valkey/SQL。热路径会排除 inactive、routing error 和已知终止认证错误，并复用同一套额度排序函数。

额度分数首先比较类别，再比较数值，不能把两者混成单一权重：

| rank（降序） | 含义 |
|---|---|
| 3 | 有有效额度快照，瓶颈剩余量大于 0 |
| 2 | 缺少账号/对应 limit 快照，或没有有限的剩余量 |
| 1 | 有快照，瓶颈剩余量为 0 |
| 0 | 快照账号非 active，或存在 usage error |

```text
bottleneck = min(存在且有限的主/次窗口剩余百分比，各自裁剪到 0..100)
weighted_remaining = bottleneck × tier_weight
预排序 = rank 降序 → weighted_remaining 降序
       → last_usage_success_at 降序 → account_name 升序
```

有 model limit ID 时使用对应 bucket；否则使用账号概要。源码默认 `free / plus / pro5x / pro20x` 权重为 `1 / 10 / 50 / 200`，可以由运行配置改写，账号也可以指定额度档位。权重是排序因子，不是随机抽样概率。

### 5.2 黏性与已知绑定

在 HTTP 的逻辑账号偏好中，顺序为：直接父线程的账号 → 当前会话/线程账号 → 在当前没有绑定时继承的 fork 来源账号。若存在容量 binding，容量选择层优先使用该线程最近真实发起上游请求的账号。

WebSocket 的 `previous_response_id` 更强：通过“Key + 当前线程 + response ID”查到实际响应所属账号，并直接收窄候选集。这是续接约束，不能用普通黏性替代。

没有偏好且存在逻辑身份、候选不止一个时，启用新会话分散：先比较每个账号有效黏性条目数量（少者优先），同数量保留额度预排序。这个数量不是上游根会话数，不能拿它代替容量账本。

### 5.3 动态可用性与最终选择

```mermaid
flowchart TB
  S["Key 授权候选 + 额度预排序"] --> C{"是否为 WS 续接"}
  C -- "是" --> P["限制到 response 所属账号"]
  C -- "否" --> A["已有容量 binding / 父线程 / 当前黏性偏好"]
  P --> N["正常阶段：过滤本轮失败、认证错误、冷却、RPM、容量"]
  A --> N
  N --> F{"存在可尝试候选"}
  F -- "有" --> O["先尝试可用偏好账号<br/>再按会话数及原始顺序扫描"]
  O --> L["获取并发/节奏许可<br/>原子重查并预留 session"]
  L -- "预留竞争失败" --> N
  L -- "成功" --> W["生成最终 assignment"]
  F -- "无可用候选" --> E["返回容量或健康诊断错误"]
```

偏好账号须通过认证、冷却、模型限额、并发、节奏和 RPM 检查。临时无容量时使用有界 FIFO 队列：最多 64 个等待请求，自请求开始共享最多 20 秒等待预算；偏好账号仅因并发或短暂节奏受阻时，最多保留 2 秒亲和等待。健康失败直接绕行。预计冷却无法在剩余预算内结束时立即返回，取消请求释放队列位置与未发送预留。不同 Key 的可用账号范围分别参与排队。

例如 A、B 都是 rank 3，A 加权额度 4,000、B 为 3,000：

| 条件 | 结果 |
|---|---|
| 当前会话绑定 B，B 各项检查通过 | 优先 B |
| 全新会话无偏好，A 有 8 个黏性条目、B 有 2 个 | 先尝试 B |
| 无偏好且条目数量相同 | 先尝试 A |
| A RPM 满，B 正常 | A 被当前容量阶段排除，尝试 B |
| WS 续接响应属于 A，而 A 暂不可用 | 不能把该响应引用发送到 B |

<a id="session-admission"></a>
## 6. 容量准入与子代理挂载

### 6.1 容量计数的语义

源码默认每个上游账号身份的根池软目标为 5，活跃窗口 600 秒，每根最多接受 8 个活跃合成子会话。目标属于账号，宿主按 Key 隔离；没有同 Key 宿主时另开根。根池和子位置影响打包，不导致普通请求容量拒绝。迁移 96 删除旧 `max_new_children_per_window` 字段，其他自定义配置保留。

```text
active_roots = 窗口内最近开始过上游尝试的根
             ∪ 被普通活跃租约持有的根

roots_used = active_roots 的去重数量
```

原生子代理复用根，不增加根数量；挂载线程也复用宿主根。子线程开始上游尝试会刷新根的暴露时间。活跃请求与保持租约的 WebSocket 不会仅因时间窗口经过而被挤走。

同一 `rpm_identity` 的已知账号别名共享账本，采用更严格的启用策略：根/子数量取较小值、窗口取较大值、挂载开关取逻辑与。禁用策略与启用策略相交时保留启用策略；账号 RPM 取较小值。当前并发/发送节奏许可仍以本地账号名获取，不应把“别名共享容量”扩大成所有限制都采用完全相同的计数域。

`max_root_sessions = 0` 关闭新会话打包，仍建立身份 binding、持有 lease 并记录响应所有权。关闭打包不会跳过续接归属校验，也不会禁用账号 RPM、并发、鉴权或审核。

### 6.2 挂载的条件与宿主排序

默认 `fill_subagents_first=true`：新独立 `/v1/responses` 会话先寻找同 Key 根的空闲子位置，无可用宿主时才新开根；不会预先建立 5 个根。关闭该选项才先建立目标数量的根。请求必须没有既有 binding、`previous_response_id`、直接父线程或原生子代理标记。直接子位置满了或没有同 Key 宿主，决策为 `expanded_root`，新增根会话。网关只合成一层子线程；客户端原生后代保留其直接父关系。活跃原生后代会维持所属合成子会话的活跃位置。

宿主必须已经真实开始过上游尝试、属于同一个 `K`、仍在有效根集合中，且挂载子线程数量未满。选宿主的顺序是：

```text
活跃挂载子线程数升序 → 根内在途请求数升序 → 根创建时间升序 → 宿主根 ID 升序
```

挂载后写入 `thread_source=subagent`、`subagent_kind=thread_spawn` 和 `x-openai-subagent=collab_spawn`，清除虚构的 parent/root turn 和 fork 来源归因。用户自带 session 并不会免除这一步；已有 binding 和真实子代理则不允许在这个分支被重新指定父节点。

### 6.3 排队、预留与真实发送

```text
请求 → 按账号健康、并发、节奏与 RPM 选号（必要时进入有界队列）
     → 预留并发许可和 RPM → 在会话账本锁内选择或扩展根池
     → 本地准备成功 → 提交 RPM、记录根暴露 → 发往上游
     → 本地准备失败或取消 → 释放未发送的 RPM 和会话预留
```

已发送请求的根暴露记录保留。RPM 从真实发送时间计算滚动窗口，未发送预留不会因准备耗时而提前失效。已有会话保持映射；普通池满后扩根，仅未知续接和内部审核缓存边界仍可拒绝绑定。

### 6.4 根的渐进排空

新请求进入时检查根年龄：默认 7200 秒加 0–60 秒稳定抖动后可以排空。每账号跨 Key 串行维护；两次开始至少间隔 300 秒加抖动，已有活跃排空根时不再启动下一次。根池超过软目标且同 Key 的剩余根足以容纳活跃会话家族时，也可按同一节奏排空。

排空根不再接受新合成子线程；已有线程、原生后代和响应续接保持原身份，不搬迁、不额外调用模型。替代根由新流量按需建立。`accepting_roots` 与 `draining_roots` 区分接收中和排空中的根；排空进度、最近启动时间随快照保存。长期活跃的旧线程会延迟排空。

<a id="transport-retry"></a>
## 7. HTTP、WebSocket 与失败重试

### 7.1 传输与续接约束

| 路径 | 身份与连接行为 | 续接边界 |
|---|---|---|
| 原生 HTTP Responses | 每次请求按原始身份重新进入路由 | 当前契约拒绝 `previous_response_id`，调用方提供完整历史 |
| WebSocket Responses 握手 | 先按 header 身份准入并完成上游握手，再返回 101；缺少身份时返回 426 | 可重试握手失败只在 101 前切换候选；426 原样转交 |
| 已建立 WebSocket | 连接维持选定账号与线程，每帧单独预留 RPM | 引用的响应还必须属于当前准入线程 |
| WebSocket 重连续接 | 握手按会话绑定定位账号，首帧校验响应所有权 | 未知响应归属返回 409，包括关闭会话打包时；不能清除引用或在 101 后更换账号 |
| compact | 映射 session 请求头、缓存 key、输入节点引用 | 不往 compact 正文加入不支持的 metadata |

### 7.2 跨账号重试的重新投影

```mermaid
sequenceDiagram
  participant C as 客户端
  participant G as 网关
  participant A as 账号 A
  participant B as 账号 B
  C->>G: 原始 R / T / q + 完整历史
  G->>A: N(A,K,R) / N(A,K,T) / 映射 q
  A-->>G: 可重试错误，尚未对客户端输出
  G->>G: 从原始请求重建；识别 A 的不透明 turn state
  G->>B: N(B,K,R) / N(B,K,T) / 重新映射 q
  B-->>G: response.id = resp-B
  G->>G: 记录 resp-B 的账号与线程归属
  G-->>C: 恢复回显的 R / T / q，保留 resp-B
```

账号 A 与 B 的上游 ID 和缓存 key 不同。账号 A 的 `x-codex-turn-state` 不会被当作 ID 转换成 B 的 token；网关利用有界 LRU 记录 token 哈希的归属，剔除已识别为其他账号的状态。未知 token 的归属由已知前次账号或当前账号初始化，重启后这份记忆也会丢失。

HTTP/SSE 按 Prism 缓冲 `response.created`、`response.in_progress`、`response.metadata` 三类前置事件，最多 4 个事件或 512 KiB（线数据与编码结果合计）。取消原先 1 秒后自动提交的限制；前置事件后才出现的 502/503 或读取错误仍可故障切换。首个输出项或未知事件、事件/字节上限会结束预检并提交响应；503 有其他不同上游身份可用时优先切换，没有替代账号时保留受限的同账号重试。已经向客户端输出的响应不会自动重放。续接仍受响应归属限制，重试策略不能越过该约束。

<a id="review-restore"></a>
## 8. 内部审核与响应身份恢复

### 8.1 审核线程的身份与容量

网关自己的 structured review 使用来源根 session、独立 reviewer thread、来源父线程和 `guardian:<父线程>` 缓存分组。顺序审核复用 reviewer trunk；并发占用时生成临时 UUIDv7 reviewer，避免同时占用同一审核线程。失败 trunk 会失效，缓存分组仍按父线程稳定。

只有鉴权后建立的私有 typed review context 能选择 `internal_review` 容量类别。公共调用即使传 Guardian header、使用审核模型名，甚至使用同一 Key，也不会仅凭这些值取得该类别。

internal review 保留自己的 binding、响应所有权和 lease，但不消费普通根暴露、挂载子数量，也不会刷新/钉住普通根的窗口。它仍受 Key/账号并发、发送节奏、RPM 策略、冷却及来源 WebSocket 所持账号排除约束。

### 8.2 回显恢复的边界

映射时记录“字段名 + 上游值 → 原始客户端值”。JSON 响应、SSE 和 WebSocket 在返回前恢复有记录的协议 ID；先记录上游 response 所有权，再恢复客户端字段。还原仅访问 Responses 的顶层 `prompt_cache_key`、`client_metadata`、其中的 turn metadata 字符串、输入/输出项的 `internal_chat_message_metadata_passthrough.turn_id`，以及 output-item 事件的同类字段。响应 ID 本身、不透明检查点、JSON Schema、工具参数/结果和模型正文保持不变；同名业务字段即使值恰好等于映射 ID，也不会被递归修改。

恢复不负责合成原请求没有的字段。比如客户端根本未提供缓存 key，不能把“恢复回显”理解为返回时一定删除网关后来补齐的 key。排障应同时观察 Usage 中的原始/上游映射和客户端实际收到的字段。

<a id="state-lifecycle"></a>
## 9. 状态生命周期与部署约束

| 状态 | 默认/保留范围 | 重启后的行为 |
|---|---|---|
| `N`、`C` 显式映射台账 | 不可变，按账号、Key 和原始值的指纹索引；无路由 TTL | 热缓存未命中时查询原 UUID |
| Key、账号、容量策略 | 控制存储及 dispatch 配置副本 | 按配置重新装载 |
| 显式身份黏性 | 默认 6 小时、最多 20,000 条，运行时可改 | 进程内 LRU 清空 |
| CPA 内容派生黏性 | 默认 30 分钟，另有开关 | 清空；`CpaExecution` 不属于该短 TTL 类别 |
| UUIDv7 热缓存 | 默认 20,000 条、硬上限 65,536；显式热缓存 TTL 6 小时、内容派生 30 分钟 | 显式值由台账保证稳定；缓存快照仅作加速 |
| 普通 binding / 响应归属 | binding 闲置 24 小时；响应记录按观察时间保留 24 小时，活跃 lease 保留 binding | 从持久化快照恢复最终 wire 身份及响应归属 |
| 根暴露与新挂载记录 | 账本保留至 24 小时；活跃判定使用配置窗口 | 从快照恢复暴露、根创建时间、排空状态及间隔 |
| 内部 review binding | 闲置 1 小时；每账号最多 1,024 个，每 binding 最多 128 个响应 | 从快照恢复身份，进程租约归零 |
| 不透明 turn-state 归属 | 16,384 项 LRU，保存哈希 | 清空 |

**显式 UUID 别名与运行态快照分别持久化。** 迁移 121 新增 `llm_codex_identity_aliases`，首次分配在上游发送前提交，不依赖每 30 秒的快照周期。升级后的首次恢复会把旧身份缓存快照和已准入 thread 别名导入台账，已有绑定优先于旧缓存；已经从旧快照丢失的映射无法凭空恢复。

迁移 97/117 的快照继续保存绑定、响应归属、根生命周期和热缓存。首个 HTTP、fallback 或 WebSocket 请求等待恢复屏障，失败返回 `session_restore_failed`（500）。运行态快照仍每 30 秒保存，正常退出尝试最终刷新；异常退出可能丢失最近的响应归属或挂载关系。显式别名已落库，故不再随这类快照损失重新分配。

台账的唯一键协调并发别名分配；容量、RPM、绑定及响应归属仍是单进程运行态，不能视为集群全局配额。部署前先执行迁移 121。账号隔离和按策略合成子线程属于网关设计，仍与原生 Codex 的安装目录、会话树语义不同；关闭会话打包可避免新会话被挂载。

<a id="operations"></a>
## 10. 诊断方法与设计取舍

### 10.1 观测入口

管理控制台位于独立 React 应用。账号列表/编辑页的容量数据来自小型运行态接口 `POST /admin/llm-gateway/accounts/runtime`，带所需 `account_names`；可见时每 5 秒刷新。它读取同一份内存账本，包含实例 ID、运行时长、RPM、并发、根与子计数，不需要扫描历史 Usage。

| Usage 字段 | 用途 |
|---|---|
| `codex_session_source` | 原始 session 来源：header、metadata、cache key 或 CPA |
| `codex_affinity_hit` / `codex_parent_affinity_hit` | 是否命中逻辑账号偏好 |
| `codex_new_session_spread` | 是否进入按黏性条目数分散的新会话路径 |
| `codex_session_events` | 有界事件序列（最多 64 步），含 skip、准入、挂载、重试和映射 |
| `codex_session_capacity` | 最终 assignment、limits、session class、准入决定 |
| `codex_identity_projection` | 最终映射、前次账号、账号是否变化、turn state 是否剔除 |
| `codex_account_capacity` | 开始发送时的账号容量/RPM快照 |

```mermaid
flowchart LR
  U["Usage 请求结果"] --> R["候选范围与实际账号"]
  R --> E["session_events<br/>按时间看筛选和重试"]
  E --> I["identity_projection<br/>对照原始 / 上游 ID"]
  I --> S["账号 runtime<br/>核对当前实例和容量"]
```

身份摘要不依赖完整正文日志。需要对照实际 headers/body 时，再使用该请求已有的日志；普通成功请求仅在 Key 开启完整请求日志时保留完整正文。不要把真实 token、密钥或 turn-state 值粘贴进文档。

### 10.2 典型排障场景

| 现象 | 依次核对 | 判断与下一步 |
|---|---|---|
| 用户传 R，上游看到另一个 UUID | `session_source`、最终 account、projection 的 client/upstream 对 | 正常账号映射；按 A/K/R 的作用域查台账，勿只比较字符串是否原样透传 |
| 新会话突然共用另一根 session | `decision=subagent_fallback`、assignment、`expanded_root` 或宿主位置 | 核对容量和同 Key 宿主；这是挂载，不代表历史合并 |
| 相同 session 换了账号/cache | retry 事件、Key ID、rpm_identity、进程实例、绑定是否还在 | 区分故障切换、Key/账号身份变化和重启；不要仅凭 cache 改变判断随机 ID 问题 |
| 明明权重高却没被选 | preferred/binding、session spread、RPM/冷却/并发、容量 skip | 按分层顺序解释；高额度分数不会覆盖已有可用绑定 |
| WS 重连返回 409 | `session_continuation_unbound`、当前 Key/thread、response 归属、进程重启 | 恢复合法归属或让客户端发完整历史的新请求，不伪造/清空引用冒充成功续接 |
| 自带 session 仍返回本地 429 | 账号候选数、RPM、并发、队列与具体 rejection code | 检查组范围与配置；session 是标识，不是容量豁免 |
| ID 相同但缓存命中下降 | 最终 cache key、模型、输入前缀、cached token 用量 | 先定位实际缓存分组和前缀变化；映射一致不能单独证明上游缓存可用 |

没有稳定身份的请求正常路由，但不参与会话打包。`session_continuation_unbound` 为 409；`session_continuation_account_unavailable`、`review_sessions_full`、`codex_admission_timeout`、`codex_admission_queue_full` 和 RPM 拒绝走 429 与 `Retry-After`。所有可选模型路线过载为 503，保持协议对应错误体；普通根/子池满不再返回 429。

### 10.3 设计取舍

| 设计 | 获得的能力 | 成本与边界 |
|---|---|---|
| 按 A/K 持久 UUIDv7 台账和有界热缓存 | 同作用域显式 ID 稳定，不受热缓存淘汰影响，不同账号/Key 隔离 | 切账号会改变上游 ID 和缓存分组；不能直接沿用其他账号响应 |
| 父线程与已有 binding 优先 | 减少无必要的账号漂移，保持代理树关联 | 高权重账号不一定承接每次请求 |
| 根池软目标与一级挂载 | 默认优先填同 Key 直接子位置，满后扩根 | 已有身份不移动，原生父子关系保留 |
| 子位置用完就扩根 | 打包不阻止健康账号承接请求 | 目标是软值；RPM、并发与冷却仍限制准入 |
| 显式独立缓存命名空间 | Guardian/自定义缓存分组不占用额外根身份 | 缓存分组与 session 不再一一对应 |
| 内存租约与暴露账本 | 低开销原子准入、取消回滚和运行态观测 | 绑定按快照恢复，并发/RPM 仍为进程内限制 |
| 只恢复协议身份字段 | 客户端保持自己的逻辑 ID，模型内容不受替换影响 | 需要持续维护协议字段集合及传输覆盖 |

<a id="source-index"></a>
## 11. 源码索引与验证边界

下表按实现基线定位，链接指向本仓库源码；函数名便于后续代码移动时检索。

| 子系统 | 入口 |
|---|---|
| 当前请求身份优先级 | [`identity.rs`](../crates/llm-access-codex/src/request/identity.rs)，`resolve_codex_request_identity` |
| 显式 ID 校验 | [`session.rs`](../crates/llm-access-codex/src/request/session.rs)，`validate_codex_identity_headers` |
| CPA 派生 | [`cpa_identity.rs`](../crates/llm-access-codex/src/request/cpa_identity.rs)，`apply_cpa_request_identity_inner` |
| UUID、缓存及回显投影 | [`account_session_identity.rs`](../crates/llm-access-codex/src/request/account_session_identity.rs)，`apply_account_session_identity` / `restore_account_session_identity` |
| 热路径候选与额度排序 | [`local_dispatch_cache/read.rs`](../crates/llm-access-store/src/local_dispatch_cache/read.rs)，`resolve_codex`；[`postgres/codex_routing.rs`](../crates/llm-access-store/src/postgres/codex_routing.rs)，`sort_codex_routes_by_cached_quota` |
| Key 候选配置与备用解析 | [`postgres/routes.rs`](../crates/llm-access-store/src/postgres/routes.rs)，`resolve_route_account_names` |
| 逻辑黏性 | [`codex_session_affinity.rs`](../crates/llm-access/src/provider/codex_session_affinity.rs)，`request_id` / `lookup` |
| 偏好与动态许可 | [`route_selection.rs`](../crates/llm-access/src/provider/route_selection.rs)，`select_codex_route_with_account_permit` |
| 两阶段准入与最终投影 | [`codex_capacity_routing.rs`](../crates/llm-access/src/provider/codex_capacity_routing.rs)，`session_input` / `select_capacity_route` / `project_account_identity` |
| 绑定、挂载、lease、响应所有权 | [`codex_capacity.rs`](../crates/llm-access/src/provider/codex_capacity.rs)，`plan` / `reserve_with_identities` / `mark_sent` / `continuation_identity` |
| HTTP / WebSocket 实际发送 | [`codex_dispatch/dispatch.rs`](../crates/llm-access/src/provider/codex_dispatch/dispatch.rs)；[`codex_websocket.rs`](../crates/llm-access/src/provider/codex_websocket.rs) |
| 网关审核线程与缓存 | [`structured_review.rs`](../crates/llm-access/src/provider/structured_review.rs)；[`structured_review_session.rs`](../crates/llm-access/src/provider/structured_review_session.rs) |
| 控制台诊断 | [`codex-capacity.tsx`](../apps/llm-access-frontend/src/console/codex-capacity.tsx) |
| 默认容量 | [`codex_session_capacity.rs`](../crates/llm-access-core/src/store/codex_session_capacity.rs) |

上游对照入口：[根/子 session 初始化](https://github.com/openai/codex/blob/5c013177d85b72d61dc35e0634511c6d55af5cc5/codex-rs/core/src/session/session.rs#L785)、[普通缓存 key](https://github.com/openai/codex/blob/5c013177d85b72d61dc35e0634511c6d55af5cc5/codex-rs/core/src/client.rs#L497)、[Guardian v2 缓存](https://github.com/openai/codex/blob/5c013177d85b72d61dc35e0634511c6d55af5cc5/codex-rs/ext/guardian-v2/src/async_scorer/sampler.rs#L340)。

与本文直接相关的现有协议集成测试位于 [`provider/tests/codex_alignment.rs`](../crates/llm-access/src/provider/tests/codex_alignment.rs)，覆盖 HTTP/compact 身份一致、Guardian HTTP、WebSocket 父账号与缓存续接、跨账号重投影及 RPM 豁免的边界。2026-09-11 核查时，这 5 项 mock 上游测试全部通过；它们证明网关发出的字段和路由行为，不证明真实上游缓存命中率或额外会话配额。

Markdown 中的 7 张 Mermaid 图保留可编辑源文本。离线 HTML 阅读版包含同一份正文和预渲染 SVG，无外部脚本或字体依赖；场景图用于解释已核查的分支，不预测线上请求的实际选路结果。

## Usage 调度证据

Usage 列表提供排队、输出前失败、停止重试、根排空标记；本页汇总仅统计有记录的诊断，不把历史缺失信息视为未发生。详情有账号尝试时间线及会话生命周期信息：

- `codex_attempt_events`：按请求起点记录排队原因、队深、剩余预算、亲和等待、获得账号、SSE 前置事件序列、缓冲上限/耗时、换号和停止原因。停止原因区分不可重试、尝试耗尽、候选耗尽、下游已提交。
- `codex_session_events`：保留身份映射、挂载/扩根/复用；新增 `draining_root` 和触发原因。
- `codex_session_persistence`：请求开始时的恢复绑定数、最近成功快照时间及恢复/写入失败状态。

过程最多保留前 64 步，最终结果以 Usage 状态和错误为准；诊断不依赖完整 Body 日志。HTTP、SSE、WebSocket 仍各自遵守其续接和提交边界。
