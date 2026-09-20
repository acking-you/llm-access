# llm-access-oauth

独立 Rust binary，内置 Web 界面，通过现有 llm-access 管理 API 管理 Codex、Cursor、Grok Build、Grok Bot OAuth。Kiro 不在管理范围内。程序不读取或改写已安装客户端的登录文件，也不需要数据库连接配置。

## 使用

先将同一版本的 **主 llm-access API 和独立 Cursor/Grok 服务**更新到包含 OAuth API 的版本，并由服务执行 Postgres migration 85（包含 migration 80 的 OAuth 注册表）。共享控制库中的现有 Codex、Cursor、Grok 账号会自动登记 OAuth UUID。只更新这个 binary 不会让旧网关自动获得新接口；界面会明确显示哪个服务需要更新。

```bash
export CARGO_TARGET_DIR=/mnt/wsl/data4tb/static-flow-data/cargo-target/llm-access
cargo build --release --locked -p llm-access-oauth --jobs 8
"$CARGO_TARGET_DIR/release/llm-access-oauth"
```

打开启动时输出的完整地址，默认 `127.0.0.1:19194`。首次打开将地址片段中的访问密钥换成 HttpOnly cookie，并从地址栏移除密钥；程序重启后需要重新打开新的启动地址。

默认通过 `127.0.0.1:19182` 连接主服务，`127.0.0.1:19183` 连接 Cursor/Grok 服务；账号详情链接指向 `127.0.0.1:19191` 控制台。可配置：

```bash
llm-access-oauth \
  --codex-admin-url https://main-admin.example.com \
  --cursor-admin-url https://cursor-admin.example.com \
  --console-url https://console.example.com
```

需要管理 API token 时设置 `LLM_ACCESS_ADMIN_TOKEN`，不要放在命令行或前端配置。两个管理 origin 也可通过 `LLM_OAUTH_CODEX_ADMIN_URL`、`LLM_OAUTH_CURSOR_ADMIN_URL` 设置。若两个网关使用不同管理 token，目前应通过既有受信任本地订阅连接。

binary 可在远程主机运行。管理页面通过 SSH 端口转发访问，或以 `--bind 0.0.0.0:19194 --public-origin https://oauth.example.com` 接入已配置的 HTTPS 反向代理。Antigravity 使用内置 Manager Google OAuth client；在管理页面点击登录后，Google 授权会直接回调 `/oauth-callback`，自动兑换、保存并导入账号，不需要复制 callback 或填写 client 配置。该内置 client 是 Google loopback desktop client，默认直登要求浏览器能访问 manager 的 `127.0.0.1`/`localhost`（远程机器请使用 SSH 端口转发）；公网 HTTPS 域名必须配置自己注册的 Web OAuth client，并覆盖对应的 client 与 redirect 环境变量。

从 llm-access 账号页面点击“打开 OAuth 管理”时，控制台使用现有管理权限取得一次性入口凭证，在新窗口自动建立 OAuth 管理会话。无需先打开终端中的启动地址，程序重启后也可以重新点击入口。入口凭证有效期 60 秒，绑定目标管理 origin，使用一次后失效；管理 token 和程序启动密钥不会写入控制台链接。此入口需要同时更新主 llm-access API、控制台和 OAuth binary。独立运行时仍可使用程序打印的完整启动地址。

## 登录协议

| 提供商 | 远程授权入口 | 完成方式 |
| --- | --- | --- |
| Codex | `auth.openai.com/codex/device` + 登录码 | 用户在网页输入设备码，程序轮询并交换凭据 |
| Grok Build 设备码 | `auth.x.ai/oauth2/device/code` 返回的链接 + 登录码 | RFC 8628 device grant；遵守 pending、slow_down、拒绝和过期结果 |
| Grok Build 授权码 | `auth.x.ai/oauth2/authorize` + PKCE | 浏览器授权后粘贴完整 localhost 回调 URL 或授权码；服务校验 state 并通过 `/oauth2/token` 交换，回调只接受一次 |
| Antigravity | Google OAuth Authorization Code | 管理页面打开 Google 授权，回调由 OAuth manager 自动接收、兑换并导入 Antigravity 路由账号 |
| Grok Bot | `cursor.com/loginDeepControl`，`redirectTarget=sand` | UUID + PKCE 配对，`/auth/poll` 轮询，保留 selectedTeamId；已关联 Grok 订阅仍使用 Cursor 登录 |
| Cursor Desktop | `cursor.com/loginDeepControl` 一次性链接 | UUID + PKCE 配对信息随链接传递，程序向 `/auth/poll` 轮询；当前客户端协议不提供独立短码 |

Cursor 的链接可以在其他设备上打开，界面会说明它与独立设备码的区别，不把 UUID 伪装成提供商要求输入的短码。Grok Build 可明确选择授权码或设备码模式；授权码模式无需远程主机监听浏览器所在机器的 localhost。Grok Bot 的官方登录是链接配对与轮询，并没有另一个独立的授权码兑换接口；页面不会将配对 UUID 冒充授权码。Grok 与 Cursor 的订阅关联须在提供商页面完成，本程序不执行账号合并。

登录窗口展示完整的只读链接和登录码，各自提供复制按钮，也可以直接打开提供商页面。可将链接复制到其他浏览器或设备登录；等待授权和保存期间持续显示加载状态，完成后保留登录成功提示，可直接查看新 OAuth。剪贴板不可用时会选中文本供手动复制。暂时的状态查询失败会自动重试，登录过期或失败则停止等待并明确提示。

Cursor/Grok 登录完成先保存为**未绑定**，不创建路由账号。Antigravity 登录完成后会自动创建 `antigravity-<OAuth UUID 前缀>` 路由账号并使用默认并发/RPM 限制，保存失败时窗口提供重试，使用同一登录 UUID 防止重复登记；待保存凭据仅保存在进程内存，取消、过期或进程退出会清除。登录有效期最多 15 分钟。

## 三种账号操作

1. **登出 OAuth**：清除受管凭据，保留 OAuth UUID；如已绑定账号，停用账号并保留分组、限额、代理和路由配置。Codex/Cursor/Grok Bot 同时请求上游撤销；Grok Build 当前只有本地凭据清除。界面分别显示上游确认、仅本地清除和撤销失败，不能保证已开始的上游请求被取消。
2. **登录新的 OAuth**：使用上表中的远程授权流程，产生独立的未绑定登录。
3. **替换账号 OAuth**：选择同提供商的未绑定登录，在一个事务中替换绑定账号的凭据。旧登录变为未绑定，可再次切换回来或单独登出。账号原有配置保留；因本程序登出而停用的原启用账号可恢复，原本手动停用的账号保持停用。

“刷新视图”和“读取最新额度”是信息读取入口。额度显示最近成功读取时间；上游失败时保留并标记旧结果。额度检查复用既有 Codex usage、Cursor/Grok account snapshot 与刷新代码，必要时轮换临近到期的 token。已绑定 OAuth 使用账号当前配置的代理，未绑定 OAuth 使用服务进程的默认提供商网络配置。

OAuth UUID 对应登录，账号名称对应 llm-access 稳定路由账号，两者分别显示。一份 OAuth 最多绑定一个账号。管理页面能跳转到账号详情；控制台账号详情会显示绑定 UUID 并跳回本程序。远程控制台可在构建时设置 `VITE_LLM_OAUTH_URL` 指向管理页面的公开 origin。

## 当前可用性

可用性与登录、绑定状态分别展示，支持按**可用、不可用、已停用、待确认**筛选。页面每 15 秒读取 llm-access 已更新的账号状态、凭据刷新错误和检测结果，显示同步时间及记录更新时间；隐藏页面或操作弹窗打开时暂停轮询。自动同步只执行管理 API 的 GET，不触发提供商检测、额度刷新或 OAuth 操作。

已绑定登录读取当前绑定账号，llm-access 标记 `unavailable`、停用账号或确认凭据失效时，页面同步对应状态。账号为 `active` 且无已记录错误时显示可用；暂时性刷新/检测失败显示待确认，恢复后随下一次读取更新。OAuth 检测保留不含敏感内容的错误类别：401 显示不可用，额度接口受限和连接失败显示待确认；后续网关检测可以更新这次观察，普通账号配置修改不覆盖检测结果。可用是 llm-access 当前记录的判断，不表示每个模型都仍有额度。未绑定登录使用 llm-access 保存的 OAuth 检测结果；没有结果时显示待确认。凭据缺失、已登出、无法刷新的过期凭据显示不可用。单个网关同步失败时，保留该网关上次加载的条目并标记待确认，其余网关照常更新；全部连接失败时保留全部条目，恢复后以当前完整列表为准。

## 持久化与一致性

管理 API `POST /admin/cursor-gateway/oauth/sessions/{id}/cursor-account` 可将未绑定的 Cursor、Grok Build 或 Grok Bot OAuth 直接创建为路由账号。请求使用普通账号设置（例如 `{"name":"grok-bot-example","request_max_concurrency":6,"request_rpm_limit":30,"proxy_mode":"inherit"}`），不接受 `auth_json` 或 `upstream_provider`，它们只从所选 OAuth 读取。创建和绑定在同一事务提交，保留原 OAuth ID，拒绝覆盖同名账号、重复绑定或过期凭据观察；成功后同步发布 Cursor 路由缓存。分组仍通过原账号分组接口配置。

- `llm_oauth_sessions` 保存 UUID、提供商、绑定、身份/额度观察、登出状态和时间。已绑定凭据仍只存于原账号 `auth_json`；只有未绑定凭据存于 OAuth 表。
- migration 85 允许 `grok_bot` 账号和 OAuth 提供商，并沿用原绑定/替换/归档约束。
- migration 80 为现有账号回填 UUID；账号新增/删除触发器维持登记，外部删除账号时先保存旧登录为未绑定。原有同名账号导入和手动凭据修改也在同一条 SQL 写入中归档旧登录、登记新 UUID；自动刷新维持原 UUID。
- 替换先锁账号，再按 UUID 排序锁 OAuth，并重新验证绑定，与原有导入/删除入口保持同一锁顺序。唯一约束保证一一绑定；刷新使用现有进程级锁和原始 auth JSON 比较交换，拒绝过期后台写入；Cursor 额度/身份快照同样带凭据条件。
- Codex 在事务提交后直接复用原有 token apply 更新内存路由，并清除新旧 principal 的身份缓存；即使后续数据库读取失败，也不保留旧凭据。
- Cursor/Grok 服务在 OAuth 变更后同步刷新本地路由。如果刷新失败，清除受影响账号的旧缓存凭据并返回明确错误，等待正常刷新恢复。
- 浏览器只接收身份、额度、绑定、凭据存在/到期信息；不提供 access token、refresh token 或管理 token 导出接口。
- 管理页面校验 Host、Origin、自定义请求头和会话 cookie，禁用缓存与跨站嵌入。管理服务客户端拒绝重定向，避免管理 token 被带到其他 origin。

新增提供商需要同时扩展共享 `OAuthProvider`、远程登录 adapter、服务端凭据/额度/登出 adapter、迁移约束与页面名称。不要仅增加下拉选项或默认为现有协议。

## 源码依据

- Codex checkout `8e4b7d31dede18adba90479cab2bbf75c258ad40`：`codex-rs/login/src/device_code_auth.rs`、`codex-rs/login/src/auth/revoke.rs`、`codex-rs/login/src/auth/manager.rs`。
- Grok Build checkout `72a61251fcffb464bcc687aeb5a998e5a98ec0c9`：`crates/codegen/xai-grok-shell/src/auth/device_code.rs`、`auth/config.rs`、`auth/flow.rs`。设备码 token 经直接 HTTPS 返回，身份只用作显示，与该源码的 `build_auth` 一致。
- Cursor Agent **2026.09.02-c22c1a3** 的内嵌 `cursor-config/dist/auth/login.js`：远程授权使用 `redirectTarget=cli`，完成页面不要求唤起已安装的 Desktop。
- Cursor Desktop **3.18.25**：`resources/app/out/vs/workbench/workbench.desktop.main.js`，SHA-256 `0742e3a8832ad1ccd22300756bfa16edc2d75f0a598e2cdfab0a987c1aef3679`。定位 `loginDeepControl`、`getPollingEndpoint`、`_performAccessTokenRefresh`、`/auth/logout`。新 Desktop 登录显式保存 `oauth_client: cursor_desktop`，按该包的 `/oauth/token` 契约轮换；旧 Agent 凭据继续使用既有 `/auth/refresh` 契约。

- Grok Bot **0.57.1** Electron bundle：`loginDeepControl` 的 `redirectTarget=sand`、selected team 配对。`/auth/poll` 从 1 秒逐步退避到 10 秒；404 表示待授权并清零连续错误计数，连续三次失败或设备策略拒绝结束登录。`/oauth/token` 使用 Cursor client id，刷新保留真正的 `refresh_token`。Host `d31e22f` 仍需独立的 box 推理续期凭据，浏览器 OAuth 不会返回该凭据；传输与模型目录依据见 `../llm-access-cursor/README.md`。

## 验证

```bash
# TEST_POSTGRES_URL 必须是隔离测试库，不能使用线上控制库。
export LD_LIBRARY_PATH="$CARGO_TARGET_DIR/debug/deps${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
TEST_POSTGRES_URL=postgresql://test@127.0.0.1:25480/oauth_test \
  cargo test --workspace --locked --jobs 8
cargo clippy --workspace --all-targets --locked --jobs 8 -- -D warnings
pnpm --dir apps/llm-access-frontend typecheck
pnpm --dir apps/llm-access-frontend build
node --test crates/llm-access-oauth/tests/inventory.test.mjs
```

测试覆盖四类提供商的远程授权传输及 Grok Build 授权码 PKCE/state、浏览器会话边界、真实 HTTP API 与隔离 Postgres 的绑定/替换/登出链路、并发替换、凭据轮换竞争、手动停用状态保留和凭据不进入浏览器响应。模拟提供商的传输测试不等于已完成真实账号的交互授权；线上登录和额度最终仍由提供商及目标服务的运行状态决定。

Antigravity 授权使用 provider-owned Google PKCE，成功保存会在同一数据库事务中创建 `llm_managed_accounts` 账号并绑定 OAuth。账号保存失败时保留未绑定 OAuth 和 `metadata.account_save.state=failed`；当前登录窗口可以重试，管理程序重启后也可从 OAuth 列表点击“创建账号”，无需再次授权。对应 API 为 `POST /admin/antigravity-gateway/oauth/sessions/{id}/managed-account`，凭据只从已保存 OAuth 读取。
