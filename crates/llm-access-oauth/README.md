# llm-access-oauth

这个本地工具为 Cursor 和 Grok Build 提供 OAuth 管理页面。Kiro 账号由 Kiro 控制台管理。
请先按[仓库开发指引](../../docs/development.md)配置 Rust 工具链和构建目录。

```bash
cargo build --release --locked -p llm-access-oauth
"$CARGO_TARGET_DIR/release/llm-access-oauth"
```

在本机打开启动时显示的地址。页面默认监听 `127.0.0.1:19194`。
启动链接仅供当前操作人使用，重启后需要使用本次的地址。

| 参数 | 用途 | 默认值 |
| --- | --- | --- |
| `--bind` | 本机监听地址 | `127.0.0.1:19194` |
| `--cursor-admin-url` | Cursor 和 Grok Build 管理服务 | `http://127.0.0.1:19183` |
| `--console-url` | 账号详情控制台 | `http://127.0.0.1:19191` |
| `--public-origin` | 反向代理对外提供的 HTTPS 源 | 未设置 |

服务也会读取 `LLM_OAUTH_CURSOR_ADMIN_URL` 和 `LLM_ACCESS_ADMIN_TOKEN`。
管理凭据由服务进程持有。不要将启动链接、令牌或真实账号数据写入日志和测试样例。

## 验证

```bash
cargo test --locked -p llm-access-oauth
cargo clippy --locked -p llm-access-oauth --all-targets --no-deps -- -D warnings
node --test crates/llm-access-oauth/tests/inventory.test.mjs
```

数据库集成测试只允许使用隔离的 `TEST_POSTGRES_URL`。完整链路由工作区 CI 验证。
