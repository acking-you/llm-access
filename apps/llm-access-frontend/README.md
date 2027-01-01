# Kiro and Grok Build operator console

Run `llm-access console` and open the printed address, normally
<http://127.0.0.1:19191/console>. Pass `--port 0` for an available port.
The single Rust executable contains the HTML, scripts, styles, fonts and icons.
It runs from any working directory without Node, pnpm, Vite or a web directory.

## Grok Build accounts

Open `/console/grok/accounts` with the Cursor gateway and OAuth manager
reachable over private loopback. **新增登录** opens the existing OAuth
manager for Grok. Complete the browser or device flow there. Return to the
console, choose the matching pending login under **待绑定登录** and select
**加入账号池**. Assign a unique routing name, an RPM cap and optionally a
concurrency cap. Repeat for each identity. Check the routed key count before
sending traffic. Binding does not copy another account's key assignments.
The console never needs a pasted access token or refresh token.

- Edit a cap or pause routing on the account card. Writes are confirmed
  against both stored settings and the live gateway. If another operator
  changed the account, reopen the editor against the new version.
- **刷新列表** reads the gateway. **同步额度** fetches upstream metadata for
  one active account. It cannot spend a reset. Automatic resets retain their
  own policy. The period end and next scheduled checks are separate times.
- While this page is visible it samples in-memory activity every five
  seconds. A failed sample clears the live counters. The last successful
  allowance remains dated even when a later sync fails.
- With `CONSOLE_ORIGIN` pointing to a loopback build and Playwright available,
  run `node tests/grok-build.browser.mjs` here to exercise synthetic logins,
  policy edits, metering and error handling without a provider account.

## Credits and chat

- Open `/console/kiro/credits` to compare the latest stored Kiro balances with
  the selected Beijing day's [metered usage](../../docs/usage-request-records.md#kiro-credit-report).
  Reading the page never calls a model or refreshes upstream credentials.
  Reload the snapshot on demand. The day rolls over at midnight UTC+8.
- Open `/console/kiro/chat` to use an enabled Kiro key, including a configured
  reviewer. Review keys are flagged separately. The console sends only the
  selected ID, model and alternating text messages. The server resolves the
  secret and uses the regular Messages path with that key's admission, routing,
  limits and logging. Model choices use cached catalogs or the gateway
  registry. Sending a message uses real quota. An aborted or failed attempt can
  still incur usage.
- The page keeps up to 64 turns in memory. The serialized input limit is
  512 KiB. Changing a key or model starts an empty conversation. Failed and
  interrupted turns stay visible but are excluded from the next input.
  Each response links to its Usage ID when available.
- To check both pages against synthetic data, set `CONSOLE_ORIGIN` to a
  loopback console, provide Playwright and run
  `node tests/kiro-credits-chat.browser.mjs` from this directory. The fixture
  intercepts all APIs. It never sends an inference to a live gateway.

## Build the portable gateway

Run from the llm-access repository root with the pinned Rust toolchain, Node
24+ and the pnpm version in package.json. Follow the [Mac build
instructions](../../docs/development.md#build-budget) on the shared host.

```sh
(cd apps/llm-access-frontend && pnpm install --frozen-lockfile)
cargo build --release --locked -j 4 -p llm-access --bin llm-access --no-default-features --features console
./target/release/llm-access console
```

Copy just `target/release/llm-access` to another machine of the same platform.
This configuration leaves out DuckDB and the optional Cursor protocol. A
default build includes the console and the existing gateway integrations,
including the prebuilt DuckDB runtime. The console can be omitted from a
server build by explicitly selecting the desired non-console features.

## Process boundaries

The CLI serves the UI on IPv4 loopback and streams same-origin requests to
existing private services. It does not start a gateway, database, OAuth manager
or review worker. Use a private tunnel to reach remote listeners. Configure
HTTP(S) origins at launch, without URL credentials, path prefixes or queries.

| Service | Default local port | Environment variable |
|---|---:|---|
| Gateway health and version | 19182 | `LLM_ACCESS_TARGET` |
| Kiro, usage and policy administration | gateway port | `LLM_ACCESS_ADMIN_TARGET` |
| Grok Build accounts and browser grant | 19183 | `LLM_ACCESS_CURSOR_TARGET` |
| Review and moderation | 19190 | `AI_REVIEW_TARGET` |
| Host telemetry | 19092 | `LLM_ACCESS_MONITOR_TARGET` |

Enter an admin token in the connection dialog when needed. It stays in the
tab's session storage. The CLI sends it only on admin routes. OAuth opens its
existing isolated manager on port 19194. Keep all of these listeners private.

## Operator paths

| Task | URL |
|---|---|
| Kiro metrics, reviewer, cache and journal | `/console` |
| All Kiro accounts, login methods, Claude access and latest sends | `/console/kiro/claude-access` |
| Session evidence, human decisions, keywords and allowlist | `/console/policy/moderation` |
| Asynchronous jobs, model profiles, prompts and rollback | `/console/policy/ai-review` |
| Per-key inference graph, model preview and request links | `/console/policy/fallback` |
| Claude and GPT family mappings, destination defaults and local preview | `/console/policy/model-mappings` |
| Shared reviewer, Thinking Guard and policy rejection targets | `/console/system/runtime` |
| Key switches, accounts, routing groups and models | `/console/kiro/keys`, `/console/kiro/accounts`, `/console/kiro/groups`, `/console/kiro/models` |
| Grok Build logins, request caps, live RPM and period usage | `/console/grok/accounts` |
| Request and attempt history | `/console/usage` |

Review and inference have distinct chains. Applying a graph updates the draft.
Saving the route patches only that key's fallback field and loads the normalized
response. Saving a reusable service in the canvas writes that shared service
immediately. See the [routing contract](../../docs/fallback-routing-graph.md).
Historical usage and configured managed targets retain their original identities.

## Account dashboard

Select a login method, permission or operating state to narrow the account
table. Each square opens one account, including its model IDs and links to
Usage. The dashboard covers disabled accounts and accounts outside the review
pool. Active means enabled. Readiness also considers the credit floor,
concurrency, pacing, RPM and cooldowns. Individual keys may impose more limits.

**每日安全简报** shows new credential failures, authentication recoveries
and changes in Claude access for a Beijing date. The top action row always
filters the current inventory. The date selector controls the daily counts,
seven-day chart and event rows. Choose a category to see the previous and
current states, detection times and source. Select an account to inspect
its current snapshot. First observations without Claude, consent restrictions,
401 warnings and provider suspensions appear separately. The starting time
marks the first partial day. Days before collection have no statistics.
The view never reauthenticates an account or runs a scheduled check itself.

The default view shows the latest confirmed directory for each eligible
account. Switch to the last 24 hours to exclude older observations.
A complete, nonempty directory with no Claude entry establishes absence.
The first known observation remains after recovery. A historical batch shows
its observation interval in Beijing time. An individual model refusal, an
empty page, a timeout or a failed lookup cannot establish family-wide loss.

The dashboard reads a snapshot when opened, on operator request and once
after the midnight sweep while left open. Returning to a tab causes no
network refresh. **读取最新记录** only reads the private snapshot. **强制刷新**
visits the eligible accounts in the current filter. The detail drawer also
offers a single-account check. Recent observations are reused for 180
seconds, or 30 seconds for an empty list. Neither interval starts a timer
for upstream requests. Each lookup uses that account's configured route,
RPM limit and concurrency lease. No inference is performed. Accounts with
unknown or depleted balances, disabled accounts and unhealthy accounts are
skipped. The reserve floor continues to protect inference.

Directory history survives a restart. The latest on-wire send belongs to the
current process. Activity over 24 hours also includes durable usage rollups,
which lack HTTP status. The drawer links only to a matching physical send in
the six most recent Usage records returned for that account. A new send can
be visible before the journal is ingested. Use **重新核对** to match it again.

## Verification

In this directory run `pnpm typecheck`, `pnpm test` and `pnpm build` to verify
the UI. Vite dev and preview are available to frontend developers. Cargo uses a
fresh private build directory, independent of Vite preview.

Run `pnpm test:native` after building the executable. To check the UI with
Playwright, run `node tests/console.browser.mjs` with Playwright installed
or set `PLAYWRIGHT_MODULE` to its entry point. Optional environment variables
are `PLAYWRIGHT_EXECUTABLE` for a local browser, `SHOTS` for an existing
screenshot directory and `LLM_ACCESS_BIN` for the executable. Both native
checks use isolated ports, fake services and an empty executable search path.
