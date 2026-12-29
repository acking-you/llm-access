# Kiro operator console

Run `llm-access console` and open the printed address, normally
<http://127.0.0.1:19191/console>. Pass `--port 0` for an available port.
The single Rust executable contains the HTML, scripts, styles, fonts and icons.
It runs from any working directory without Node, pnpm, Vite or a web directory.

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
| Shared reviewer, Thinking Guard and policy rejection targets | `/console/system/runtime` |
| Key switches, accounts, routing groups and models | `/console/kiro/keys`, `/console/kiro/accounts`, `/console/kiro/groups`, `/console/kiro/models` |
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

The current view counts a usable Claude listing separately from listings
that require consent or have only cooling models. A complete nonempty catalog
without Claude establishes absence for 180 seconds. Empty or expired results
remain unconfirmed. Switch to the latest record to see older observations.
Catalog evidence and last physical sends are local to this gateway process.
The 24-hour activity count also includes durable usage rollups. Rollups have
no HTTP status. The detail view checks matching physical sends in the six most
recent Usage records returned for that account. A later fallback can have
its own HTTP result.

Automatic refresh only reads the private snapshot. Manual verification
checks missing and expired catalogs in the current selection through each
account's configured route. It consumes RPM and concurrency without invoking
a model. Disabled, depleted and unhealthy accounts and unknown balances are
skipped. A positive balance at or below the reserve can be checked, but the
reserve still blocks inference. The normal suspension policy remains active.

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
