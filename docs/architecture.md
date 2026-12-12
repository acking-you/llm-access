# Architecture

This private workspace owns the gateways, provider adapters, persistence,
background processing and administration console. The public StaticFlow
repository owns the HTTP consumers, Caddy and systemd integration, release
scripts and deployment runbook. Keep each Git history, toolchain, lockfile
and build directory independent.

## Workspace crates

- `crates/llm-access`: Main HTTP/WebSocket gateway (`127.0.0.1:19080`), shared
  admin plane, usage worker (`127.0.0.1:19081`), background status refreshers,
  fallback routing orchestrator, and request admission.
- `crates/llm-access-codex` / `crates/llm-access-codex-image`: Codex Responses,
  Chat Completions, Guardian, WebSocket, session/subagent affinity, and Codex
  image gateway (`127.0.0.1:19082`).
- `crates/llm-access-kiro` / `crates/llm-access-anthropic-pool`: Kiro native IDE
  protocol (`1.2.56`), Anthropic Messages & Claude Code auto-mode compatibility,
  session/warm-prefix affinity, Thinking Guard review routing, and direct
  Anthropic upstream channels.
- `crates/llm-access-cursor` / `crates/llm-access-cursor-protocol`: Standalone
  Cursor & Grok Build/Bot data plane and scoped `/admin/cursor-gateway/*` API
  (`127.0.0.1:19090`), plus optional FlareSolverr-backed Grok reset credits.
- `crates/llm-access-antigravity` / `crates/llm-access-antigravity-protocol`:
  Standalone Antigravity data plane and scoped `/admin/antigravity-gateway/*`
  API (`127.0.0.1:19095`).
- `crates/llm-access-opencode` / `crates/llm-access-opencode-gateway`: Typed
  OpenCode decision client and standalone gateway (`127.0.0.1:19085`) with
  `/admin/opencode-gateway/*`, used as the primary Kiro Thinking Guard decision
  tier (`jev-1.13-free`).
- `crates/llm-access-managed-protocol`: Shared protocol/account abstractions for
  managed provider accounts (`llm_managed_accounts`).
- `crates/llm-access-oauth`: Loopback OAuth manager (`127.0.0.1:19194`) for
  remote Codex/Grok device login, Antigravity/Cursor link flows, quota checks,
  and console single-use grant handoff.
- `crates/llm-access-monitor`: Standalone Linux `/proc` + cgroup v2 + PSI +
  JuiceFS/process sampler (`127.0.0.1:19092`) backed by local SQLite WAL.
- `crates/llm-access-ai-review`: Background/interactive AI review service
  (local `127.0.0.1:19190`).
- `crates/llm-access-core` / `crates/llm-access-store` /
  `crates/llm-access-migrations` / `crates/llm-access-support` /
  `crates/llm-usage-journal`: Core domain/policy models, Neon Postgres + Valkey
  request cache + tiered DuckDB repositories, SQL migrations, shared utilities,
  and compact hot usage/rollup journals.

## Live administration console

Operators manage all provider keys, accounts, groups, models, pricing, proxies,
moderation, and runtime settings in `apps/llm-access-frontend`, not in
StaticFlow's Yew admin.

- Provider key/account/group inventories (`apps/llm-access-frontend/src/console/pages/InventoryPage.tsx`):
  - Codex: `/console/codex/{keys,accounts,groups,models,requests}`
  - Kiro: `/console/kiro/{runtime,accounts,health,keys,groups,models,upstreams}`
  - Cursor / Grok: `/console/cursor/{keys,accounts,groups}`
  - Antigravity: `/console/antigravity/{keys,accounts,groups}`
  - OpenCode: `/console/opencode/{keys,accounts,groups}`
  - Create dialogs use `TypedActionDialog` / `TypedValueFields` in
    `apps/llm-access-frontend/src/console/components.tsx`; existing-key edits
    use `apps/llm-access-frontend/src/console/key-editor.tsx` (and fallback
    graph editing in `fallback-editor.tsx` / `fallback-canvas.tsx`); account
    edits use `account-editor.tsx`.
- Observability, policy, and system pages:
  `/console` (Overview), `/console/observability` (Traffic & Failures),
  `/console/system/resources` (Host & Process Monitor), `/console/usage` (Usage
  Logs), `/console/journal` (Usage Journal), `/console/policy/moderation`,
  `/console/policy/ai-review`, `/console/system/runtime`,
  `/console/system/model-pricing`, `/console/system/proxies`.
- Local preview: `127.0.0.1:19191` (`pnpm --dir apps/llm-access-frontend
  preview`). The Vite streaming proxy routes:
  - `/admin/cursor-gateway/*` → `127.0.0.1:19183` (pb-mapper subscription to `:19090`)
  - `/admin/antigravity-gateway/*` → `127.0.0.1:19195` (SSH tunnel to `:19095`)
  - `/admin/opencode-gateway/*` → `127.0.0.1:19196` (SSH tunnel to `:19085`)
  - `/admin/host-monitor/*` → `127.0.0.1:19092` (SSH tunnel to `:19092`)
  - `/api/ai-review/*` → `127.0.0.1:19190` (local `sf-ai-review`)
  - other `/admin/*`, `/healthz`, `/version` → `127.0.0.1:19182` (pb-mapper subscription to `:19080`)

A StaticFlow `/admin/kiro-gateway/*` or `/admin/llm-gateway/*` URL is a
handoff into this console unless the parent frontend was built with
`STATICFLOW_ENABLE_LEGACY_LLM_ADMIN=1`. Do not start a key-create or key-edit
bug by editing `crates/frontend/src/pages/admin_kiro_gateway*.rs` or
`admin_llm_gateway*.rs`.

Keep overview and Kiro runtime queries lightweight. Fetch account, key and
group inventories only on pages that need them. See [services](services.md)
for provider semantics and [development](development.md) for local checks.
