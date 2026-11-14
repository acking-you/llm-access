# llm-access Agent Guide

## Repository Role and Boundary

This is the standalone private Rust workspace for StaticFlow's managed LLM
services (`nightly-2026-08-21` toolchain, 20 workspace crates + React operator
console). It owns provider integrations (Codex, Kiro, Cursor/Grok, Antigravity,
OpenCode), request conversion, fallback graph routing, account and key policy,
moderation, Neon Postgres persistence and migrations, Valkey request caching,
usage journal and tiered DuckDB analytics, Codex image generation, standalone
OAuth account management, Linux host/process resource monitoring, AI review, and
the standalone `apps/llm-access-frontend` operational console.

The public StaticFlow repository may check this repository out at
`deps/llm-access`, but the checkout remains a separate Git repository with its
own workspace, lockfile, toolchain, CI, history, and release revision. Never add
these crates back to StaticFlow's root Cargo workspace or copy private service
implementation into the public repository.

Current ownership boundary:

- This repository owns all 20 `llm-access*` and `llm-usage-journal` Rust crates,
  producing the main API (`llm-access`), usage worker
  (`llm-access-usage-worker`), Codex image gateway (`llm-access-codex-image`),
  Cursor/Grok gateway (`llm-access-cursor`), Antigravity gateway
  (`llm-access-antigravity`), OpenCode decision gateway
  (`llm-access-opencode-gateway`), standalone OAuth manager
  (`llm-access-oauth`), host/process resource monitor (`llm-access-monitor`),
  migration runner (`llm-access-migrations`), and AI review (`llm-access-ai-review`)
  binaries.
- This repository owns the standalone llm-access administration frontend under
  `apps/llm-access-frontend`, including its API client, fallback-graph canvas,
  observability/resource charts, pricing/proxy editors, and AI review workspace.
- StaticFlow owns the public-site consumers, the legacy admin handoff, mirrored
  public HTTP contract types, Caddy and systemd integration, cloud release
  orchestration, and the production operations runbook (`docs/ops-runbook.md`).
- Preserve the HTTP contracts consumed by StaticFlow unless the task includes a
  coordinated consumer change. For a contract change, update and verify both
  repositories rather than adding a compatibility shim in either one.

## Workspace Crates Overview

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

## Live Administration Console (Hard Rule)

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

## Implementation Principles

- Trace the real request path, provider boundary, persistence path, and runtime
  evidence before changing routing, moderation, quota, or account-health
  behavior.
- Keep formal moderation synchronous and fail-closed on the request path. AI
  review and administrative unban flows remain independent of request
  acceptance.
- Preserve provider errors and usage metadata precisely enough to distinguish
  invalid requests, context failures, quota/cooldown state, and transport
  failures. Do not mark an account unhealthy without evidence that the upstream
  was called and the failure belongs to account health.
- Prefer explicit migrations and faithful current behavior over runtime
  fallbacks, heuristic repair, or hidden compatibility layers.
- Never commit runtime credentials, auth payloads, database URLs, proxy secrets,
  production configuration, or generated usage data.

## Development and Quality Gates

- Run commands from this repository root, even when it is mounted beneath a
  StaticFlow checkout. Use `git -C deps/llm-access ...` from the parent when
  repository identity matters.
- Only one local Rust build or check may run at a time across StaticFlow and its
  submodules. Before starting, check with
  `pgrep -af 'cargo|rustc|trunk|ld|lld|mold'`.
- Put all Cargo artifacts on the large mount:
  `CARGO_TARGET_DIR=/mnt/wsl/data4tb/static-flow-data/cargo-target/llm-access`.
  Confirm the mount with `df -h /mnt/wsl/data4tb`; do not use StaticFlow's
  `cargo-target/static_flow` directory for this workspace.
- During iteration, run focused tests for affected crates. Before considering a
  coding task complete, run Clippy for every affected crate with
  `--all-targets -- -D warnings`; use workspace-wide tests and Clippy for shared
  contracts or cross-cutting changes.
- Postgres integration tests use `TEST_POSTGRES_URL`. Use only an isolated test
  database or temporary schema-only Neon branch; never point tests at the live
  control database. State explicitly when those tests were skipped because the
  variable was unavailable.
- If `apps/llm-access-frontend` changes, run `pnpm install --frozen-lockfile`
  as needed and `pnpm typecheck && pnpm test:runtime && pnpm build` in that
  directory.
- Before a commit, enumerate changed Rust files and run
  `rustfmt <exact changed files...>`. Never run `cargo fmt`, `cargo fmt --all`,
  or another workspace-wide formatter entry point.

Typical full-workspace gates:

```bash
export CARGO_TARGET_DIR=/mnt/wsl/data4tb/static-flow-data/cargo-target/llm-access
cargo test --workspace --locked --jobs 4
cargo clippy --workspace --all-targets --locked --jobs 4 -- -D warnings
```

Pull-request CI uses `scripts/ci_affected.py` to keep this coverage proportional:
Clippy runs for directly changed crates, tests run for those crates plus their
reverse workspace dependents, and Rust/Node setup is skipped for unrelated
documentation. Root manifests, the lockfile, the toolchain, Cargo config, and
the CI selector/workflow remain full-workspace triggers. Every Rust plan still
uses an isolated schema-only Neon branch; never weaken or silently skip that
integration path to make CI faster.

## Git and StaticFlow Integration

- Keep commits and branches in this repository independent from the StaticFlow
  parent checkout. A parent commit does not record uncommitted child changes; it
  records only this repository's commit ID.
- For a coordinated change, commit the llm-access change first. When publishing
  through pull requests, this repository's PR must pass required review and CI
  and be merged into its default branch before the StaticFlow submodule pointer
  is updated or any parent PR (including a draft) is created. A feature branch
  or open child PR being remotely reachable is not sufficient. After merge,
  fetch the child default branch and verify that the exact referenced commit is
  its ancestor before committing or publishing the parent integration changes.
- Do not advance the StaticFlow submodule pointer for documentation-only or
  unrelated parent work. Do not rewrite or discard another task's child-repo
  changes to make the parent appear clean.

### Active Direct-Main Workflow

The private-repository GitHub Actions allowance is currently exhausted. Until
the user explicitly says that private Actions capacity has been restored, use
local code review and local quality gates instead of opening a PR or waiting for
GitHub-hosted CI:

- Complete maintainer work on `main`, then perform a dedicated local review of
  the exact diff for correctness, security, provider/API contract alignment,
  failure behavior, and test coverage. Resolve every credible finding before
  publishing.
- Run `rustfmt` on the exact changed Rust files, the affected tests, and Clippy
  for every affected crate with `--all-targets -- -D warnings`. Hosted minutes
  being unavailable never permits weaker local verification.
- Fetch `origin` and confirm that local `main` has not diverged. When the task
  includes publication, commit and push directly to `origin/main`, then verify
  that the remote branch tip equals the local commit.
- For a coordinated StaticFlow change, publish and verify this child commit
  first. Only then may StaticFlow record and publish the corresponding gitlink.
- Do not create a private-repository PR merely to trigger unavailable CI. The
  PR-based rules above become active again when the user says hosted Actions
  capacity has been restored.

## Production and Release Boundary

- A source change is not authorization to deploy. Release only when the user
  explicitly asks for production publication.
- Production cloud release scripts currently live in the StaticFlow integration
  repository and consume this checkout through `LLM_ACCESS_DIR` (default
  `deps/llm-access`). Run those scripts from the StaticFlow root, not from this
  workspace.
- Cloud services are independently deployable. Use the targeted release script
  from StaticFlow root and do not restart unaffected units:
  - Main API (`llm-access.service`, `127.0.0.1:19080`):
    `scripts/release_llm_access_cloud_api_only.sh`
  - Usage worker (`llm-access-usage-worker.service`, `127.0.0.1:19081`):
    `scripts/release_llm_access_cloud_worker_only.sh`
  - Codex image gateway (`llm-access-codex-image.service`, `127.0.0.1:19082`):
    `scripts/release_llm_access_cloud_codex_image_only.sh`
  - OpenCode decision gateway (`llm-access-opencode.service`, `127.0.0.1:19085`):
    `scripts/release_llm_access_cloud_opencode_only.sh`
  - Cursor / Grok gateway (`llm-access-cursor.service`, `127.0.0.1:19090`):
    `scripts/release_llm_access_cloud_cursor_only.sh`
  - Antigravity gateway (`llm-access-antigravity.service`, `127.0.0.1:19095`)
    and standalone OAuth manager (`llm-access-oauth.service`, `127.0.0.1:19194`):
    `scripts/release_llm_access_cloud_antigravity_only.sh` (when OAuth is
    unaffected, replace only `llm-access-antigravity` without bouncing OAuth)
  - Host & process monitor (`llm-access-monitor.service`, `127.0.0.1:19092`):
    independent binary reading `/proc` and cgroup v2 into local SQLite WAL
- Never expose provider `/admin/*` or `:19194` OAuth endpoints on public Caddy
  routes; operators reach them exclusively through local pb-mapper subscriptions
  or authenticated SSH loopback tunnels.
- A release is complete only after the targeted service is active, its deployed
  binary matches the intended child-repository revision, restart counters are
  stable, and a focused health or real gateway request succeeds. A transient
  connection refusal during restart is not the final result.
