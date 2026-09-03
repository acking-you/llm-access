# llm-access Agent Guide

## Repository Role and Boundary

This is the standalone private Rust workspace for StaticFlow's managed LLM
services. It owns provider integrations, request conversion, routing, account
and key policy, moderation, persistence, migrations, usage collection, image
generation, AI review, and the standalone `apps/llm-access-frontend`
operational console.

The public StaticFlow repository may check this repository out at
`deps/llm-access`, but the checkout remains a separate Git repository with its
own workspace, lockfile, toolchain, CI, history, and release revision. Never add
these crates back to StaticFlow's root Cargo workspace or copy private service
implementation into the public repository.

Current ownership boundary:

- This repository owns all `llm-access*` and `llm-usage-journal` Rust crates,
  including the API, usage-worker, image-gateway, migration, and AI-review
  binaries.
- This repository owns the standalone llm-access administration frontend under
  `apps/llm-access-frontend`, including its API client, visualizations, and AI
  review workspace.
- StaticFlow owns the public-site consumers, the legacy admin handoff, mirrored
  public HTTP contract types, Caddy and systemd integration, cloud release
  orchestration, and the production operations runbook.
- Preserve the HTTP contracts consumed by StaticFlow unless the task includes a
  coordinated consumer change. For a contract change, update and verify both
  repositories rather than adding a compatibility shim in either one.

## Live Administration Console (Hard Rule)

Operators create and edit Codex/Kiro keys in `apps/llm-access-frontend`, not in
StaticFlow's Yew admin.

- Kiro keys: `/console/kiro/keys` → `InventoryPage` kind `kiro-keys`
  (`apps/llm-access-frontend/src/console/pages/InventoryPage.tsx`). Create uses
  `TypedActionDialog` / `TypedValueFields` in
  `apps/llm-access-frontend/src/console/components.tsx`. Existing-key edits use
  `apps/llm-access-frontend/src/console/key-editor.tsx`.
- Codex keys: `/console/codex/keys`, same InventoryPage + dialog + key-editor
  path.
- Local preview: `127.0.0.1:19191` (`pnpm --dir apps/llm-access-frontend
  preview`). The Vite proxy sends `/admin/cursor-gateway/*` to the dedicated
  local Cursor subscription on `:19183`; other `/admin/*` paths use the main
  llm-access subscription on `:19182`.

A StaticFlow `/admin/kiro-gateway/keys` or `/admin/llm-gateway/keys` URL is a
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
  as needed and `pnpm typecheck && pnpm build` in that directory.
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
- The API (`llm-access.service`), usage worker
  (`llm-access-usage-worker.service`), and image gateway
  (`llm-access-codex-image.service`) are independently deployable. Do not
  restart an unaffected service.
- A release is complete only after the targeted service is active, its deployed
  binary matches the intended child-repository revision, restart counters are
  stable, and a focused health or real gateway request succeeds. A transient
  connection refusal during restart is not the final result.
