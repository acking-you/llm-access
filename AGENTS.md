# Repository guidelines

Read [the Rust standard](docs/RUST.md) before touching Rust and follow
[development and review](docs/development.md). Refer to the
[crate and console map](docs/architecture.md) before choosing the owner.

## Boundaries

- This workspace owns providers, routing, policy, persistence, analytics,
  OAuth, monitoring and the live React console in `apps/llm-access-frontend`.
  Keep its build independent of StaticFlow’s workspace and HTTP adapters.
  StaticFlow owns HTTP consumers, Yew handoffs and release orchestration.
- Trace a request through its caller, provider and storage boundary. Preserve
  status, usage and error provenance. Change and verify both sides of an HTTP
  contract together. Prefer explicit migrations over speculative repair.
- Keep moderation synchronous and fail closed. Keep administrative review
  independent of request acceptance. Require evidence of an upstream call
  and an account-specific fault before changing account health.
- Never commit runtime credentials, login payloads, database URLs, proxy
  secrets, production configuration or generated usage data. Keep provider
  administration and OAuth on authenticated private paths.
- Put new subsystems in focused crates. Keep external input bounded, async
  operations cancellation-safe and fallible paths free of unchecked access.

## Core tests

Extend representative tests for request translation, routing before the first
byte, provider errors, moderation, secret handling, migrations, durable usage
and console writes. Use fake peers. Preserve the Postgres integration suite.
Use only an isolated `TEST_POSTGRES_URL`. Report any skipped database checks.

## Verification

- Run from this repository root. Check processes and free space before every
  build. On the shared Mac use [huacnlee/cargo](https://github.com/huacnlee/cargo)
  on PATH with the pinned rustc. Leave Cargo target paths unset, keep at least
  30 GB free and serialize builds and checks with StaticFlow and its dependencies.
  Use StaticFlow's launcher or run [Mac DuckDB setup](docs/development.md#duckdb-on-macos)
  before invoking the fork directly.
- List edited Rust files. Run the pinned nightly rustfmt only on those files,
  with child traversal disabled. Never use `cargo fmt` or a broad formatter.
- Test affected crates and callers. Run locked first-party Clippy with
  `--all-targets --no-deps -- -D warnings`. Shared contracts or build inputs
  require the full workspace. Run the [console checks](docs/development.md#console)
  for UI changes.

## Integration and release

- Run local checks before publishing. Review the exact diff for
  correctness, security, provider and HTTP compatibility, failure behavior
  and coverage. Resolve findings before publication.
- Fetch `origin/main` and check for divergence. Push only with authorization.
  Verify the remote tip and Linux CI before
  StaticFlow records this commit. Follow the [integration order](docs/development.md#integration)
  for coordinated work.
- Deployment needs separate authorization. Follow the
  [release boundary](docs/operations.md) from StaticFlow's root. Leave unrelated
  units, local gateways and public routes alone.
