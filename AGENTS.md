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

## Production-first verification

- For authorized changes, make the fix in source, build the affected
  artifacts and switch the live service directly. Prioritize loss containment.
  Use real production traffic, the active revision, health endpoints and
  live Usage records as the acceptance criteria.
- Check the target and artifact integrity and keep a rollback copy. Roll back
  the affected component promptly on regressions or failed account safeguards.
- Do not wait for a simulator, staging or full CI to deliver a live fix.
  Report the observation window, sample size and uncovered cases. A build or
  simulated response alone cannot verify production behavior.
- Never replay customer payloads or send paid probes without permission.
  Keep destructive tests and fixtures off production. Use an isolated
  TEST_POSTGRES_URL for database tests.
- Maintain regression coverage for tool round trips, routing before the first
  byte, provider failures, moderation, secrets, durable Usage and console
  writes. Report deferred checks.

## Build discipline

- Prefer a local build. For Linux on a Mac, first check the pinned Rust
  target, linker, native dependencies, disk budget and active compilers.
  Reclaim obsolete, regenerable artifacts first when space is tight. Keep
  the latest rollback, active builds, shared caches, worktrees, personal
  files and service data intact. Recheck free space after cleanup. If the
  target still cannot be built safely locally, use the authorized hosted
  build for that target. Do not delay a ready release by starting over.

- Run from this repository root. Check processes and free space before every
  build. On the shared Mac use [huacnlee/cargo](https://github.com/huacnlee/cargo)
  on PATH with the pinned rustc. Leave Cargo target paths unset, keep at least
  30 GB free and serialize builds and checks with StaticFlow and its dependencies.
  Use StaticFlow's launcher or run [Mac DuckDB setup](docs/development.md#duckdb-on-macos)
  before invoking the fork directly.
- List edited Rust files. Run the pinned nightly rustfmt only on those files,
  with child traversal disabled. Never use `cargo fmt` or a broad formatter.
- For development checks, run locked first-party Clippy with
  `--all-targets --no-deps -- -D warnings`. Shared contracts or build inputs
  warrant full workspace coverage. Inspect the deployed UI on desktop and
  narrow screens. See [console checks](docs/development.md#console).

## Integration and release

- Review the exact diff for
  correctness, security, provider and HTTP compatibility, failure behavior
  and coverage. Resolve findings before publication.
- Fetch `origin/main` and check for divergence. Push only with authorization.
  Verify the remote tip and Linux CI before
  StaticFlow records this commit. Follow the [integration order](docs/development.md#integration)
  for coordinated work.
- Deployment needs separate authorization. Follow the
  [release boundary](docs/operations.md) from StaticFlow's root. Leave unrelated
  units, local gateways and public routes alone.
