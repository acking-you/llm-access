# llm-access

Private workspace for StaticFlow's managed LLM gateway services. It owns the
Codex, Kiro, Anthropic-pool, image, moderation, persistence, migration, usage
journal, and AI-review implementations.

The public StaticFlow repository consumes this repository as the
`deps/llm-access` submodule. Build this workspace directly.

Crate layering, embeddable Codex control ports, and the optional Valkey
request-path cache are documented in `docs/library-layers.md`.

Codex-only hosts path-depend on `llm-access-proxy` and implement
`Authenticator` + `CodexRouteSource` + `UsageRollupStore`. See
`crates/llm-access-proxy/examples/codex_only_custom_store.rs`.

The live operator console (Codex/Kiro keys, accounts, usage, moderation) is
`apps/llm-access-frontend`, not StaticFlow's Yew admin. See that app's README
and this repository's `AGENTS.md`.

```bash
export CARGO_TARGET_DIR=/mnt/wsl/data4tb/static-flow-data/cargo-target/llm-access
cargo test --workspace --jobs 8
cargo clippy --workspace --all-targets --jobs 8 -- -D warnings
```

Runtime credentials and production configuration are never committed.

## CI database

The Rust CI job runs Postgres integration tests on a temporary, schema-only
Neon branch. Configure these repository-level GitHub Actions values:

- Secret `NEON_API_KEY`: a project-scoped Neon API key.
- Variable `NEON_PROJECT_ID`: the Neon project that owns
  `llm_access_control` and the `llm_access_owner` role.

The workflow exports the temporary connection string as `TEST_POSTGRES_URL`,
deletes the branch after the tests, and also sets a one-day expiration as a
cleanup guard.

The workspace pins the MIT-licensed `StaticFlow-AI/jieba-rs` snapshot used by
moderation so builds do not depend on an account-owned GitHub fork.
