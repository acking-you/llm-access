# llm-access

Private workspace for StaticFlow's managed LLM gateway services. It owns the
Codex, Kiro, Anthropic-pool, image, moderation, persistence, migration, usage
journal, and AI-review implementations.

The public StaticFlow repository consumes this repository as the
`deps/llm-access` submodule. Build this workspace directly:

```bash
export CARGO_TARGET_DIR=/mnt/wsl/data4tb/static-flow-data/cargo-target/llm-access
cargo test --workspace --jobs 8
cargo clippy --workspace --all-targets --jobs 8 -- -D warnings
```

Runtime credentials and production configuration are never committed.

The workspace pins the MIT-licensed `StaticFlow-AI/jieba-rs` snapshot used by
moderation so builds do not depend on an account-owned GitHub fork.
