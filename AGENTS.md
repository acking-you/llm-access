# llm-access Agent Guide

- This is a private Rust workspace. Keep provider, routing, moderation,
  credential, persistence, and deployment implementation inside this repository.
- Preserve the public HTTP contracts consumed by StaticFlow unless a coordinated
  client change is part of the task.
- Run only one Rust build at a time. Use
  `CARGO_TARGET_DIR=/mnt/wsl/data4tb/static-flow-data/cargo-target/llm-access`.
- Run tests and Clippy for affected crates with warnings denied. Before commits,
  run `rustfmt` only on the exact changed Rust files; never run workspace-wide
  formatting commands.
- Never commit runtime credentials, auth payloads, database URLs, proxy secrets,
  or generated usage data.
