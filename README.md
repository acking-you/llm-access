<h1 align="center">llm-access</h1>
<p align="center">LLM gateways and operator console for StaticFlow</p>
<p align="center">
  <a href="docs/README.md">Documentation</a> · <a href="docs/services.md">Services</a> · <a href="docs/development.md">Development</a>
</p>

Kiro accepts Messages and [stateless Responses](docs/services.md#kiro-responses-api).
The workspace also runs Cursor, Grok Build and OpenCode. It owns admission, moderation, usage accounting, the Postgres control
plane and the React console. The public StaticFlow site consumes its HTTP API.

Run `llm-access console` to serve the embedded Kiro operator UI on loopback.
See [single-binary builds](apps/llm-access-frontend/README.md#build-the-portable-gateway)
for a distribution without Node or DuckDB at runtime.

## Production-first releases

Prefer the local machine, including cross-compilation for Linux when its
toolchain and native dependencies are available. If space is tight, clear
obsolete build outputs and recheck the free-space budget first. Preserve
live binaries, rollback copies, shared caches and user data. Use an
authorized hosted build when the local target still cannot fit or link.

For an authorized change, build the affected binary, check its revision and
integrity, keep a rollback copy and switch the live service directly. Verify
health and inspect real Usage records for the affected routes, tool calls,
error rates and account protection. Report the time range, sample size and
unseen cases. Roll back promptly on regressions. Full CI and simulated traffic
stay outside the critical path for urgent fixes.

Keep private logs and credentials on the host. Never replay customer requests
or send paid probes without permission. Use an isolated database for fixtures.
See [release rules](AGENTS.md#production-first-verification).

## Start here

Work from this repository root, including when checked out at
`deps/llm-access`. Use Rustup and Python 3.11+. The selector check needs
neither a running service nor a database.

```bash
python3 -B scripts/ci_affected.py self-test
```

For Rust checks, set a dedicated Cargo target and an isolated test database
as described in [development](docs/development.md). Keep credentials,
production settings and usage data out of Git.

## Find the right component

- [Architecture](docs/architecture.md) maps crates, interfaces and console pages.
- [Console](apps/llm-access-frontend/README.md) covers local operator workflows.
- [Services](docs/services.md) lists binaries, ports and provider behavior.
- [Repository guidelines](AGENTS.md) explain review and release boundaries.
