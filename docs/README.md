# llm-access documentation

## Use

- [Service guide](services.md) covers each listener, provider semantics and pricing.
- [Operator console](../apps/llm-access-frontend/README.md) covers local usage.
- [OAuth manager](../crates/llm-access-oauth/README.md) describes the loopback service.

## Design

- [Architecture](architecture.md) maps the crates and React console.
- [Kiro Responses](services.md#kiro-responses-api) describes JSON and event streams.
- [Fallback graphs](fallback-routing-graph.md) cover account selection and retries.
- [Kiro budgets](kiro-manual-credit-budgets.md) and [OpenCode decisions](opencode-decision-gateway.md)
  document policy boundaries.
- [Usage journal recovery](usage-journal-recovery.md) covers durable accounting.

## Project

- [Repository guidelines](../AGENTS.md) and [Rust standard](RUST.md)
- [Development, tests and integration](development.md)
- [Operations and release boundaries](operations.md)
