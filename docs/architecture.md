# Architecture

The service owns provider calls, policy, usage records and the React console.
StaticFlow owns its site, CLI and public HTTP integration. The two Cargo
workspaces exchange HTTP messages. No Rust dependency crosses that boundary.

## Request path

1. `llm-access` authenticates a key, reserves request capacity and captures the
   public request identity. `llm-access-admission` limits both incoming traffic
   and the outstanding work that will reach the journal.
2. `llm-access-kiro-responses` converts [Responses](services.md#kiro-responses-api)
   to Kiro Messages. JSON and streaming replies share the same translation
   rules in `llm-access-managed-protocol`. `llm-access-sse` decodes bounded
   frames. `llm-access-responses` handles the reverse direction for fallback.
3. Kiro runs instruction and image processing, review, account selection and
   [fallback](fallback-routing-graph.md). The first visible token commits a
   stream. Cancellation releases admission and finalizes usage once.
4. The journal records the public request and its individual attempts.
   `llm-usage-wire` encodes versioned records. `llm-usage-journal` owns files,
   recovery and the local SQLite writer state. PostgreSQL stores durable
   rollups. The usage worker updates DuckDB analytics.

## Workspace crates

| Responsibility | Owner |
|---|---|
| Provider IDs, shared models, native store APIs | `llm-access-protocol`, `llm-access-core` |
| Static provider and store implementations | `store::native` traits and provider-specific native traits |
| Object-safe adapters at runtime boundaries | `llm-access-erased` derives forwarding implementations |
| Kiro messages, budget and authentication policy | `llm-access-kiro` |
| Kiro event stream, prefix caching, account state, local import | `llm-access-kiro-wire`, `llm-access-kiro-cache`, `llm-access-kiro-accounts`, `llm-access-kiro-import` |
| Background inventory and scheduling | `llm-access-refresh` |
| Request filtering and region lookup | `llm-access-moderation`, `llm-access-geoip` |
| Kiro dispatch snapshots and expiry | `llm-access-dispatch` |
| PostgreSQL, persistence DTOs and schema versions | `llm-access-store`, `llm-access-store-model`, `llm-access-migrations` |
| Shared cache and optional analytics | `llm-access-valkey`, `llm-access-analytics` |
| Cursor and Grok Build | `llm-access-cursor`, `llm-access-cursor-protocol` |
| OpenCode | `llm-access-opencode-gateway`, `llm-access-opencode` |
| Common managed protocol and account policy | `llm-access-managed-protocol`, `llm-access-anthropic-pool` |
| Review, OAuth, host telemetry and process utilities | `llm-access-ai-review`, `llm-access-oauth`, `llm-access-monitor`, `llm-access-support` |

Implement a native contract for concrete stores. At the composition root,
coerce the instance to the appropriate object-safe handle only when the
runtime chooses between implementations. Keep the native bound for generic
callers. A bare `llm-access` build with `--no-default-features` excludes
DuckDB and the Cursor protocol. CI checks that dependency tree.

## Live administration console

The `console` feature connects the `llm-access` binary to
`llm-access-console`. Its build script runs Vite under Cargo's private
`OUT_DIR` and generates a static path, MIME type and byte slice table.
The subcommand runs before logging or storage initialization. Its Axum
router binds only to loopback, validates Host and Origin, bounds request
bodies at 32 MiB and streams upstream replies. The native client ignores
system proxies and redirects. Admin tokens only travel on admin routes.

The [local CLI](../apps/llm-access-frontend/README.md) embeds the console at
build time and serves it on loopback. A fixed path map isolates Kiro admin,
AI review, health and telemetry traffic. The web process has no provider
credentials or storage client of its own. Kiro stays independently deployable.
The synchronous request gate stays in the gateway. Administrative decisions and
AI jobs use the separate review service. The fallback workspace projects the
same graph used by the key editor and links to persisted request attempts.

The [React app](../apps/llm-access-frontend/README.md) owns operational
screens and saves. The public Yew site links to this console. Keep write
contracts, validation, read-back and the public Kiro examples in sync.

`GET /admin/llm-gateway/review-keys` returns the selected Kiro reviewer.
Use `provider=kiro` or `provider=opencode` to list eligible choices with
`q`, `id` and `offset`. Pages contain only IDs, names and the optional
OpenCode link. Use `next_offset` even when a page has no eligible choices.
The store checks the same policy at selection and dispatch. A shared Kiro
reviewer must be active and private with moderation, request logging,
Thinking Guard and auto-approval off.

The request queue omits `status` for all rows. Token requests move from
`pending` to `issued` or `rejected`. A conditional update and key creation
share one Postgres transaction. Notification runs after commit. Sponsor
records use `submitted`, `payment_email_sent` and `approved`.
