# Architecture

The service owns provider calls, policy, usage records and the React console.
StaticFlow owns its site, CLI and public HTTP integration. The two Cargo
workspaces exchange HTTP messages. No Rust dependency crosses that boundary.

## Request path

1. `llm-access` authenticates a key, reserves request capacity and captures the
   public request identity. `llm-access-admission` limits both incoming traffic
   and the outstanding work that will reach the journal.
2. The ingress adapters preserve the original request under the existing
   Usage retention policy. Before translating tools or selecting a fallback,
   `llm-access-harness` identifies the client from its original declarations.
   Only the first substantive system block is eligible for a common template
   using the requested model. The protocol adapter reports
   [attribution and compaction](usage-request-records.md#client-harnesses)
   once per request. `llm-access-kiro-responses` normalizes
   [Responses](services.md#kiro-responses-api) for the same instruction,
   image, tool and synchronous review rules as Messages. The public reply
   adapter handles JSON and SSE independently of the upstream protocol.
3. `llm-access-kiro` lowers the reviewed turns to a canonical conversation.
   The optional [client tool adapter](kiro-client-tools.md) binds declarations
   and paired historical calls on the Kiro copy before the two compilers.
   Each selected model gets its own effective request with negotiated
   reasoning controls and budget edits. `llm-access-kiro-ir` compiles
   Generate and Responses independently. The frozen request selects the
   endpoint and incremental decoder for the entire send. Both decoders
   yield typed events to the same tool, guard, billing and
   [fallback](fallback-routing-graph.md) logic. The first visible token
   commits a stream. Cancellation releases admission and finalizes usage once.
4. The journal records the public request and its individual attempts.
   `llm-usage-wire` encodes versioned records. `llm-usage-journal` owns files,
   recovery and the local SQLite writer state. PostgreSQL stores durable
   rollups. The usage worker updates DuckDB analytics.

## Workspace crates

| Responsibility | Owner |
|---|---|
| Tool signatures and client-specific instruction compaction | `llm-access-harness` |
| Provider IDs, shared models, native store APIs | `llm-access-protocol`, `llm-access-core` |
| Static provider and store implementations | `store::native` traits and provider-specific native traits |
| Object-safe adapters at runtime boundaries | `llm-access-erased` derives forwarding implementations |
| Canonical Kiro conversation, effective request, Generate and Responses compilers | `llm-access-kiro-ir` |
| [Kiro review pool](kiro-review-pool.md), account membership and model order | `llm-access-kiro-review` |
| Kiro messages, budget and authentication policy | `llm-access-kiro` |
| Kiro event stream, prefix caching, account state, local import | `llm-access-kiro-wire`, `llm-access-kiro-cache`, `llm-access-kiro-accounts`, `llm-access-kiro-import` |
| Background inventory and scheduling | `llm-access-refresh` |
| Request filtering and region lookup | `llm-access-moderation`, `llm-access-geoip` |
| Kiro dispatch snapshots and expiry | `llm-access-dispatch` |
| PostgreSQL, persistence DTOs and schema versions | `llm-access-store`, `llm-access-store-model`, `llm-access-migrations` |
| Shared cache and optional analytics | `llm-access-valkey`, `llm-access-analytics` |
| Cursor and Grok Build | `llm-access-cursor`, `llm-access-cursor-protocol` |
| OpenCode | `llm-access-opencode-gateway`, `llm-access-opencode` |
| [Liftgate origin and recovery](fallback-routing-graph.md#claude-code-recovery-and-usage) | `llm-access-handoff` correlates completed tool batches, checks ownership and validates service receipts. |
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
Grok Build admin, AI review, health and telemetry traffic. The web process has no provider
credentials or storage client of its own. Kiro stays independently deployable.
The synchronous request gate stays in the gateway. Administrative decisions and
AI jobs use the separate review service. The fallback workspace projects the
same graph used by the key editor and links to persisted request attempts.

The [Grok Build dashboard](../apps/llm-access-frontend/README.md#grok-build-accounts)
uses a private projection of the Cursor gateway. Login metadata, policy
and last good billing data come from storage. Activity samples read the
in-process dispatch snapshot, rolling limiter and maintenance timers.
They never query the provider or enumerate credential payloads. The OAuth
manager owns sign-in. A one-use browser grant crosses the console boundary.
Binding a login verifies provider, ownership and credential version before
creating a managed account in a transaction.

The [React app](../apps/llm-access-frontend/README.md) owns operational
screens and saves. The public Yew site links to this console. Keep write
contracts, validation, read-back and the public Kiro examples in sync.

The private [account dashboard](../apps/llm-access-frontend/README.md#account-dashboard)
reads `GET /admin/kiro-gateway/claude-access` in pages. It joins inventory
with the local scheduler, per-identity model catalog and a batch read of
the latest account rollups. A bounded projection of Kiro wire attempts
records the actual account before retries and fallback. It holds no prompts,
upstream URLs or credentials. `POST /admin/kiro-gateway/claude-access/refresh`
accepts an `accounts` array of 1–12 distinct names. Each catalog request
uses the shared account lease and RPM limiter. The result does not rewrite
the global model registry. The read exposes a rotation summary, the next
scheduled slot, the first confirmed Claude absence and a separate latest
single-model rejection. Errors reading historical rows are reported
independently of usage availability.

Migration 0130 adds per-identity inventory observations and a monotonic
nightly claim. A complete, nonempty directory advances the latest snapshot.
An earlier negative advances the first observation without overwriting a
later recovery. The dashboard omits identity digests and private route data.
The [runtime switches](operations.md#optional-kiro-services) are process
configuration, independent of browser lifetime.

Migration 0133 records changes on accepted writes to the catalog history,
account and balance tables. Triggers run in the writer's transaction.
The private `GET /admin/kiro-gateway/security-brief` reads only the ledger
and migration time. The optional `day=YYYY-MM-DD` selects a Beijing calendar
day. The response includes distinct accounts and total changes per category
for seven days ending on that date, and newest-first events for the selected
day. A null category is the total across categories. Pass `kind` to filter
events and keep the original `through_id` when paging with `offset` and
`limit` (maximum 100). The endpoint returns no credentials, free-form
errors, requests or internal digests. Opening it causes no upstream calls.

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
