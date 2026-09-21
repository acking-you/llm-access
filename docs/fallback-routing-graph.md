# Codex fallback routing graph

The React operations console owns per-key graph editing. Codex remains the primary
account pool. A fallback graph consists of a linked sequence of stages; each stage
contains horizontally competing provider/service nodes. Drawing position does not
determine execution order: the entry stage and explicit next-stage links do.

## Routing contract

- Preserve the original request model throughout the graph. Match each node's
  enabled model rules against that original model, then apply only that node's
  upstream alias. An alias never becomes the next node's input model.
- Custom services require an explicit model allowlist. Managed providers may
  explicitly accept `*`; exact rules take precedence over that rule.
- Filter matching enabled nodes, then visit priority groups in ascending order.
  Within a priority group, model weight overrides node default weight. Weights
  compare the same model across nodes, never different models within one node.
- Weighted selection is without replacement within a request. Ordered and
  round-robin stage strategies use the same eligibility and priority rules.
  A model-specific weight replaces the node weight: two matching peers with
  weights 30 and 70 receive initial shares of 30% and 70%, regardless of other
  models configured in those nodes. Zero effective weight excludes a node.
  Round-robin counters are local to one API process and reset on restart or
  eviction; they are not a distributed scheduling guarantee.
- A node owns bounded retry, delay/backoff, headers/body-idle deadlines and an
  optional total node budget. Failure exhausts that node before selecting another
  node. Client cancellation ends the request. Retries respect Retry-After.
  Explicit graph headers deadlines bound the whole node call, including managed
  pool selection. Leaving that field blank retains managed account-level policy.
  A total budget includes backoff; a Retry-After beyond that budget skips the
  retry. Custom services preserve request reasoning parameters unless overridden;
  managed nodes inherit the Key policy unless overridden.
- Exhaust a stage before following its next link. Reject cycles, dangling links,
  duplicate IDs, unreachable stages, and contradictory policies before saving.
- Keep the current streaming continuation behavior as the default; offer a
  chain-level stop-on-stream-failure policy. Tool submission retains its existing
  terminal-success boundary.

## Service objects and protocols

Reusable service objects contain stable ID, display name, base URL, protocol and
server-side API key. Graphs only reference service IDs. Ordinary configuration
serialization omits credentials; sparse edits retain the existing key. Custom
upstreams must not receive internal gateway authentication or tracing headers.
Support Responses, Chat Completions and Anthropic Messages through explicit
protocol adapters, preserving tools and streaming events.

Existing ordered managed chains remain an explicit existing configuration mode.
The console offers conversion to a graph, showing old forced models as explicit
aliases. Conversion is saved with the Key; it must not silently rewrite live keys.
New graph configurations cannot also specify an ordered target list.
Conversion preserves the legacy Cursor account-level timeout in the Key settings;
it does not introduce an outer pool deadline. Consecutive managed graph nodes are
distinct attempts, while the legacy mode retains its account/model grouping.

## Console interaction

Provide an expanded canvas editor with horizontal stage groups, explicit stage
connectors, node selection and a right-side inspector. Operators can insert,
duplicate, move and remove nodes, reconnect stages, configure reusable services,
and preview eligibility and normalized weights for a chosen request model.
Creation and editing use the same component. Validation blocks invalid saves.
Usage diagnostics identify stage/node, original/upstream models, effective weight,
attempt and failure, without service credentials.

Saving a service connection updates the reusable service catalog immediately.
Applying a graph only updates the Key form draft; the Key must then be saved.
Model discovery reads the service's model listing, without enabling any models.
Unsupported discovery endpoints can be configured with manually entered model IDs.
The graph supports HTTP Responses, Messages and Chat Completions; compact requests
require a Responses service. WebSocket clients retain the existing HTTP fallback
requirement. Streaming continuation retains earlier text and may repeat content;
tool calls remain held until a successful terminal event.

## Implementation and acceptance plan

1. Add validated graph/service contracts, persistence and service admin endpoints.
2. Integrate weighted graph execution with the existing fallback/Usage lifecycle.
3. Add custom protocol adapters, retry and timeout enforcement.
4. Replace the list-only React editor with the canvas and service/model inspector.
5. Exercise alias isolation, model exclusion, priorities, weight overrides,
   horizontal failover, vertical failover, retries, streaming/tools and cancellation
   with local HTTP fixtures; verify persistence through isolated Postgres.
6. Run frontend typecheck/build and browser interaction checks, affected Rust
   tests, workspace checks for the shared contracts, and zero-warning Clippy.
7. Review the exact diff and commit locally on child main. Publishing source or
   deploying services is outside this implementation request.

## Verification evidence

- Local HTTP fixtures cover all three upstream protocols against all three ingress
  formats, buffered and streamed, plus alias isolation, model exclusion, same-node
  retry, same-stage and next-stage failover, deadlines, Retry-After budgets,
  cancellation and streamed function arguments.
- An isolated Postgres test verifies graph Key policy through authentication and
  restart, service credential persistence, cache serialization and public redaction.
- Browser checks exercise service creation/discovery, model aliases and weights,
  retry policies, cycle rejection, moving nodes, draft reopening, Key submission
  and a 390-pixel mobile viewport without horizontal overflow.

Validation on 2026-09-21: the Rust workspace passed 3256 tests (2 existing ignores).
The storage round-trip also passed against an isolated schema-only Neon branch,
which was deleted after testing. Frontend typecheck/build and all 16 routing/Usage
tests passed. The broader frontend suite has an unchanged Grok refresh-feedback
test whose fixed 2026-09-20 expiry is now in the past.
Workspace Clippy passed with `--all-targets -- -D warnings`.
