# Codex and Kiro fallback routing graphs

The React operations console owns per-key graph editing. The API entry connects
to the first configured stage. The key's native account pool can be first, between
external stages, last, disabled, or omitted. A graph consists of a linked sequence of stages; each stage
contains horizontally competing provider/service nodes. Drawing position does not
determine execution order: the entry stage and explicit next-stage links do.

## Public response model

A fallback node's model and node-local aliases are internal routing identities.
Successful Responses, Chat Completions and Messages replies retain the original
main-chain request model, both in buffered JSON and every SSE model field. An
upstream `openai-model` response header uses that same public name. Native Kiro
also retains the request identity across model mappings, policy fallback and
hosted-tool continuations. This changes only
protocol identity fields; tool inputs, generated content, signatures and usage
values are preserved. Usage and routing diagnostics continue to record actual
provider/model attempts for billing and operations.

## API entry and native account pool

`start_from_graph: true` makes `entry` the real API request entry. A missing or
false flag preserves the old implicit native-first route. Opening an old graph in
the editor creates an explicit native-first draft; nothing changes server-side
until the operator applies the draft and saves the Key. JSON persistence needs no
new column. Deploy the matching API before serving the updated console; older
APIs reject the new field rather than silently ignoring entry changes.

A native node (`provider_type: "codex"` or `"kiro"`, matching the key) occupies
its own stage. There may be at most one,
in addition to up to 16 external stages / 64 external nodes. Its fixed `*` rule
uses the original request model, and its account selection, retries, concurrency,
RPM, cooldowns and session affinity settings come from the existing
Key/account configuration. Node aliases, service credentials, inner managed
routes and extra node retry policies are rejected for the native pool. This keeps
account retry ownership unambiguous and prevents cycling back into the pool.

When another layer follows the native pool, an upstream HTTP 429, 502, or 503
advances directly to that layer after the first failed native account. The same
rule covers transport failures surfaced as 502 and equivalent SSE errors, while
retaining account cooldowns and Usage diagnostics. Other failures retain their
existing pool policy. If the native pool is the last layer, account retries are
unchanged. The graph's stop-on-stream-failure option still takes precedence after
streaming has begun; local account-selection misses do not count as upstream
failures.

For Codex inference and both dedicated structured-review chains, an upstream
HTTP 403 is also a routing failure: advance to the next node even if the current
node's retry or fallback status lists omit 403. A native Codex pool advances to
the next layer immediately when one exists. A 403 never creates a persistent
session ban or an in-memory strict-session rejection, even if its body contains
a policy error code. Exhaustion preserves the 403 as an error; another request
in the same session can retry. Local, validated moderation decisions retain their
separate content-policy semantics.

Explicit graphs perform body validation, Key concurrency/pacing and synchronous
moderation before their first provider call, even if the native pool is absent.
One Key permit spans all attempts and the response body. Native attempts still
perform their own account admission and provider-specific limits. A failed policy lookup or
review is terminal. Typed internal review calls retain their nonrecursive scope.
Usage keeps one request chain and one full source payload across external/native
boundaries; native attempts retain actual account billing and identity.

Kiro keeps its native route eligibility, request validation, moderation and
Thinking Guard boundary before entering an explicit graph. Configuring an eligible
model chain activates fallback without a separate enable switch. Its account and
node retries follow the same layer policy as Codex, including account retry for
eligible 504 failures. A classified account/service 403 follows the node's retry
and fallback status lists. Local content-policy decisions and existing session
bans retain their existing enforcement and review-fallback behavior. A typed
native Kiro upstream refusal instead advances to
the configured successor without rotating native accounts. Its ban evidence
stays request-local until the entire request fails: success or client
cancellation discards it, while terminal failure commits the session ban before
returning the final error. The ban remains scoped to provider, Key and resolved
conversation ID. Existing provider-specific billing rules are unchanged.

Thinking Guard and Codex content review send `codex-auto-review` through the dedicated Codex
review Key (`kiro_thinking_guard_codex_key_id`), using that Key's configured
graph/chain. Its model rules must accept `codex-auto-review`; aliases remain
local to each node. The source Key's inference fallback does not change the
review Key, model eligibility, or review routing.

Each structured-review node has a complete request budget of
`min(kiro_thinking_guard_timeout_ms, 10000)` milliseconds. The native account
pool counts as one node. Admission, headers, the complete result body, account
or managed-route retries, and retry backoff share this budget. Expiry cancels
the attempt and advances to the next eligible node, even if the ordinary node
policy retries or stops on 504. There is no whole-chain replay or shared timeout
that cuts off later nodes' budgets. Ordinary inference retains its existing
timeouts. A final HTTP failure is returned with its status (and Retry-After for
429), without sending the original request to its inference provider or creating
a content ban. Content-review transport failures never become keyword-based
bans; a validated blocking decision still applies the existing content policy.
Missing configuration or an invalid decision remains fail-closed: content review
returns an error, while Thinking Guard retains its preset response. Review
attempts share one nested Usage record under the dedicated review Key, separate
from the source request's record, including synthetic pre-dispatch failures.

Graph routing applies to the existing supported POST inference, compact and
Guardian endpoints. Model discovery and independently deployed image/other
auxiliary APIs keep their own endpoint contracts; the graph is not an arbitrary
HTTP reverse-proxy map.

WebSocket inference continues to negotiate HTTP before accepting a connection,
so a graph can switch providers using full client history. Upstream-specific
response IDs and encrypted state are not portable across services. Explicit graphs
with enabled external nodes reject `previous_response_id`; callers must provide
replayable history and configure encrypted-content stripping as needed.
Compaction requires a node whose protocol actually supports the compact endpoint.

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
  eviction; they are not a distributed scheduling guarantee. A counter advances
  only when execution reaches its stage and priority group, not during resolution.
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
- Retry streaming failures only before any thinking, text, or tool output is
  forwarded. `continue_after_stream_failure` controls this pre-output retry only.
  The first output commits the node: later failures terminate that stream and
  never start another account, transport, or graph node. Heartbeats and empty
  lifecycle frames do not commit the node.
- Native Kiro Responses refusal deltas retain their policy meaning through the
  native adapter. The adapter suppresses refusal text and preserves accounting
  attached to the terminal refusal. A refusal before output advances to the
  configured successor. If a refusal arrives after genuine output, the active
  stream ends with the refusal and the failed request finalizes the ban evidence.
- Streaming native Kiro with an eligible successor and continuation enabled gets
  20 seconds after admission for native account selection, transport retries, and
  the first output. An upstream headers timeout sends the request to the successor
  without another native headers attempt. Hidden reasoning and heartbeats leave
  the first-output clock running. Requests with thinking explicitly disabled use
  the native upstream deadlines because a fallback model may require reasoning.
  With a busy preferred account, cache-first selection spends at most two
  seconds on affinity before trying other accounts.

## Managed routes inside a node

`managed_routing` is optional. Without it, existing request-model rules and
node-local aliases behave unchanged. When enabled it contains `strategy`
(`weighted`, `ordered`, `round_robin`) and 1–8 `routes`, each with a stable `id`,
`provider`, explicit `model`, `enabled`, and `weight` (0–1,000,000).
Cursor nodes accept `cursor`, `grok` (Grok Build), and `grok_bot`; Antigravity nodes
accept `antigravity`. Cursor pool models are pinned with their transport prefix,
so shared model names never silently select another transport. Node aliases and
inner routing cannot both be configured; the editor asks operators to clear old
aliases explicitly. Changing channel clears the old model.

Outer model matching and node weighting happen first. Inner weights choose a
transport/model only after that node is reached, independently of outer shares.
Each route uses the node retry policy; remaining candidates are visited without
replacement before switching nodes. The total node deadline covers all inner
attempts. Zero-weight/disabled routes are skipped; a node with no active route is
skipped. Per-process bounded round-robin counters separate node and inner route
scheduling. Quota-based routing is not offered by this configuration.

The inspector's “节点内路由” tab supports manual model IDs or on-demand model
catalog discovery from the configured managed service. Catalog reads are bounded,
never fetch account inventories, never expose credentials, and never overwrite
routing edits. Usage `fallback_graph.managed_route` identifies the selected route,
transport, upstream model, weight and strategy.

## Default Grok model

`grok-pool:auto` explicitly permits the Cursor layer to choose among Cursor's
Grok 4.7, Grok Build's Grok 4.7, and Grok Bot's server default. Selection uses the
existing account quota policy: higher remaining allowance bands first, stable
key/session affinity within a band, and no known-exhausted accounts. Key/group
authorization and advertised model eligibility still apply. Provider failures
continue through the remaining eligible transports before the next graph layer.
This route does not promise a particular underlying model or native reasoning
depth. Reasoning levels are best-effort preferences: Cursor/Grok Build receive
them, while Bot runs with server defaults and records the requested controls as
unapplied in Usage diagnostics. Forced key reasoning remains a hard requirement
and excludes Bot. Optional key reasoning defaults are omitted for
the automatic pool. Explicit `grok-bot:default` requests remain strict about
unsupported controls; sampling and structured-output constraints are never
dropped by the automatic pool. Chat conversion preserves client controls and
leaves key defaults to the destination provider.
Hosted tools such as web search are preserved: Bot rejects unsupported tools so
the request can continue through the remaining eligible providers and layers.

New Keys and new Cursor-node inner routes default to `grok-4.7`. Grok Build
sends `grok-4.7`; Cursor resolves it to `grok-4.7-high` (or the selected effort
and fast variant). Grok Bot supports only `grok-bot:default`, with the underlying
model chosen by its server. Named Grok aliases do not select Grok Bot. The earlier
`grok-4.6` names follow the Cursor/Grok Build mappings while request diagnostics retain the
caller model. Account catalog/quota checks use the resolved upstream model too.

Existing saved fallback targets and the runtime fallback model are updated
through the admin API. Changing a target must preserve original-model matching,
weights, timeouts, retries, and unrelated model choices.

## Per-key encrypted history removal

`codex_strip_encrypted_content` defaults to false. When enabled it removes
`encrypted_content` from outbound Responses history and drops opaque reasoning /
compaction checkpoints. Readable reasoning summaries remain assistant text;
function calls, results, and application data inside them are preserved. The
same policy covers HTTP, WebSocket, Guardian, compact, and fallback requests.
Responses are unchanged, so a client can still store returned encrypted history;
the gateway removes it again when this Key replays it. Context that only exists
inside ciphertext cannot be recovered. Original client diagnostics remain intact.

Migration 0109 persists the switch; admin creation, sparse patches, cloning,
authentication cache, local dispatch replicas and restart reads preserve it.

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
requirement. Thinking and tool frames are forwarded as they arrive, preserving
upstream IDs, indices and signatures. Only the empty prelude is buffered (at most
1 MiB / 1,024 events in the shared relay), then released on the first output.
The relay retains no response snapshots or tool queues for cross-node stitching.
Client cancellation drops the stream and releases account leases; a failure after
output stays a failed Usage record, with no synthetic successful completion.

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

## Review and resource checks (2026-09-21)

The attempt template now drops the full model-rule catalog after resolution and
moves the resolved targets into the chain. Each target carries its own optional
node context, so reordering cannot separate an endpoint from its policy. Priority
selection runs when a group receives traffic; skipped stages consume no round-robin
turns. Weighted ordering swaps in place without temporary peer vectors.

Service discovery and inference share the HTTP connection pool, URL joining and
protocol authentication. Chat tool arguments append to typed string buffers rather
than copying the entire prefix for every delta. The adapter enforces its 32 MiB
aggregate limit on raw bytes before SSE parsing, including incomplete frames and
comments, so an unterminated event cannot bypass the bound.

The Key form loads the canvas editor on demand. Canvas rendering, connection
measurement and policy fields are separate modules. Node moves reuse immutable
model catalogs; connection observers respond to topology or actual size changes,
coalesce measurements into animation frames and avoid unchanged state updates.
Service lookup/discovery requests abort on unmount or service change. Catalog
revisions and draft identity checks prevent delayed responses from replacing a
newer saved service or discarding edits made during a save. Invalid
status-code drafts remain visible and block application across tab/node switches.

Local microbenchmarks on 64 nodes with 256 model rules each:

| Operation | Before | After |
| --- | ---: | ---: |
| 100 frontend node moves, median of 7 runs | 445 ms | 0.052 ms |
| 250 backend attempt-input clones, debug build | 193 ms | 0.143 ms |

These measure isolated data operations, not production request latency or RSS.
Reproduce the current frontend benchmark with
`node --expose-gc tests/benchmark-fallback-graph.mjs` from the frontend directory;
its optional module URL can point to a saved pre-change `fallback-graph.ts`.
The Rust comparison is
`cargo test -p llm-access --lib benchmark_attempt_input_clone -- --ignored --nocapture`,
with the repository target and runtime library environment configured.

The main JS bundle fell from 758.15 kB to 736.51 kB; the editor is a separate
25.22 kB on-demand chunk. Browser instrumentation recorded zero connection-port
measurements while editing an ordinary retry interval. Desktop and 390px browser
checks passed, including invalid status draft preservation, model discovery,
weight/alias edits, node moves, cycle rejection, draft reopening and Key submission.
Frontend typecheck/build and 42 routing/Usage tests passed. The 95 affected backend
tests passed serially, as did the manual benchmark and all-targets Clippy for
`llm-access` with `-D warnings`.

The storage/cache/restart/redaction roundtrip also passed against a fresh isolated
schema-only Neon branch (123 seconds). The temporary branch was deleted after use.
Browser checks with delayed responses verified that stale catalog/discovery results
are ignored and newer service drafts survive an in-flight save.

## Editor interactions

Drag an output port onto an input port, or click the two ports with keyboard or
pointer. Reconnecting moves the target stage immediately after its source (or to
the API entry) and reconnects the other stages in their existing order. It never
silently drops stages or creates a cycle. The same operation is available in the
inspector. A deliberate disconnect is an incomplete draft and blocks apply until
all stages are connected again. Native pool cards expose their existing policy
scope and enable/remove/entry controls rather than inactive external-service fields.

The service model catalog stays above selected model forms, with its own 250px
scroll area (240px on mobile), search, selected count, and filtered bulk selection.
Selection respects the 256-model limit and does not overwrite aliases or weights
on existing rules. Switching nodes/services invalidates pending discovery.

Browser acceptance can run against a separate Vite dev server on port 19291:
`PLAYWRIGHT_MODULE=/path/to/playwright/index.mjs node tests/fallback-editor.browser.mjs`
from `apps/llm-access-frontend` (optional `PLAYWRIGHT_EXECUTABLE` and
`FALLBACK_TEST_ORIGIN`). Its service/model responses are intercepted fixtures;
no live Key or shared service is modified.
