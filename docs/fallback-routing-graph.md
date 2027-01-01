# Kiro fallback routing

A Kiro key can use its native pool, an ordered list of managed targets,
or a routing graph. The API normalizes Messages and [Responses](services.md#kiro-responses-api)
before routing. Both transports use the same limits, classifier decisions,
account reservation and retry budget.

Choose a Kiro key under `/console/policy/fallback` or `/console/kiro/keys`, open the routing editor and
select the starting stage. A native node uses that key's Kiro accounts.
Managed targets use Cursor or Grok Build. A custom service requires an
explicit protocol, configured credential and model list. Review routes are
separate. An eligible OpenCode key can be linked to the private Kiro
reviewer for [Thinking Guard](opencode-decision-gateway.md#review-routing).

## Review destinations

In the graph editor, choose a managed or custom destination and open the
review and retry settings. Two independent node policy flags default to false.

| Field | Required decision |
|---|---|
| `allow_moderation_fallback` | Fresh or previously confirmed content denial and the source key's `moderation_fallback_enabled` |
| `allow_thinking_guard_fallback` | Fresh Thinking Guard intervention on a guard-enabled request |

The gateway resolves active nodes against the original request model, removes
the native pool and unapproved destinations, then applies the remaining graph
order, weights, deadlines and retries. With no approved destination it keeps
the local block or preset response. For an existing decision the gateway
checks the stored model confirmation and evaluates the key's current route.
It preserves the original review ID and skips another model review. A ban
kept after separate adjudication overrides an earlier classifier receipt,
including across restarts and concurrent reviews. Manual bans, upstream
policy bans, unconfirmed historical bans, request-only denials, global hard stops,
review errors and nested review hops cannot open this path. These switches
leave review activation and ordinary error routing unchanged. Turning off
new entry scans does not clear earlier session blocks. An existing verified
decision still follows the current key's receiving policy.

For an ordered list, a content denial can reach only Grok Build models
already selected for this key. The shared service supplies credentials and
an endpoint. It cannot add destinations. The internal request pins the Grok
transport even when another provider offers the same model name.
Kiro, Liftgate Claude and the terminal Sol pool cannot receive this handoff.
Key limits and the destination's own quota still apply. If all eligible
receivers fail, their final error ends the request. Convert the list to
a graph to set individual receiving permissions. The per-key review link
opens the [Usage breakdown](usage-request-records.md#content-denial-routing).

The [review pool](kiro-review-pool.md) chooses a classifier. These node
settings govern the separate decision to forward an original request.

## Model families

Use `/console/policy/model-mappings` to preview and edit rules for one
destination at a time. Saving applies all changed destinations together.
Each rule names one family of the original client model and one target.
The gateway resolves a single rule, so mapping Opus to Sonnet does not
change the Fable default. Version numbers, dates and provider prefixes
do not require separate rules.

| Destination | Default without an override | Override |
|---|---|---|
| Liftgate Claude Code | Opus and Fable use latest Opus. Haiku and Sonnet follow their own family. GPT and other models use latest Sonnet. | Follow a Claude family or pin a versioned Claude ID |
| Cursor and saved custom services | Keep the requested model | Pin an exact upstream model ID |

The GPT group includes general, Pro, Mini, Nano, Codex, Sol, Luna, Terra
and Astra. On the graph, a node must already match the original request.
An explicit alias or a managed inner route takes precedence. Native Kiro,
ordered lists of fixed targets and model pricing settings are unchanged.
Graph attempts retain the original model, matched family and upstream ID
in `fallback_graph`.

The private `GET /admin/llm-gateway/fallback-services` response includes
`families`, `model_mappings` and `liftgate.catalog`. Reading this snapshot
does not contact any upstream. Send the original array as `previous` and
the full replacement as `mappings` to
`POST /admin/llm-gateway/fallback-model-mappings`. A stale write returns
HTTP 409. Removing a rule restores its default. Remove a custom service's
rules before deleting the service.

## Terminal Sol pool

An inference key can opt in with `fallback.sol_pool_fallback=true`. The
switch defaults to false and works with both ordered targets and graphs.
A native-only graph stays native-only. A graph with a selected Grok stage
keeps Grok ahead of this final segment. The service never adds a Grok
stage on behalf of this switch.

The last segment runs only after normal admission and a recoverable
failure before visible output. Examples include an upstream 429 or a
service timeout. A gateway quota or concurrency denial, reviewed content
block, session ban, refusal, client disconnect or committed output stops
the request. This segment cannot initiate another managed fallback.
An existing semantic allow is reusable for the same request, keyword hit,
session and current policy. Changed bodies or stale policy cannot reuse it.

Only the concrete `gpt-5.6-sol` model is eligible. Intersect the original
key's authorized routes with the private review pool's ready identities.
Require positive credit above the account floor, a complete catalog
without Claude, Sol access and consent. Recheck eligibility on the hydrated
account. The normal scheduler, account concurrency caps, proxy, RPM window
and cooldowns apply. Fable 5.1 accepts both `claude-fable-5-1` and
`claude-fable-5.1`. This selects neither an older custom Fable 5 profile nor
an unlisted native model. A recognized decimal Claude alias absent from the
native catalog can reach the next configured stage only after the entire
request passes conversion, validation and admission. The skipped native
attempt records each capability check without claiming an upstream send.

Selection reuses [persisted directories](kiro-review-pool.md#directory-lifetime)
and verifies stale parameters on the selected account. If no candidate is ready, a cold
gateway can check at most four unknown, funded accounts authorized for
both keys within a shared three-second window. Concurrent cold starts
serialize and recheck the cache. Viewing the dashboard does no discovery.
The classifier key is never used for inference or billing.

Usage preserves the client's model, the prior failure and the selected
account. `sol_pool_fallback` records pool counts, previous status, whether
a physical send occurred and any skip reason. Only an observed protocol
attempt establishes the mapped Sol model. A busy pool has no inferred send.

## Protected Liftgate handoff

With the service enabled, operational Kiro routing can try Liftgate Claude
Code immediately before the first selected Grok target. Weighted, ordered
and managed selection happens first. The chosen Grok target remains pending.
Only the fixed local Claude Code service accepts this handoff. It uses the
corresponding Messages or Responses protocol. Model selection cannot
change the service, credential, protocol or position in the chain.

The protected handoff accepts a request-scoped content decision. The
`liftgate_keywords_v2` policy reuses the entry scan of user messages and tool
results. An active matcher with no applicable hit approves the request
locally. A hit requires a completed model allow. That decision is reused.
The handoff checks any extra generated tool arguments using the same
matcher and allowlist. Only an in-scope hit can start a separate model
review. Control-only categories such as prompt injection and Thinking
Guard do not trigger this review. Global blocks remain authoritative.
Usage distinguishes `keyword_clear`, `entry_approved`, `handoff_approved`
and `handoff_reused`. It reports scan and model latencies separately.

A Messages tool continuation can carry forward an explicit allow for
unchanged historical tool evidence. The gateway still runs the entry
gate and scans the full argument stream, including overlapping keywords.
Only a successful Liftgate reply with a verified waiting receipt can
supply the next batch. The gateway checks the key and conversation,
project, exact historical prefix, assistant blocks, tool IDs, arguments,
complete textual results batch and current review rules. Only ephemeral
cache markers on content blocks are ignored. A new occurrence of the
same keyword also requires fresh review. Changed history, additional
instructions, multiple distinct keywords, opaque results and Responses
requests retain the full review path on a hit.

The single-use record contains fingerprints and review references. At
most 256 records live in memory for up to ten minutes from the original
allow. A restart or concurrent branch without a record requires a fresh
review on a hit. These records never grant admission to a model. The
shared rolling limit and per-send checks still apply. For a reused
decision, `review_reused` and `review_completed` are true,
`review_attempted` is false and `review_usage_event_id` references the
original review. No synthetic reviewer charge is added.

Screening disabled, empty input, missing or stale rules, a policy change,
a session ban, refusal, timeout or error prevents a protected send. The
admission path revalidates the rule set and session before each retry.
Neither a content rejection nor a Thinking Guard rejection route can use
the protected handoff.

Each physical attempt, including one possible pre-output retry on 502, 503
or 504, consumes a slot in the same rolling 20-start, 60-second budget.
After approval, the gateway may refresh the instance catalog once per 24
hours per process. This read shares that budget. Both pinned IDs and family
selectors must resolve to a listed model. Retries keep the chosen ID.

Before the first successful refresh, the bundled menu offers
`claude-opus-5-6`, `claude-sonnet-5-6` and `claude-haiku-5-5`. After a
successful refresh the instance list is authoritative. Missing targets skip
the node with `model_unavailable`. A failed refresh keeps the last good menu
except for Fable, which requires a fresh listing. An incoming Fable request
still follows Opus by default. Spellings such as `Opus5.6`, `Claude Opus 5.6`
and `claude-opus-5-6` share one family while Usage retains the input name.
Kiro independently checks each account's native catalog.
The configured shared limiter fails closed. A full window skips the service
without queuing a start. Usage includes the review under `liftgate.review`,
the intended selection under `liftgate.mapping`, the
per-attempt reservation under `liftgate_admission` and physical sends in
`protocol_attempts`. A rejected reservation has no upstream send.
An explicit busy Claude Code instance or an unmatched tool result is recorded
in `liftgate_failure`, including SSE errors after HTTP 200. Neither starts a
second attempt on that instance. Output already sent is never replayed.
The pending target remains subject to the existing global stops.

### Claude Code recovery and Usage

A completed client response can issue tool calls. The gateway records the
final provider, model and Usage ID against digests of the visible calls,
their normalized arguments and their owner. The owner includes the API key
identity and available conversation and project identifiers. The local index
has 32,768 slots and a 24-hour lifetime. When Valkey is configured, gateway
generations exchange the same metadata under this lifetime. Conflicting
claims disable the binding. A self-contained transcript without a known issuer
keeps its source marked unknown. Partial batches, conflicting owners and mixed
origins cannot claim native continuation.

After approval the gateway generates a fresh recovery ID and sends scoped
metadata only to the fixed loopback instance. Client headers in the
`x-lg-` namespace are discarded. A matching response receipt is projected
onto `liftgate_recovery` in the physical attempt. Unknown fields are dropped.
The projected record omits credential material, the owning digest, paths,
message text, tool arguments and images.

| Stage | What the receipt proves |
| --- | --- |
| P0 | The service matched a live tool turn. |
| P1 | A warm prefix or a verified native checkpoint matched. Only the delta is delivered. |
| P2 | A new session loads a private history export or a paired tool batch. Check both the method and acknowledgement. Fragment reads require an additional final confirmation. |
| P3 | The handoff failed. The selected fallback can run subject to its existing policy. |
| fresh | This was an ordinary new session. |

For a P3 attempt, `failed_stage` identifies the interrupted step. A missing
receipt leaves CLI submission unconfirmed. A timeout after dispatch, a broken
body or a verified receipt prevents another start on the same node. The
remaining graph preserves global blocking and the existing output boundary.
An ordinary HTTP failure before acceptance still follows the retry policy.

Liftgate prefers the last complete assistant answer as the boundary for a
native transcript fork. It submits only the remaining messages. Original
normalized messages identify the next prefix even when the outgoing copy
omits older images. On a cold start, the default 128 KiB paste threshold
leaves space before the terminal's 1 MiB hard limit. Large inputs without a
usable boundary can use an acknowledged, session-scoped reader. A missing
fork confirmation prevents submission of a partial conversation.

The recovery panel in Usage shows the original and target model, protocol,
normalized prompt budget, submitted input, history size and acknowledgement,
image counts and sizes, pruning reason and file state. Match the anonymous
session reference, prefix length, delta length and reader calls across
attempts. An SSE receipt can precede the first model output. Usage marks
first public summary and body timings measured at the relay separately
from events recorded by Liftgate. Empty or signed-only blocks contribute no
summary. Summary events reflect available public blocks. They may arrive
close to the answer. The interactive CLI does not guarantee per-token
updates. A source link is shown only for a recorded earlier Usage ID. The original request snapshot remains
visible when the operator fetches the current state from Liftgate.

## Accounting

Each parent request owns one usage record. Attempts retain their provider,
model, account, failures and pricing inputs. Charge each account's actual
usage once. Quota and public traffic counters see a single request.
The public Responses endpoint records the bytes handed to its consumer
after protocol conversion. A dropped stream keeps any usage already observed.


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
- Kiro Generate and Responses keep terminal native refusals separate from
  synchronous gateway moderation. When key policy allows retries, a Claude
  refusal before output or tool execution can try two distinct models on
  the same account. First prefer its configured Claude target. Then consider
  verified recommendations and the account's remaining eligible Claude models.
  Implicit targets cannot increase the tier or known rate multiplier.
  Each send uses the same account RPM budget. Usage stores the reason,
  source and target, result and actual protocol. The existing graph handles
  any eligible successor after local attempts. Committed output, tool use and
  global blocks still prevent replay.
- Streaming native Kiro with an eligible successor and continuation enabled gets
  20 seconds after admission for native account selection, transport retries, and
  the first output. An upstream headers timeout sends the request to the successor
  without another native headers attempt. Hidden reasoning and heartbeats leave
  the first-output clock running. Requests with thinking explicitly disabled use
  the native upstream deadlines because a fallback model may require reasoning.
  With a busy preferred account, cache-first selection spends at most two
  seconds on affinity before trying other accounts.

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

## Read a Kiro request trace

Start at `routing_diagnostics_json.request_chain.attempts`. Each element
represents a provider attempt with its own status and diagnostics. The parent
status reflects the final response. Read the native attempt's diagnostics for
account history, even if the final account identifies an external adapter.

- `kiro_catalog_discovery.checks` contains preliminary lookups for an unknown
  model. These lookups do not send inference traffic.
- `kiro_cache_routing.attempts` lists account selections in order. Each
  selection identifies the account, requested route model and, when checked,
  the upstream model. `fallback_reason` describes the affinity decision.
  `exit_reason` describes why the selected account could not continue.
- `capability` distinguishes `listed`, `not_listed`, `discovery_failed`,
  `not_checked` and `not_applicable`. A catalog miss skips inference on that
  account. It does not establish that an inference request would return 404.
- An older synthetic attempt may lack account history. Never infer its
  account from the final fallback target or count it as another request.

For Thinking Guard, correlate the source and reviewer by `review_id`.
A failed review with a synthetic response can have HTTP 200 on the source.
Check `review_completed` and `review_failure_kind` before counting a verdict.
The presence of an OpenCode attempt alone does not establish that it made
the final decision.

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
The graph supports HTTP Responses, Messages and Chat Completions.
Thinking and tool frames are forwarded as they arrive, preserving
upstream IDs, indices and signatures. Only the empty prelude is buffered (at most
1 MiB / 1,024 events in the shared relay), then released on the first output.
The relay retains no response snapshots or tool queues for cross-node stitching.
Client cancellation drops the stream and releases account leases; a failure after
output stays a failed Usage record, with no synthetic successful completion.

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
