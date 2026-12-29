# Services and provider behavior

See the [crate map](architecture.md) for source ownership, [development](development.md)
for the isolated CI database and [operations](operations.md) for release rules.
The workspace pins the MIT-licensed `StaticFlow-AI/jieba-rs` snapshot used by moderation.

## Cloud Service Topology

| Binary / Unit | Default Bind | Responsibility |
|---|---|---|
| `llm-access` (`llm-access.service`) | `127.0.0.1:19080` | Kiro gateway, shared `/admin/llm-gateway*` & `/admin/kiro-gateway*`, Neon control plane, Valkey request cache, background status refreshers, hot usage journal producer |
| `llm-access-usage-worker` (`llm-access-usage-worker.service`) | `127.0.0.1:19081` | Sealed journal consumer, local active DuckDB + JuiceFS archived DuckDB segments, packed detail blobs, usage query endpoints |
| `llm-access-opencode-gateway` (`llm-access-opencode.service`) | `127.0.0.1:19085` | Typed OpenCode decision gateway (`jev-1.13-free`) for Kiro Thinking Guard review + `/admin/opencode-gateway*` (see [docs/opencode-decision-gateway.md](opencode-decision-gateway.md)) |
| `llm-access-cursor` (`llm-access-cursor.service`) | `127.0.0.1:19090` | Cursor and Grok Build data plane (`/api/cursor-gateway/v1/*`) + `/admin/cursor-gateway*` |
| `llm-access-monitor` (`llm-access-monitor.service`) | `127.0.0.1:19092` | Standalone Linux `/proc` + cgroup v2 + PSI + JuiceFS sampler backed by SQLite WAL |
| `llm-access-oauth` (`llm-access-oauth.service`) | `127.0.0.1:19194` | Loopback manager for Cursor and Grok Build |
| `llm-access-ai-review` (`sf-ai-review`, local tmux) | `127.0.0.1:19190` | Local AI review workspace backend proxied through `apps/llm-access-frontend` |

## Kiro Responses API

Send `POST /v1/responses` with the same Kiro API key used for Messages.
The public Base URL (`/api/llm-gateway/v1`) and the `/api/kiro-gateway/v1`
and `/api/llm-access/v1` aliases accept `POST /messages` and `POST /responses`.
Each also supports `GET /models` and `POST /messages/count_tokens` without
a key. Root `GET /v1/models` returns the authenticated key’s model catalog.

```bash
curl -sS http://127.0.0.1:19080/v1/responses \
  -H "Authorization: Bearer $KIRO_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"claude-sonnet-4-6","input":"Reply with OK","store":false}'
```

Use a string or a list of input items, including the history needed for
follow-up turns. Function definitions and results, optional instructions,
reasoning effort, output format and `max_output_tokens` are translated
before the request enters the Kiro pipeline. Set `stream` to `true` and
use `curl -N` for named SSE events. The final event is `response.completed`,
`response.incomplete` or `response.failed`. An interrupted upstream stream
cannot produce a successful completion.

Upstream transport and system field support are separate account capabilities.
Each compiler sends dedicated instructions only when permitted. Otherwise it
retains the instruction and acknowledgement in the initial history. Usage
records the placement under `kiro_reasoning.instruction_placement` without recording
instruction text in the routing diagnostics.

This endpoint is stateless. Omit `store` or set it to `false`. The API
rejects server-side conversation references, stored prompts, background
execution and `previous_response_id` with HTTP 400. Keep history on the
client. Key limits and usage apply to the entire request, including retries.

## Kiro protocol tracing

The public format and the upstream format are independent. For example,
a Messages request may use Kiro Responses, and a Responses request may
use Generate. Account capabilities and runtime policy select the compiler.
A same-account transport retry reuses the frozen request. An account or
model change resolves a new plan. Generate compatibility padding stays
inside that compiler. Both paths preserve paired tool calls and outputs,
media, sealed reasoning and session identity.

Usage records `client_protocol` in `routing_diagnostics_json`. For each
`request_chain.attempts[]` entry, inspect its own `routing_diagnostics_json`.
Direct calls use the root diagnostics. `protocol_attempts[]` lists physical
sends in order, including retries on the same account. `upstream_protocol`
is the last recorded protocol in that layer. The per-send `attempt` number
starts at one. Each row records the encoder, fixed endpoint, scope,
account, model, start time and result through HTTP headers. An HTTP 200
can still end with a refusal, an incomplete stream or a tool failure.
The enclosing attempt holds that final result and the fallback reason.

A catalog check, capacity skip or cancelled selection before dispatch
does not create a send. An explicit empty list means no send was observed.
Missing data in older records remains unknown. A managed hop describes
the request sent to that service. Its own Usage can describe later hops.
The [review pool](kiro-review-pool.md) attaches its selection and physical attempts to the source review.
The independent review records include OpenCode Decisions and the native
review attempts in `review_kiro_attempts`. No headers, query parameters,
tool arguments or prompt text are copied into the protocol trace.
Each layer retains up to 512 sends and reports any earlier omissions in
`protocol_attempts_omitted`.

## Kiro session identity and cache routing

Kiro preserves IDE conversation and root IDs, including `sess_<uuid>` and
opaque IDs up to 128 UTF-16 code units. New conversations use `sess_<uuid>`;
oversized or control-character IDs are deterministically encoded. Existing
Messages, Chat and Responses conversion paths retain common session headers,
metadata, conversation/thread IDs and parent/root lineage. A shared user ID or
prompt-cache key is not treated as a conversation ID. Requests without an ID
can recover a unique completed-history anchor; ambiguous histories start a
new conversation. Native retries preserve the original leaf and root IDs.

Account ownership is scoped by API key, root conversation and model, and is
reserved before dispatch. Short contention on the owner is queued before
account fallback; otherwise the longest known warm prefix precedes cold
selection, within configured model/account-group preferences. MCP searches
may reuse the owner but cannot overwrite it. Prefix evidence is scoped by
account identity and actual model, includes the transmitted system prompt,
and is a local estimate rather than proof of an upstream cache hit.

When the existing request-cache Valkey configuration is present, ownership,
lineage and completed-history anchors use shared storage with atomic ownership
updates. Without it, state remains process-local. Defaults are 4,096 local
records and a six-hour TTL, configurable through
`LLM_ACCESS_KIRO_SESSION_AFFINITY_MAX_ENTRIES` and
`LLM_ACCESS_KIRO_SESSION_AFFINITY_TTL_SECONDS`.
`LLM_ACCESS_KIRO_AFFINITY_WAIT_MS` controls the affinity wait (default 30,000 ms,
range 1–300,000); cold-pool admission has the same bounded wait separately.

Usage retains key-scoped session fingerprints, source, branch status,
ownership decisions, previous/selected accounts, waits, fallback causes,
estimated warm-prefix tokens and persistence errors even with full request
logging disabled. The console displays this evidence for individual attempts
inside a consolidated fallback request. Actual provider cache counters and
credits retain their existing separate Usage fields.

The standalone [`llm-access-oauth`](../crates/llm-access-oauth/README.md) binary
provides Grok Build device authorization, Cursor remote link authorization,
quota inspection, and atomic OAuth/account replacement with an embedded Web UI.

## Cursor Responses interoperability

Cursor's Messages-to-Responses converter reports inclusive `input_tokens`
(ordinary input plus cache reads and writes), with separate
`input_tokens_details.cached_tokens` and `cache_write_tokens` counters.
`total_tokens` is input plus output, without counting cache tokens twice.
Streaming and non-streaming responses use the same conversion.

Usage is captured from Cursor's real `TurnEnded` **before** a same-update
client-tool handoff can finalize the response. Buffered and live paths share
the same optional-counter model; an explicit zero replaces any estimate, and
an absent counter never becomes a cache miss. A native MCP handoff must still
return immediately: waiting for the final upstream turn while Cursor is
waiting for a client tool result would deadlock.

Successful native Cursor requests return input, cache and output counters on
both Responses and Messages. Reported values, including explicit zeroes, take
precedence. Missing input/output use local prompt/output estimates. Missing
cache reads use the key's optional `cursor_cache_hit_rate_bps` (0–10000,
default 0); missing cache writes and reasoning default to zero. Wire
`usage.estimation` marks each filled field, so an estimate is never presented
as a measurement. Grok keeps its upstream usage and ignores this policy.

The same counts enter successful Cursor usage records and rollups. Raw optional
upstream counters remain in `cursor_usage`; `cursor_usage_accounting` and
`cursor_usage_estimation` retain resolved counts and provenance. `usage_missing`
continues to identify missing upstream input/output or cache breakdowns, even
when estimated accounting is available. Failed requests do not acquire token
estimates, and historical records remain unchanged. The source key carries the
configured estimation rate through internal fallback hops.

The model catalog advertises Cursor's hosted web search via
`supports_backend_search: true`. Responses clients must request
`{"type":"web_search"}` in `tools` to enable it; a custom function with that
name stays client-owned. Grok catalog entries retain their model-specific
search support. Hosted calls use Responses search lifecycle/output items and
can be replayed in subsequent requests.

## Optional Grok reset service

Grok reset inventory and redemption are disabled by default. To opt in, start
the separately installed browser verification service and configure the Cursor
process with `CCP_GROK_RESET_ENABLED=true` and
`CCP_GROK_CLEARANCE_SOLVER_URL=http://127.0.0.1:8191/v1`. A solver URL or an
account's automatic-reset policy alone does not enable browser work.

Before any browser or reset request, all accounts share one lightweight
`GET /health` check (three-second deadline). A missing/misconfigured service,
failed health check, or failed browser verification latches the process-wide
reset state to `unavailable`. There is no timed retry: restore the solver and
restart the Cursor process to check again. The dedicated automatic-reset loop
exits when disabled/unavailable; ordinary identity, model, and allowance
refreshes continue without reset inventory calls. Redemption is never retried
automatically after submission.

The authenticated `GET /admin/cursor-gateway/grok-reset/status` endpoint returns
`state`, `callable`, and a sanitized `message`. Inventory responses also include
this as `reset_service`; disabled/unavailable inventory has
`available_count: null` and no cards, rather than reporting an empty upstream
inventory as a successful read. The console displays the state and disables
redemption. Manual redemption returns HTTP 503 when the service is disabled or
unavailable. This state only describes reset preparation, not account health
or a guarantee that the upstream will accept a card.
