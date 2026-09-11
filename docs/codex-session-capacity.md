# Codex account session capacity

For identity mapping, routing precedence, diagrams, and diagnostic examples,
see [Codex 会话身份映射与账号路由](codex-identity-routing.md).

Configure each account in **Codex accounts → account settings → 会话容量**.
The default is **five root sessions per 600 seconds**, with bounded subagent
mounting enabled. Set `max_root_sessions: 0` to explicitly disable admission.
Migration 83 updates missing policies and policies exactly equal to the old
disabled default (`0 / 600 / false / 8 / 32`); customized policies are retained.
This is a one-time backfill, so a subsequent explicit opt-out stays disabled.

```http
PATCH /admin/llm-gateway/accounts/example
Content-Type: application/json

{
  "session_capacity": {
    "max_root_sessions": 5,
    "window_seconds": 600,
    "subagent_fallback_enabled": true,
    "max_children_per_root": 8,
    "max_new_children_per_window": 32
  }
}
```

`session_capacity` replaces the complete policy object. The console submits
all five fields. A zero root limit disables new admission; existing mapped
conversations retain their identities while their bindings remain available.
Account aliases share state by the same upstream identity used for RPM. Known
aliases use the stricter enabled policy, including the longer rolling window.

## Admission and continuation

1. Try normal routes, respecting account affinity, health, concurrency, pacing,
   RPM, and the root-session window. An existing root or a native child of it
   consumes no additional root position.
2. New standalone conversations use subagent fallback by default. Within the
   selected account, attach beneath an existing root belonging to the same
   gateway key, choosing the root with fewer live mounts, then the least
   recently used root. Once the account has no child capacity left, return a
   local 429 with `session_subagents_full` (or the specific rolling child limit)
   instead of opening another root.
3. The new conversation gets an independent, stable thread ID and independent
   input/response history. Its root session and default prompt cache key are
   shared with its host. Native descendants keep their immediate parent tree.
   Internal review/compaction requests are not converted into ordinary children.
4. If RPM or all permitted root/child capacities are exhausted, return a local
   429 with `Retry-After`. Upstream cooldowns and retry policy still apply.

IDs use a deterministic account/key namespace even when capacity admission is disabled. Headers, flat client metadata,
and serialized turn metadata use the same projection. The client's logical
identity continues to own moderation, session rejection, and local affinity.
Echoed protocol identifiers are restored without rewriting model text or
server response IDs.

The projection also covers context-window and Guardian source-thread IDs and
the typed `input[].internal_chat_message_metadata_passthrough.turn_id`
references. Full turn metadata remains in the JSON body; compatibility headers
omit `tool_namespaces_info` and escape non-ASCII characters, matching Codex core.
Compact writes the mapped cache key and input references into its supported
body fields without adding `client_metadata`.

An explicit cache partition distinct from the client root (for example,
`guardian-v2:<parent-thread>`) receives a separate deterministic account/key
namespace. It stays stable across classifier threads on that account and does
not consume another root position. Ordinary children still share the host's
default cache. Responses Lite prefix IDs use the final mapped **thread**, not
the root or cache key; incremental WebSocket continuations retain their delta
without another prefix. Replay item IDs with non-empty prefixes are preserved
on both transports, including encrypted compaction checkpoints; only legacy
unprefixed IDs are removed on non-Azure routes.

An uncommitted reservation is released on cancellation or local preflight
failure. Once an upstream attempt starts, its root remains in the exposure
ledger even if that request fails. Child traffic refreshes the root's exposure
window. Active requests and open mapped WebSockets pin their root positions;
they are never evicted to admit a new root.

WebSocket admission happens on the first Responses frame,
before opening the upstream connection. The resulting connection stays on
the selected account/thread. Each frame reserves RPM separately. WebSocket
`previous_response_id` requests use the account that actually emitted that
response, rather than the last account used by the logical conversation.
Within a connection the response must also belong to its admitted thread.
Native HTTP retains the upstream contract: it rejects `previous_response_id`
and expects full history. Both streamed and collected HTTP Responses record
response ownership and restore echoed identity fields.
Unknown continuation bindings return `session_continuation_unbound` (409);
the client must supply full history. Existing continuation IDs are never
silently cleared or sent to another account.

Ordinary bindings are retained for up to 24 hours of inactivity; active leases are
retained until released. Known response IDs expire 24 hours after observation.
The exposure ledger also retains 24 hours so increasing a configured window does not forget recent
starts. This state, like RPM, is process-local and resets on restart. It does
not coordinate multiple independently running API processes. Enabling admission
starts tracking new requests; it does not reconstruct previously untracked
sessions from Usage. Clients in an enabled pool must provide a stable session
identity; missing identity returns `session_identity_required` (400).

## Internal review sessions

Internal structured reviews retain their own reviewer thread, source root and
parent identity, parent-scoped prompt cache, account binding, response ownership,
and active session lease. They use a separate binding class and do not consume
ordinary root reservations, root exposure, native/mounted child counts, or new
child allowance. Review traffic never refreshes or pins an ordinary root's
exposure window, including when the same key and logical root are used for both.
Consequently, a full ordinary root window cannot prevent an internal review from
starting. An allowed source request still goes through its normal admission.

Only the private typed context created after authenticating the configured
review key selects this class. Public requests using that key, the
`codex-auto-review` model name, or Guardian metadata remain ordinary requests.
Review calls still obey key/account concurrency, pacing, configured RPM policy,
upstream cooldowns, and the exclusion of an account held by the source WebSocket.
This exemption changes local gateway accounting, not upstream capacity.

Each account identity retains at most 1,024 review bindings and up to 128 recent
response IDs per binding. Idle bindings expire one hour after their last upstream
start. New bindings evict the oldest idle review when needed; active leases are
never evicted. If all review bindings are active, routing tries other eligible
accounts and reports
`review_sessions_full` only when the review cache itself has no capacity.
Review identity bookkeeping remains enabled when ordinary root admission is
disabled. All counters except `in_flight` exclude review bindings; `in_flight`
includes their active leases.

## Observability

Usage details show the selection sequence and final client/account identities:

- `codex_session_events`: account skips, normal admissions, mounts, reuse, retry reasons/status,
  per-attempt identity field mappings, removed foreign sticky-routing tokens, and
  terminal capacity rejection (bounded to 64 steps).
- `codex_identity_projection`: final identity projection, prior account, whether
  the account changed, and whether foreign turn state was removed.
- `codex_session_capacity`: the final selected assignment, admission limits,
  `session_class` (`ordinary` or `internal_review`), and child-capacity snapshot.
  Internal reviews record the `internal_review` admission decision.
- `codex_account_capacity`: account capacity at request start, including the
  current RPM reservation, even when root admission is disabled.

The timeline labels recorded normal/fallback phases, explains capacity and
continuation rejections, and shows root/child occupancy and suggested waits.
Admission does not imply upstream success; the HTTP/stream outcome remains
the request's result. Identity summaries do not require full body logging.
Other transformed fields are available in the headers and body inspectors;
ordinary successful requests retain full bodies only when the key enables
full request logging.

The account inventory and account editor poll a small runtime endpoint every
five seconds while visible:

```http
POST /admin/llm-gateway/accounts/runtime
Content-Type: application/json

{"account_names":["example"]}
```

The admin-authenticated response contains RPM occupancy/limit/wait, account
concurrency, pacing wait, account cooldown, root occupancy/reservations,
  mounted/native child counts, remaining subagent slots, new mounts in the configured window, the effective
policy, a snapshot timestamp, and the process instance ID/uptime. It reads the
same in-memory state used for admission, without querying usage analytics.
Load account inventory/details before polling; unknown names are omitted.
The console keeps a visibly stale snapshot when refreshing fails.
Its freshness line also shows the process instance and uptime to make counter
resets on API restarts visible. These are gateway admission counters, not a
measurement of undisclosed upstream session limits.

Subagent overflow follows the ordinary Codex `collab_spawn` / `thread_spawn`
wire shape. Local integration tests verify routing, isolation, identity
projection, and continuation behavior against HTTP and WebSocket mocks.
Whether the upstream applies the same session accounting to gateway-created
children as to native children requires observing real upstream traffic; this
feature does not promise additional server-side quota.

## Key routing and RPM exemptions

Fallback stays inside the key's configured route scope. An `auto` key bound to
an account group containing one account has only one candidate. Expand that
group to allow failover to additional accounts; ordinary affinity is a preference,
not an exclusive account constraint. Usage shows the resolved candidate count.

**Codex Keys → edit → 账号 RPM 豁免** controls `codex_account_rpm_exempt`, default
`false`. Administrators may patch this boolean for dedicated review keys. The
policy follows the authenticated key, not the client-supplied model name.
An exempt request bypasses local account RPM checks and creates no account RPM
reservation, including HTTP retries and every WebSocket frame. Concurrency,
pacing, session capacity, upstream limits, moderation, tokens, and Usage remain
enforced/recorded. Runtime account RPM continues to reflect actual non-exempt
starts; Usage labels exempt requests and their unchanged account snapshots.

Recoverable HTTP errors and buffered-response read failures can fail over before
any downstream output. With another distinct account available, HTTP/SSE 503
prefers that account; bounded same-account overload retries remain when the
candidate pool has no alternative. WebSocket first-frame handshake/send failures
also retry eligible accounts before forwarding a response. Established WebSocket
continuations retain their response owner, and emitted responses are never replayed.

Each attempt projects from the original client request. The opaque
`x-codex-turn-state` token is not UUID-mapped: a bounded process-local LRU stores
hashed token ownership, so a token from another account is removed from both
headers and frame metadata. Ownership survives subsequent calls in the same turn,
where Codex may continue sending the original token. Token values are not included
in the identity summary. This cache, like the other routing state, resets on restart.
