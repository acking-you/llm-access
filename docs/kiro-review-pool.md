# Kiro review pool

Open `/console/policy/review-pool` in the embedded console. Configure a
private, active Kiro review key under runtime settings first. The switch
applies to synchronous content review and Thinking Guard. Each business key
still controls its own screening and guard. The background moderation
review service is separate.

## Membership

The gateway uses only the selected reviewer's authorized, schedulable Kiro
routes. It deduplicates routing identities and respects the strictest shared
limits. No account bindings, groups, proxies or inference routes change.

* A member needs positive, known credit above its configured floor, a
  complete account catalog with no Claude family entries and an available
  model in the configured order. A denied individual Claude request, an
  alias or another account's catalog cannot establish membership.
* Membership follows the latest complete directory. An expired parameter
  cache keeps its candidate evidence. When no member is ready a cold review
  can check up to four unknown accounts for up to three seconds.
  Use the catalog button to check the remaining candidates. Refreshing
  skips unfunded accounts, uses each account's configured proxy and holds
  its normal concurrency permit. At most four pool discovery calls run at
  once. A failed lookup does not grant membership.
* Pick the first concrete ID with available members across all confirmed
  catalogs, then use normal low-load scheduling, cooldowns, concurrency
  permits and per-account RPM. The gateway checks membership again just
  before sending. A general-model review spends regular inference credit.
  Each attempt has an independently recorded model, account and protocol.

## Directory lifetime

The gateway first looks in memory. Missing identities load together from
Valkey and then from the latest PostgreSQL observations. One cold load
serves simultaneous requests, the Sol fallback and the review dashboard.
The primary also warms eligible identities on startup without loading
credentials or contacting Kiro. Valkey retains entries for 36 hours.
A background restore has six seconds overall and up to 750 ms per Valkey
read or backfill. On-demand restores retain a one-second deadline including
lock contention and 120 ms per cache operation. If a read times out the
gateway uses PostgreSQL directly without waiting for a write to the same
unavailable cache. A page of up to 200 ordinary entries takes one pipeline.
The read budget covers 64 maximum-size rows plus their truncation markers.
Only larger values need a second whole-row read.

Database fills and live updates compare versions before replacing an entry.
A cold batch checks current versions in one PostgreSQL query. Only missing
and changed entries transfer catalog payloads. This repairs a missed Valkey
write after a commit. If that check fails, the shared inventory can still
nominate candidates, with on-demand confirmation before use. Warm requests
do not read either service to select from a loaded directory.

Only a successful, nonempty final page sequence replaces a directory.
The account, identity digest, endpoint, region and profile must match.
The optional compressed metadata is limited to 24 KiB packed and 128 KiB
decoded. The reader checks the IDs, Claude membership and restrictions
against the projection. Missing, old or damaged metadata requires a lookup
for the selected account before sending content. A newer directory replaces
the old schema even when the model name stays the same. Model-specific
rejections keep their remaining 180-second cooldown across restarts.

With `LLM_ACCESS_KIRO_CATALOG_ROTATION=1`, the primary staggers one check
per eligible identity between 00:00 and 00:30 UTC+8. A busy slot is skipped.
The gate requires zero active requests and at most four recent starts.
The last directory covers the next complete window (24.5 hours). Later
traffic refreshes the selected account on demand. The private Claude access
refresh endpoint takes up to 12 names and an optional `force: true`.
This bypasses a recent directory while retaining credit, concurrency, proxy,
cooldown and RPM checks. Overlapping lookups share the same result.

In Usage, `kiro_cache_routing.catalog_selection` contains bounded preselection counts.
Every retained attempt can include catalog origin, age, parameter readiness,
process hit and the outcome of an on-demand refresh. The counts describe
identities. Only the protocol timeline measures actual model sends.
Accounts skipped before dispatch have an exact count and up to 12 examples.
The timeline still includes every attempted account.

## Choosing the initial model

The console shows release dates, total and active parameters when published,
and links to benchmark snapshots. Prefer a stronger result in a comparable
evaluation. Use release date and published parameter scale as additional
evidence. The July [GPT‑5.6 release](https://openai.com/index/gpt-5-6/)
does not specify parameter counts. Its [Artificial Analysis comparison](https://artificialanalysis.ai/articles/gpt-5-6-has-landed)
scores Sol, Terra and Luna at 59, 55 and 51 at maximum reasoning. The
[open-weight comparison](https://artificialanalysis.ai/articles/minimax-m2-5-everything-you-need-to-know)
places GLM-5 above MiniMax M2.5 and DeepSeek V3.2. For the latter tie the
newer MiniMax release comes first. Scores from different index versions
are approximate guides. Actual Kiro reasoning settings and structured
review quality can differ. Run the synthetic checks before relying on a
new order. Changes take effect after saving and reading back the policy.

## Live review window

Keyword screening and the content reviewer use the same four most recent
nonempty user or tool envelopes. Each Messages envelope can contain several
blocks. Long tool chains retain the last user instruction and three recent
results. Trusted roles, opaque attachments and old conversation anchors
do not fill the window. Up to two generated calls from the last eight
normalized items supply additional tool evidence. A keyword hit still
requires a model decision and includes matched context. The review report
records `recent_message_limit`.

Existing session blocks, independent Thinking Guard checks and verification
of untrusted tool history on Liftgate handoffs remain in force. The window
does not edit the inference request or stored history.

## Decision and failure paths

A valid typed decision ends the review. An unavailable pool, exhausted
capacity, transport failure or timeout returns to the original chain.
Content uses the native Kiro permission classifier. Thinking Guard uses
[the optional OpenCode decision service](opencode-decision-gateway.md)
followed by the native classifier according to its existing policy. Failure
to parse a decision, a refusal, truncation, unexpected tool use or an
accounting failure cannot authorize generation. The request runs under
the same global admission across reviewers. [Review destinations](fallback-routing-graph.md#review-destinations)
are independent of the pool order.

## Admin API and Usage

All operations require the existing private admin path and credentials.

| Method and path under `/admin/llm-gateway` | Effect |
|---|---|
| GET `/review-pool` | Read the policy, account membership, balance and availability snapshot without calling a model. |
| POST `/review-pool/refresh?offset=0` | Refresh a page of up to 24 identities. Continue with `next_offset` until null. |
| POST `/review-pool` | Submit `reviewer_id`, `enabled`, `expected` (current policy or null) and `policy` with 1–24 unique ordered `models`. Reload after a conflict. |
| POST `/review-pool/sample` | JSON string `"content"`, `"thinking_guard"` or `"identity"`. Fixed examples only, at most one model send, no retry or secondary reviewer. |

The source Usage event can contain both `content_review` and
`kiro_thinking_guard`. Correlate each by `review_id`,
`review_usage_event_id` and `review_pool.usage_event_id`. The pool trace
includes candidate counts, ready models, chosen rank, physical sends,
latency and the reason for returning to the original chain. A separate
`review_fallback` records the trigger and eligible or excluded destinations.
Count a verdict only when review completion and the typed outcome confirm
it. Inspect the individual reviewer event for its own billing.
Synthetic checks carry `review_sample: true`.

Migration 129 adds a nullable `kiro_review_policy` to the key route table.
The previous fallback JSON remains readable by older provider services.
Node permissions include the destination identity, so a legacy writer
changing the target cannot silently reuse an existing approval. Upgrading
leaves the pool disabled and existing routes unchanged. To revert to the
original reviewer order, disable the pool and save. Preserve the optional
column on binary rollback.
