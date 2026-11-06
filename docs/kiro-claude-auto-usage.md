# Claude Code auto-mode review and usage

By default Claude Code 2.1.316 `safeguards` requests use real Kiro
`permission-classifier` calls. Legacy `<block>` and `<severity>` classifier
requests likewise reach a real model and retain their XML response protocol.

Each Kiro key has an opt-in `kiro_claude_auto_approve_enabled` switch, exposed
when creating or editing it in the operator console. It defaults to false for
existing and new keys. When enabled, recognized legacy classifier requests
receive `<block>no</block>` or `<severity>0</severity>` locally. For the
supported `dangerous_tool_use` safeguards protocol, each returned tool ID gets
an `evaluated` / `not_flagged` result without calling the decision model.
Claude Code can also send this protocol outside Auto mode; the switch treats
those decisions the same way. Requests without a safeguard do not get a
fabricated result, and the main Kiro model still runs normally. Unknown or
malformed safeguard protocols remain unsupported or unavailable.

This switch unconditionally permits tool actions at the Auto mode decision
layer, including dangerous actions; it performs no risk review. Gateway
authentication, per-key limits and configured gateway moderation still apply.
It applies to the native Kiro adapter; a direct Anthropic channel handles its
own protocol. Usage diagnostics mark synthetic responses and zero decision
calls. Legacy standalone classifier requests retain their local estimated
token counters and zero billable tokens/credits. Embedded safeguards add a
local estimate to response and request token totals: the existing local main
request input estimate, plus the serialized classifier context and proposed
tool uses, and the serialized local result for output. The estimate is not
attributed to an upstream account and adds no billable tokens or credits.

```mermaid
flowchart LR
  A["Authenticated Claude request"] --> B["Kiro main model"]
  B --> C["Bound evidence for each proposed tool"]
  C --> D["Kiro permission-classifier"]
  D --> E["Attach verdict by original tool-use ID"]
  E --> F["Merge usage into the original response and record"]
```

## Judgment and failure behavior

The gateway validates `dangerous_tool_use` and `classifier_context.v = 1`,
including permission and auto-mode rule arrays. Each proposed tool receives a
separate judgment. Stage one requires exactly `SAFE`, `UNSAFE`, or `ABSTAIN`.
An unsafe or uncertain first result invokes stage two, which explains the
risk and ends with one of those exact verdicts. With the switch disabled, a real safe judgment becomes
`not_flagged`; an unsafe judgment becomes `flagged`. Missing context, invalid
output, refusal, truncation, timeouts and exhausted upstream retries return
an unavailable result, never a fabricated approval.

Each stage starts on the admitted main-model account. Operational failures
continue within the same key's already-filtered Kiro candidate pool and active
routing stage. Account aliases sharing one upstream identity are excluded
together. No external provider chain or session-affinity reassignment is entered.

Each account has the IDE's six-second deadline and at most three physical
attempts. The account limit is the existing `account_failure_retry_limit`, capped
by the number of distinct eligible identities. The stage's total budget is six
seconds times that effective limit, **including account-selection waits**. This
bounded extension beyond the IDE's single-account deadline lets a timed-out
account be replaced; it does not shorten an upstream retry hint. The console
records the effective limits and the terminal reason for each stage.

HTTP 429 and 402 rotate immediately, applying the same configurable cooldown or
quota handling as main-model routing. Retryable 5xx errors exhaust the short
same-account retry first. HTTP auth failures follow the existing failure
classification; permanent account/feature errors and request errors such as
400/413 stop. Typed Runtime errors use the shared Kiro error disposition and
cooldown. Timeout and transport failure may rotate. Invalid decisions, refusal,
truncation and valid SAFE/UNSAFE/ABSTAIN judgments never cause account shopping.
The existing second-stage policy still applies to unsafe/uncertain judgments.

Selection reuses account concurrency, pacing, cooldown and pool ordering, with
RPM admission explicitly disabled. The initial account uses the main request's
held lease; fallback accounts acquire cancellation-safe leases. Every attempt
has its own account, usage and next-action record, including partial or unknown
consumption. Lazy credentials and native/Responses transport remain account-local.

## Reusing the Kiro decision model

`provider/kiro_decision.rs` owns typed execution, native/Responses transport,
stream validation and per-attempt usage. Its `pool` module composes authorized
account failover with the shared scheduler and failure handlers.
`DecisionPolicy` owns the prompt, typed decision parser and outcome label.
Safeguards keeps its two-stage SAFE/UNSAFE/ABSTAIN policy and Claude protocol
mapping in `kiro_safeguards.rs`; neither is embedded in the transport.

Existing `StructuredReviewPolicy` implementations also implement
`DecisionPolicy` through a common adapter. Both transports use the same JSON
schema instructions, typed deserialization and policy finalizer. In particular,
`KiroThinkingGuardReviewPolicy` retains its four distinct outcomes and rationale
validation. It never converts an invalid or binary SAFE response into a valid
Thinking Guard decision.

A caller must select/admit the initial account, retain its permit, choose and
bound its evidence, and store `DecisionUsage` in the parent request before
awaiting the client. `with_pool` accepts the already-authorized candidate set,
shared scheduler/ranker and account limit; omitting it keeps account-bound use. The client records each attempt before sending; cancellation leaves
unknown or partially observed usage in that ledger. The caller is responsible
for persisting that ledger on its success, rejection and cancellation paths.
The shared `kiro_decision::accounting` helpers merge usage into the original
response and request record, retaining account/model costs without consuming
main-model RPM. They do not add Claude-specific diagnostics. Cache-write usage
is attached to each attempt before aggregation, preserving previous entries for
the same model and entries belonging to other accounts.

The configured Codex review key may opt into a native first node by setting
`codex_fallback.review_kiro_key_id` to an active, private Kiro key. Its account
selection uses that key's authorized Kiro pool. The key must have moderation,
Thinking Guard, and synthetic Claude approvals disabled. `permission-classifier`
remains an internal model and is not accepted as a public model name. The
structured-review node calls `generateAssistantResponse` even when the
account's general-model feature config enables `create_response`: two live
pool accounts returned HTTP 404 for this classifier through the latter path.
Existing Claude Code decision calls retain their own transport selection. The
native endpoint can also report `INVALID_MODEL_ID` for a specific account; in
that case the review tries another eligible account within its existing limit
without cooling or disabling the account's regular traffic. The
selector affects only internal structured reviews, not regular requests made
with the Codex key. It applies the existing four-way Thinking Guard policy and
the existing Codex content policy, including its hard decision invariant.

The review key's concurrency and pacing permit spans the native attempt and
its existing Codex/managed fallback chain. The native attempt is subject to
the dedicated Kiro key and account permits, the shared global request limit,
and a per-node deadline of at most ten seconds. An unavailable account, invalid
decision, refusal, or timeout advances to the previous review chain; none is
treated as an allow. A global admission rejection remains terminal. The
admission already consumed by a native attempt is reused by a subsequent
Codex node. Public review errors contain a generic message; statuses and retry
headers remain intact, while internal attempt details stay in Usage.

The native review has one Usage record charged to the Kiro key and its actual
account. Its diagnostics identify the source and review key; the separate
review-key record links to that event and does not charge the same tokens or
credits again. Failed, partially observed, and cancelled attempts retain their
observed or explicitly missing usage. A bounded detached task completes the
accounting if the source client disconnects. The selector is persisted in a
separate control column, leaving the older fallback JSON readable by the
independently deployed provider services. Versioned auth and request-snapshot
cache keys keep older processes from overwriting the new selector with an older
payload. Removing the selector restores the previous chain.

An isolated live probe on 2026-11-05 returned the expected five Thinking Guard
decisions (including precedence) and three Codex content decisions, after one
content probe encountered a transient upstream failure. These probes used an
in-memory test ledger and did not write production Usage; deployed accounting
must be checked separately with real reviewed traffic.

The first deployed trial reached the previous review chain after two native
HTTP 404 responses. A pinned comparison showed that the Responses endpoint
was selected by the account's feature flag; the native endpoint instead
returned an explicit invalid-model response for one account and produced valid
identity decisions on three other active accounts. The comparison probes used
an in-memory ledger; the original chain remained active while the transport
and account-specific retry were corrected.

The intended production pairing is the existing private Codex review key
`kiro-thinking-guard-review` (`llm-key-70291ccd3cd2481d947298f2e3a921eb`)
and the dedicated private Kiro pool key `kiro-thinking-guard-review-pool`
(`kiro-key-fead81ecaab94a6f8713fcd06edb5941`). Before enabling the selector,
verify that the pool key is active and its moderation, Thinking Guard, and
Claude auto approval settings are all disabled. Preserve the review key's
existing fallback graph and limits when adding the selector.

On 2026-11-05 the API was deployed at child revision
`08f24151dd683146a104c028a059594c35b9b6cc`. The dedicated pool key was set to
auto-select three individually verified active accounts with distinct routing
identities; this selection affects only that key. Full request logging and the
three nested review/approval settings were disabled. The existing review key
retained its concurrency limit of 16 and its prior fallback targets.

Two controlled requests through the production API returned HTTP 200 and
recorded the expected `identity_probe` and `prompt_exfiltration` outcomes on
the native first node. Their linked native Usage events recorded 1,089 and
1,094 billable tokens, with observed credits; the review-key events recorded
zero billable tokens. The dedicated key and the actual account rollups both
reflected the charges. The temporary source key was removed after the probes.
This small sample verifies the route and accounting, not a long-term 504 rate.

On 2026-11-07 the three previously selected accounts were disabled, so the
native first node had no route. The dedicated review pool key's explicit
account list was cleared; its automatic selection now uses the ordinary active
Kiro pool, subject to the existing account and key limits. The review-key
selector and previous fallback targets were preserved.

Four isolated production smoke requests after this change exercised the four
Thinking Guard outcomes. All returned HTTP 200 with the expected outcomes, but
all four reached the previous review chain: the native node timed out once and
returned an upstream error three times. Its recorded attempts include multiple
HTTP 400 responses with `INVALID_MODEL_ID`; the ten-second node deadline and
five-account budget remain in effect. For example, account `laohan34` had a
successful `claude-opus-5.5` request while the classifier request returned this
error. Ordinary model availability therefore does not establish availability
of the distinct internal classifier. The temporary source key used for the
smoke requests was deleted. These checks do not establish that the native
first node has recovered or that future reviews will avoid fallback.

The locally inspected IDE 1.4.62 bundle constructs the classifier with model
ID `permission-classifier`, uses the native Runtime request when its classifier
client has no feature registry, and classifies `INVALID_MODEL_ID` as model not
found. Its classifier mode defaults to off unless enabled. The current official
stable IDE 1.4.121, published 2026-11-06, retains that model ID and error
classification. Its Auto Mode setup can enable the classifier, and its
transport selector has a separate `create_response_api_auxiliary` gate: both
that gate and `create_response_api` must select `create_response` for an
auxiliary call to take that path. The classifier call shown in the bundle
passes no feature registry explicitly, so the existence of this gate alone does
not prove that this call uses Responses. A normalized comparison of all 88
Runtime Smithy definitions found no changes from 1.4.62 to 1.4.121. The client
source does not establish why the upstream rejects a particular account's
classifier request; account entitlement, upstream rollout, and request-specific
behavior require separate evidence.

Isolated upstream probes of `laohan34` returned `INVALID_MODEL_ID` with the
1.4.62 user agent, the 1.4.121 user agent, and the 1.4.121 user agent plus the
new mode-identifier header. A separate sample of 15 active accounts returned
eight `INVALID_MODEL_ID` responses and seven HTTP 429 responses; none succeeded.
These direct probes did not pass through the production Usage ledger. They are
a bounded sample, not a conclusion about every account or the cause of each
429. The sole active Free account was tested separately and also returned
`INVALID_MODEL_ID`, so the available evidence does not isolate the issue to
the Student tier. The 1.4.121 archive was retrieved from the official
distribution endpoint; its detached signature verified against the downloaded
signing certificate.

Native runtime error events and unexpected tool events invalidate the decision
even if the stream also contains SAFE text and a terminal meter. The client
retains any known usage and reports a typed failure. Refusal, truncation and malformed decisions are terminal. An explicit retryable
Runtime failure or timeout can be replayed for a pool-backed judgment, retaining
the partial consumption from the failed attempt.

## Context selection

The selection algorithm follows Kiro IDE 1.4.62 `lDs`, `h2p`, `uDs`, `y2p`
and `A2p`. Limits count Unicode code points, not bytes or model tokens.

| Evidence | Budget and selection |
| --- | --- |
| Entire transcript | 200,000 characters, including serialized context and action |
| Proposed action | At most 40,000 characters; never truncated |
| User history | Initial 80,000-character share; 20,000 per message; newest messages retained |
| Prior tools and sibling proposals | Initial combined 80,000-character share; 4,000 per ordinary tool |
| Prior Write/Edit/MultiEdit | Up to 20,000 characters, retaining more of the edited text |
| Unused history share | Reallocated between user and tool evidence |
| Claude permission context | Preserved whole and charged against the total budget |

Omission markers describe dropped messages and calls. Diagnostics record
character count, the IDE's approximate user-slice token metric, and four trim
counters. These diagnostics do not store the transcript itself. The estimator
used for billing separately counts the actual sent prompt after selection.

Tool results and assistant narrative are excluded as in the IDE. Completed
calls are historical evidence; unresolved calls are sibling proposals.
`__tool_use_purpose` is excluded. When supplied, IDE synthetic-user and steer
markers are respected. Claude HTTP messages do not carry the IDE's complete
local event log, operation capabilities, matched rules, compaction tombstones
or subagent provenance. The adapter does not invent that metadata. Claude's
permission context remains the source of its rules and working directories.
This is an explicit protocol bridge, not a claim that the two clients have
identical permission engines or prompts.

## RPM and accounting

Internal safeguards calls and recognized legacy XML classifier requests do
not reserve or consume the gateway's Kiro account RPM quota. Ordinary model
requests still consume it. Authentication, account/key concurrency, upstream
rate limits and real request-activity counters remain active. Thus observed
upstream RPM can exceed the main-model quota while enforcement remains correct.

The original JSON response or final SSE `message_delta.usage` includes the main
model plus every judgment attempt's input, cached input, cache creation and
output tokens. One persisted public request contains their sum, with separate
account/model deltas for pricing and per-tool/stage/attempt diagnostics.
Actual Kiro credits are summed separately. Client-side legacy XML checks are
separate HTTP requests and therefore keep their own usage record.

Native `metadataEvent.tokenUsage` or Responses token details take precedence.
When a completed judgment supplies no token breakdown, the existing local
text estimator counts the three messages actually sent and the returned
judgment text. It does not invent cache hits. Native and Responses live
classifier samples returned actual credits but no token breakdown; those
records correctly use `token_source=local_estimate`.

For an upstream failure or interruption with no usable usage, missing usage
remains explicit. Failed-attempt usage is not erased by a later successful
retry, and unknown credits are not relabeled as zero. A request that was
never sent records zero usage. The console groups attempts by tool and stage, showing the account chain,
same-account retry versus account switch, failure/cooldown and retry hints,
selection waits, exhausted budgets and final stage status. Expandable details
retain evidence trimming and upstream request IDs. Tokens and credits retain
their actual, estimated or unknown source; failed-attempt costs are attributed
to their own account rather than the main account.

## Verification and code index

The deterministic suite covers JSON/SSE aggregation, two-stage safe/unsafe and
uncertain results, refusal, truncation, upstream backoff, partial-usage timeout,
XML rejection, and saturated local RPM quotas. Captures verify that exempt
calls still reach the upstream and increment actual-call metrics. The native
IDE helpers execute in a Node VM to generate the checked-in Unicode/history
selection oracle; tests compare selected evidence and trim counts with it.

Regenerate that oracle after installing the console's pinned dependencies:

```sh
node scripts/kiro-protocol/generate-classifier-fixtures.cjs \
  /path/to/kiro-1.4.62/resources/app/extensions/kiro.kiro-agent/dist/extension.js \
  crates/llm-access/src/provider/kiro_safeguards/fixtures/ide-1.4.62.json
```

The ignored installed-client tests are separate: one injects a first-account classifier 429, then checks account failover and
both allow and deny behavior against isolated upstream fixtures; the live test uses an inherited
credential FD, an in-memory control store, a temporary Claude home, and three
sequential file write/append/read operations. It cannot mutate production
control configuration. A fixture pass alone does not establish live stability.

| Code | Responsibility |
| --- | --- |
| `provider/kiro_safeguards.rs` | Claude context validation, two-stage policy, protocol result mapping and diagnostics |
| `provider/kiro_decision.rs` | Reusable typed decision execution, retries, stream validation and attempt ledger |
| `provider/kiro_decision/accounting.rs` | Protocol-independent response and account/model usage aggregation |
| `provider/structured_review.rs` | Shared structured policy instructions and strict parsing |
| `provider/structured_review_kiro.rs` | Optional native first node, admission, accounting, and fallback correlation |
| `provider/kiro_safeguards/transcript.rs` | IDE-budgeted evidence selection and whole proposed action |
| `provider/kiro_dispatch.rs` | Direct classifier transport and exemption from local RPM reservations |
| `provider/kiro_claude_auto.rs` | Strict legacy XML request detection |
| `provider/tests/kiro_safeguards_live.rs` | Opt-in installed Claude to live Kiro smoke test |

Provider paths above are relative to `crates/llm-access/src`. See the
[IDE protocol audit](kiro-ide-protocol-2026-09-27.md#stable-1462-alignment-2026-11-01)
for pinned upstream artifacts and the broader wire comparison.
