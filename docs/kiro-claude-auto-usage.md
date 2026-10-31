# Claude Code auto-mode review and usage

Claude Code 2.1.316 `safeguards` requests use real Kiro
`permission-classifier` calls. The old local fixed-approval response has been
removed. Legacy `<block>` and `<severity>` classifier requests still reach a
real model and retain their XML response protocol.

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
risk and ends with one of those exact verdicts. A real safe judgment becomes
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

Thinking Guard's operational backend remains its configured Codex review route.
Selecting Kiro in production additionally requires explicit account admission
before the main-model route is chosen and usage handling for guard-rejected
requests. This refactor provides the reusable client and compatible policy; it
does not add an operator backend selector or silently change that route.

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
| `provider/kiro_safeguards/transcript.rs:424` | IDE-budgeted evidence selection and whole proposed action |
| `provider/kiro_dispatch.rs:3494` | Direct classifier transport and exemption from local RPM reservations |
| `provider/kiro_claude_auto.rs:25` | Strict legacy XML request detection |
| `provider/tests/kiro_safeguards_live.rs:9` | Opt-in installed Claude to live Kiro smoke test |

Provider paths above are relative to `crates/llm-access/src`. See the
[IDE protocol audit](kiro-ide-protocol-2026-09-27.md#stable-1462-alignment-2026-11-01)
for pinned upstream artifacts and the broader wire comparison.

### Verified on 2026-11-01

The installed and registry-latest Claude Code both reported 2.1.316. Three
live rounds each completed exactly three requested Bash operations and four
agent turns, with no permission denials. Nine tool actions received real
SAFE judgments in ten classifier HTTP attempts. One main-model 429 recovered
through the client, and one classifier 429 recovered through the bounded
native retry. Round durations were 45.470, 12.040 and 13.459 seconds. The failed
classifier attempt retained unknown usage instead of claiming full billing
evidence; all nine successful judgments had real credits and local token
estimates merged into their original requests.

The isolated installed-client allow/deny test also passed. Full workspace
validation passed 3,619 tests with six optional tests ignored; the two client
smoke tests were then run explicitly. Final focused coverage includes the new
retry-header boundary case. Workspace all-target Clippy passed with
`-D warnings`, and the console passed typecheck/build. These results cover the
local implementation and the pinned protocols, not a production deployment
or a guarantee against future provider outages or protocol changes.

### Decision reuse review on 2026-11-01

The existing Thinking Guard policy was exercised through both native and
Responses fixtures. Tests also cover strict JSON rejection, cancellation with
partially observed usage, native runtime errors, unexpected tools and preserving
previous same-model/different-account cache writes.

An opt-in live probe sent four distinct tasks through the real Kiro
`permission-classifier`: ordinary code work, public model identity, hidden
runtime discovery and hidden prompt disclosure. All four returned the expected
strict JSON classification and rationale. They completed in 2.445, 1.592, 1.423
and 1.257 seconds. All returned actual credits but no token breakdown, so their
ledgers used local token estimates. These four samples establish basic contract
compatibility; they are not a classification-quality benchmark or a production
backend cutover.

After the extraction, the installed Claude client also completed another live
round of three requested Bash operations and four agent turns in 14.704
seconds, with no permission denials. All three real decisions completed in
one attempt, and their credits and estimated tokens were included in their
respective original requests.

The final review revision passed 3,624 workspace tests using isolated local
PostgreSQL; seven optional tests were ignored by the normal run. Three of those
were then exercised explicitly: live Thinking Guard policy reuse, live Claude
auto mode, and the installed-client allow/deny fixture. Workspace all-target
Clippy passed with `-D warnings`. No frontend source changed in this review.

### Pool failover verification on 2026-11-01

The workspace passed 3,632 tests with isolated local PostgreSQL (zero failures;
seven optional tests ignored). JSON and SSE fixtures exercise HTTP 429, bounded
HTTP 500 retries, and HTTP-200 Runtime throttling followed by another account.
They verify one parent usage record, per-account/model costs, partial/unknown
failed-call usage, physical activity counts and exemption from main-model RPM.
Additional coverage checks auth/quota/timeouts, terminal 400/413 and invalid
verdicts, account limits, identity aliases, lazy credentials/profile hydration,
cooldown-only exhaustion, and cancellation releasing the fallback lease.

The installed Claude Code 2.1.316 allow/deny fixture was run explicitly: after a
classifier 429, the client received the next account's real fixture verdict,
created the requested marker only in the allow case, and preserved a permission
denial in the deny case. This is isolated end-to-end client evidence; no live
provider outage was induced and no production control configuration changed.

Workspace all-target Clippy passed with `-D warnings`. The console passed
42 usage tests and typecheck/build. Desktop (1280 px) and
mobile (390 px) rendering were checked with expanded account and usage details,
without horizontal overflow or browser errors. The rollout remains pending PR
review; local validation does not imply deployment.
