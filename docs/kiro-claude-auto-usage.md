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

Each stage has the IDE's six-second deadline and at most three attempts.
Only transient failures before a usable response are retried. The gateway
honors the modeled millisecond delay and `Retry-After` seconds/date; a delay
that exceeds the remaining deadline is not shortened. Otherwise it uses the
IDE's exponential backoff with 20% jitter, starting at one second for 429 and
250 ms for transient server failures. Every actual attempt has its own usage
entry. Partial generation is not replayed. Account credentials and the
account-selected native/Responses transport are reused without entering the
public routing chain recursively.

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
never sent records zero usage. The console displays model, stages, attempts,
credits and actual-versus-estimated token source.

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

The ignored installed-client tests are separate: one checks allow and deny
behavior against isolated upstream fixtures; the live test uses an inherited
credential FD, an in-memory control store, a temporary Claude home, and three
sequential file write/append/read operations. It cannot mutate production
control configuration. A fixture pass alone does not establish live stability.

| Code | Responsibility |
| --- | --- |
| `provider/kiro_safeguards.rs:96` | Context validation, real judgments, per-attempt usage and final aggregation |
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
