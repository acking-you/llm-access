# Usage for routed requests

The unit in the request list is a client HTTP request. Its ID is assigned before
dispatch. A retry, a switch of account, a failed preflight, a review and the
provider half of a managed hop are not additional client requests.

## Ownership

* The source writes one terminal request with the original model, final client
  status, aggregate timing, ordered attempts, policy decisions and links to the
  internal calls. The existing retention policy controls the original body.
* Each attempt retains its actual protocol sends, account checks, outcome,
  timing and reason for moving on. An admission skip records zero sends.
  Identical diagnostic fields are stored once and resolved on detail reads.
* Services that own an independent cost write a receipt with their original
  event ID and an explicit parent ID. They never infer ownership by key, time,
  model or text. A review sample, a standalone managed request and an unknown
  legacy event remain independent. A cancelled source cannot strand a cost
  in memory while waiting for another process.
* The rollup journal and source key/account accounting remain independent of
  analytics. Correlation is never a reason to rebill a receipt or to drop a
  charge. Network traffic can include several physical attempts.

## Storage and reads

The usage writer retains its existing byte reservation, queue limits and
backpressure. No worker waits for a sibling log or loads prior conversations.
DuckDB stores the request fact and compressed internal receipts separately.
The event ID remains the lookup key for both. Receipt insertion is idempotent
and shares the transaction with proxy traffic. Sealing, archival lookup and
expiry cover both tables, including segments containing only receipts.

Each insert checks its event ID inside the batch transaction. This avoids
retaining a conflict buffer for every wide fact row until commit. The primary
keys still enforce uniqueness. A replay can fill a missing detail without
overwriting the original harness decision or incrementing traffic twice.
An error rolls back the batch, including receipts and traffic totals.

Request pagination, totals and charts operate on facts, before LIMIT or OFFSET.
The projection for the list omits large nested diagnostics where the detail is
stored separately. Expanding a request loads the complete route. Explicit links
allow an operator to open an internal record without exposing request text in
the list. Old segments are readable without rewriting history. An unlinked
event is kept visible rather than guessed to be a duplicate.

## Policy audit

A content keyword miss costs no model call. A new hit is a candidate for a
structured decision, never a ban on its own. An unavailable, interrupted or
invalid reviewer cannot approve the request or create a model-confirmed ban.
An existing ban is a separate outcome with provenance. Reuse is scoped to a
verified decision and cannot authorize new evidence or another key. The
Thinking Guard and the Liftgate content policy remain separate.

## Reading a request in the console

The authenticated LLM and Kiro usage detail routes accept `?view=inspect`.
The response keeps the request ID, the complete routing diagnostics, accounting
and audit links. A small event may also include its original fields. When
`payload_deferred` is true, the last message, client and upstream bodies, full
request, error body and response body are available through an explicit second
read of the same ID. An omitted body does not mean the client sent an empty
request. Without the query parameter the original full response stays unchanged.

The inline budget is 64 KiB. A packed event uses the size of its decoded JSON
member, including metadata. The reader verifies the stored member digest and
streams larger members through the JSON decoder, skipping the body strings.
Older inline rows use the combined size of the six payload fields. Existing
detail packs and the catalog schema do not change.

The console keeps a single raw download for the selected request. Cancelling,
choosing another event or leaving the page aborts the outstanding read even
after headers arrive. Operators can release the loaded body while keeping the
route visible. Linked attempts use the inspection view and do not trigger
additional raw downloads.

### Selecting a native Kiro model

For business keys with Kiro model fallback enabled, the gateway looks for
the requested Opus or Fable version in the key's own eligible pool first.
A 5.x name with a single nonzero minor digit (for example Fable 5.2)
is a directory lookup. Its spelling alone grants neither upstream access
nor a larger context window. The unversioned Fable 5 profile stays separate.
If no exact match is found, a current account directory must both omit the
requested version and allow a specific Opus. The highest eligible numeric
Opus version wins. An exact match takes priority again on the next request.
Explicit mappings, model controls, review traffic, consent gates and active
model cooldowns keep their existing precedence.

`kiro_catalog_discovery` groups local checks into counts and keeps per-account
details for bounded live checks. An optional `substitute` records the model,
supporting account count and reason. `not_listed` means every directory with
credit was checked. `no_verified_match` leaves busy or unverified accounts
explicitly unresolved. A failed lookup alone never selects an alternate.
Older records may conflate a directory miss with a cooldown.

Selection consumes no generation attempt. Admission and live checks still
apply before a send. Keep the client ID in `model` and use inference entries
in `protocol_attempts` to attribute the actual `mapped_model`. A planned
substitution alone is insufficient evidence of a send.

### Same-account switches and quota skips

A native refusal and its model switches belong only to the original Kiro
attempt. An attempted switch records `sent_upstream` and, when sent, the
one-based `first_protocol_attempt` for that route. A shared RPM rejection
includes the observed count, limit and delay. Selecting an alternate without
sending it does not increase the physical retry count.

For Grok, a 402 with `sent_to_upstream: false` skips generation. The
`managed_service_contacted` flag distinguishes a direct gateway skip from
an internal quota check. A recheck delay does not predict a quota reset.
Historical records can lack this evidence. HTTP status alone never proves
whether content was sent or which account was charged.

### Wire sizes and Kiro image recovery

The optional `protocol_attempts[].request_bytes` field measures the encoded
HTTP request body after route and profile selection. Headers are excluded.
Unavailable sizes stay blank. The gateway does not buffer streaming bodies
to count them. The client request size and the post-pruning size can both
differ from this value.

When Kiro Responses returns an explicit pre-generation validation error for
an oversized request, `kiro_size_recovery` records the decision. Only keys
with image pruning enabled may retry. The projected wire request counts
images in `history_images` and `current_images`. Their encoded sizes are
`history_image_encoded_bytes` and `current_image_encoded_bytes`, including
images inside tool results. One additional pass removes the oldest history
images until half the combined encoded bytes have been removed or only
current images remain. This pass leaves the
current user turn, result IDs, error flags, text and documents intact.
It runs on the provider copy and regenerates the token estimate and cache
projection. The same account, RPM, retry budget and deadline still apply.
The recovery field describes the prepared plan. Check `protocol_attempts`
to determine whether a second send actually occurred. If no smaller plan
is allowed or the smaller plan gets the same rejection, the size failure
is reported as HTTP 413. An ordinary 400, a named parameter error, a
usage receipt or a failure inside an accepted stream cannot authorize this
recovery.

### Kiro content decisions without a session

When a Kiro request lacks a stable session, the gateway uses the provider,
key ID and a digest of the original request bytes to identify an exact retry.
The random routing ID remains available for routing. On a keyword match,
`content_screening.identity_scope=content` identifies this case. A confirmed
block uses `content_review.review_block_scope=content` and a terminal 403 has
error class `moderation_content_blocked`. It leaves `session_blocked` false.
Repeated blocked requests each have their own Usage ID and reference the same
review ID via `content_screening.state=existing_ban`. The gateway serializes
review of identical anonymous matches within its process and checks durable
decisions again after waiting. Earlier approvals, failed reviews and one-off
request denials never grant approval to another request. Explicit client
sessions and verified conversation anchors retain their session scope.

## Content denial routing

Use **审核分流** in Usage or open the link from one key's fallback editor.
The optional `review_routes=true` query on the Usage list applies the active
filters across all matching pages and selected stores. Each business request
counts once. HTTP success, rejection by a receiving node, local stops and
incomplete streams remain distinct. A keyword match alone, a classifier
receipt, Thinking Guard and unrelated 403s do not qualify.

The response includes `review_routes` only for this view. Its counters partition
the total into `dispatched`, `stopped` and `unverified`. The `succeeded` count
requires a clean 2xx outcome after dispatch. The completion rate divides that
count by dispatched requests. The `grok_build` subset includes any confirmed
dispatch to Grok Build. The `limited` subset covers local quota and concurrency
stops. The `reused` count measures prior confirmed decisions reused without
a new classifier call, across outcomes.

The inline `review_fallback` decision identifies the source, node policy,
eligible nodes and exclusions. The `review_dispatch` marker records an HTTP
attempt to a receiving service. Only a provider receipt establishes actual
model usage. An older approval to route with no send marker is unverified.
The filtered scan reads bounded inline diagnostics (up to 256 KiB) and
structured flags. It does not open raw payload files. Normal list queries
skip the additional JSON extraction.

Review links that include archives open the last 24 hours unless the
operator chooses dates or **全部保留期** (`review_window=all` in the console).
The API honors explicit time bounds and leaves unrestricted reads available.
For archive or combined queries with a review or harness filter, clients
can opt into `progressive=true`. An HTTP 202 response contains only
`archive_scan.completed` and `archive_scan.segments`. Repeat the same GET
after a short delay, or cancel it. Only HTTP 200 contains a complete page.
No continuation token, task or partial count is required.

The worker reuses per-file totals for sealed generations with identical
filters. It reads current hot rows and page contents on demand. Each read
rechecks catalog membership and publication identity. A sealed file must
be republished through the catalog after repair. The worker reloads legacy
Valkey entries from PostgreSQL and checks physical metadata for file-only
catalogs. The worker yields
between files on a time budget and stops after disconnects. The shared
cache holds at most 2,048 aggregates and 8,192 unknown-source summaries.
It retains no events, raw diagnostics, prompts or filter text.

A completed read may include `archive_gap`. The worker confirms absent
files before planning pages and excludes them from event counts, metrics
and pagination, even on cached reads. The notice reports the number of
absent segments, their inclusive time bounds and the number of unfiltered
rows recorded in the catalog. Matching rows in those files are unknown.
Exact totals-only operations served entirely by catalog rollups need no
files. Other storage errors remain explicit. No read repairs the catalog.

## Client harnesses

The console starts with the hot store. Select all sources to include the
archive in a time-window comparison. The list, details and filter options
share a bounded query slot. The page uses its visible rows as initial
suggestions. It fetches further options when a filter input gets focus,
after loading the list and detail, with the same time range and source.

The request owner writes `harness` once in `routing_diagnostics_json`.
The gateway examines the original declared tools before translating a
Responses request to Messages. A retry or fallback reuses that decision.
Model, provider, transport, client-supplied labels and prompt text do not
identify the harness. Classification grants no permissions. Admission,
moderation, rate limits and routing still apply.

Tool signatures and supported Skill catalogs follow
[Liftgate at 9e2626a9](https://github.com/acking-you/liftgate/tree/9e2626a92e1ac33403ca124a732f5ebc46d1f97b/crates/liftgate-types/src/harness_prompt).
A second, optional `client` label follows the separation of application,
host and library in [Magpie's client attribution](https://github.com/yetone/magpie/blob/09a4072c5cc2a1b7127f05fde062f9d8ccdd0205/internal/usage/usage.go#L536).
It reads bounded product headers, ignores comments in User-Agent and can
identify an app following a generic SDK. For a Codex turn with a recognized
host it records both names. Only allowlisted labels enter this receipt.
These are self-reported hints. Even a familiar name leaves an unrecognized
tool set in the unknown filter with no harness optimization.

The gateway also compares declared parameter names with known tool profiles.
It accepts one leading Responses Lite developer catalog. Duplicate catalogs,
conflicting schemas and mixed families stay unmodified. Plugin names alone
cannot select a template. Only direct tools count toward shape coverage.
Matching requires the core fields and at least 80% intersection over union
across the known fields and the fields present. A unique profile must match
at least three tools including a distinctive one. It must cover at least half
the direct tools or have four matches with three or more shared parameters.
This allows a large plugin catalog without trusting generic file operations.

`tool_shape` records a corroborated match. `tool_signature` records an existing
positive signature without that additional confirmation. `schema_conflict`
means a known name was used with incompatible parameters. The optional
`shape` object contains the leading family and counts for matches, strong
matches, tools considered and the next score. An inconclusive score can
explain an unknown source without enabling an optimization. Historical
records have no such counters. No schema or header text is stored.

A recognized profile uses a common, versioned template for the first
substantive system text. No prompt match or product header is required.
The gateway records the requested model from the original request before
mapping or fallback. Invalid or missing model names disable base replacement.
The template names that requested model and gives short instructions about
tasks, project rules, permissions, available tools and verification.
Version 2 gives all six profiles the same generic assistant role. The V1
renderer remains available for historical detail views. `identity_blocks`
counts exact, standalone client introductions removed from leading system
content. Project references and client hints remain distinct from the role.

- The eligible slot is top-level `system`, Responses `instructions` or a
  leading system message in `messages` or `input`. An envelope uses the
  inner request. Separate Claude Code identity banners, empty slots and
  common billing metadata are handled before selecting the first text.
- The gateway preserves subsequent blocks, developer messages, tool schemas,
  conversation, tool calls and results. It also preserves labeled project
  appendices in the first block, such as `# AGENTS.md`, `# CLAUDE.md` and
  `<project-context>`. **Unlabelled custom text mixed into the replaced
  prefix is replaced too.** Put custom policies in a separate instruction
  or a clearly labeled project appendix. Common billing cleanup is unchanged.
- Within that same slot, only supported Skill entries before the protected
  appendix are eligible for compaction. Unknown or malformed entries remain
  unchanged. Compaction must shorten the entry. A fixed base template can
  increase a short prompt's length.

For a replacement, `harness.rewrite` contains the template version, original
model, original JSON pointer within the client request, and the before and
after byte lengths of the replaced prefix. The outer `bytes_before` and
`bytes_after` describe the affected text including any catalog changes,
excluding unchanged outer whitespace. They measure UTF-8 bytes, not tokens
or billing. `retained` explains skipped base replacements. Historic receipts
without `rewrite` can show savings but cannot reconstruct the template.

The list carries no rendered template or extra request body. The authenticated
detail and inspection views render `harness_prompt` from a known version
and original model, checking its recorded length. Preserve old renderers when
adding versions. The console offers an explicit comparison only against the
existing retained client body. Deferred payloads require a separate user
action. The comparison parses at most 2,097,152 UTF-16 code units per candidate
and previews the first 12,000 characters of the recorded system slot. No
request payload is collected or fetched solely for this feature.

| Filter | Meaning |
|---|---|
| `codex`, `claude-code`, `opencode`, `omp`, `pi`, `dsh` | A recognized tool profile |
| `unknown` | No reliable match, conflicting signals, invalid declarations or a catalog over budget |
| `no_tools` | No tool declarations |
| `internal` | A trusted internal review or provider receipt |
| `unavailable` | The request could not be inspected, for example an early rejection |
| `legacy` | The stored record predates attribution or has no client metadata |

An unknown client is highlighted in the console and gets no client-specific
rewrite. Its `unknown_policy` records a source (`system`, `instructions`,
`messages.system` or `input.system`) when present, the `blocked` decision and
an optional `availability_probe` flag. Old records lack this decision.
When the [admission switch](operations.md#request-admission) is enabled,
unknown catalogs with nonempty system instructions normally receive HTTP 403
(`unknown_harness_with_system`) before any upstream call. This never creates
a session ban. The denial receipt omits the body. Developer-only and user
content do not count as system instructions. Requests without tools keep
their own category. A single short availability question with an exact
neutral instruction, no history, no forced tool call and up to eight
unmatched tools can still enter normal admission. A client header alone
never grants this exception. Authentication and all other checks still apply.

With both switches enabled, an unknown Kiro request can also enter normal
review when every declared function passes the [reversible mapping
check](kiro-client-tools.md#unknown-clients). The identity stays `unknown`
and `blocked` is false. `unknown_policy.kiro_mapping` is `complete` for
fully native catalogs or `custom` for catalogs with checked client-owned
functions. In the latter case `kiro_custom` counts approved declarations.
The separate `kiro_tools` receipt records native `mapped` and `restored`
counts plus `custom` and `custom_restored` counts when present. Restored
calls have passed argument checks. The client decides whether to run them.

A failed check records a fixed reason. If a
declaration cannot be mapped, `unknown_policy.kiro_blocker` records its
one-based position and an allowlisted operation category. The receipt
excludes private tool names, plugin namespaces, schemas and arguments.
Checks on the entire request do not identify a particular tool. Admission
does not count as a binding, an upstream send or a returned tool call.
Managed ingress and other providers cannot claim this exception.

When validation fails on a declaration, `kiro_checks` counts inspected and
compatible declarations. The failure path stops after 32 declarations and
reports at most six issues. Each has a one-based position, operation class,
parameter category and reason. A parameter collision and a target name
collision have different reasons. The limit applies only to diagnostics.
Passing the gate always requires the entire catalog. Older rows with only
a first blocker keep that evidence. A request-level failure such as pinned
selection has no per-tool evidence.

A bounded issue can include a `contract` containing counts of fields,
required fields and, for multiple path spellings, required paths. Its
24-character fingerprint groups the same function across different tool
sets and positions. The digest covers the original function name and
sorted top-level field names with basic type and requirement flags.
It excludes descriptions, examples, defaults and argument values.
Fingerprints can be correlated and belong on authenticated surfaces.
They never decide identification, admission or routing.

An unknown direct catalog with all four typed session operations from
[OpenClaw's tools](https://github.com/openclaw/openclaw/tree/main/src/agents/tools)
can report `catalog_hint=openclaw_sessions`. An intermediary may forward
the same tools. This evidence leaves the caller unknown and cannot select
a system template.

The separate private field kiro_tool_catalog records client names and
actual mapping decisions once per eligible Kiro request. Each row stores
the client name, action and target name or a static failure code. The index
caps each name at 512 bytes, each name column at 24 KiB and the catalog at
1,024 entries. Invalid and credential-like names may be hidden. Partial lists
retain the total. The index excludes schemas, descriptions, argument values,
results and prompts. A per-declaration failure includes a one-based position.
An uncompiled row has no confirmed mapping. On older records the console can
read names from an already loaded client body without inferring a mapping.

The classifier inspects at most 1,024 tools, with a 2 MiB traversal
budget for declarations and a 512 KiB budget for instruction processing.
An opaque signature groups requests with the same tool names, custom-tool
flags and top-level parameter names regardless of ordering. The 24 lowercase
hex characters are a truncated SHA-256 digest. Signatures can coincide across
different applications and must never be used as credentials or session IDs.
The signature stores no prompt text, tool names, arguments or files.

When the [Kiro tool adapter](kiro-client-tools.md) prepares a tool catalog,
`harness.kiro_tools` reports its version, declaration and mapping counts,
and a bounded list of static aliases and parameter renames. Each binding
counts matching history and restored calls separately. Skipped declarations
are counted by reason. Failures use a fixed code. These counts describe
translation only. Check `protocol_attempts` for actual upstream sends.
Absence of the receipt is represented as unknown. No extra payload fetch
or per-call log entry is required.
The console summarizes receipts on the current page by client with a link
to the first failed conversion or a representative request. These local
counts exclude records without a receipt. The unknown-source aggregation
below still spans all matching pages.

On Kiro Responses, `protocol_attempts[].response_terminal` describes the
stream after HTTP headers. It records the final event, response status,
error shape, tool count, optional function status and decoder decision.
Routine text-only completions omit it. A successful HTTP status can precede
a stream failure. Only validated tool groups proceed to the client adapter.
For `response.completed` with status `requires_action`, a result of `tools`
means the complete group passed protocol validation. A result of `conflict`
means the decoder withheld the calls. Local stream and client-schema
validation failures do not trigger an account retry.
Use the separate `harness.kiro_tools` counters to check name restoration.
Neither receipt confirms that the client ran a tool. The extra evidence
contains no function arguments, raw error values or response identifiers.

The authenticated Usage list and filter-options routes accept `harness`.
Select `harness=unknown` to request `unknown_harnesses` across all matching
pages and selected storage tiers. Each group gives its total count, most
recent timestamp, tool count and representative request ID. The group
also counts local `unknown_harness_with_system` denials, with separate
counts for missing equivalents, collisions and schema failures. The
first reason alone counts for each request. Older or malformed inline
receipts still count as denied when their status and error class agree.
The breakdown only examines inline summaries up to 16 KiB for these
denials. It never reads detail packs. Invalid catalogs
without a usable signature share a separate group. The summary retains up to
64 groups, visiting the active partition first and the newest observations
in each partition first. Counts include older occurrences of every retained
signature. The request total includes any groups outside the summary.
Narrow the time range for more sources, or add `harness_signature` to drill
into a specific unknown group. Signatures are only accepted with
`harness=unknown`.

DuckDB migration `0010_usage_harness` adds the filter columns to active
storage. Older immutable archives remain readable without a payload scan or
a guessed identity. Unfiltered lists skip the group aggregation. Opening a
representative request uses the existing authenticated inspector and its
deferred body policy.

## Kiro credit report
The admin console reads two independent projections. Both require the
normal admin boundary. Neither response includes prompt, account identity,
session content or key material.

`GET /admin/kiro-gateway/credit-overview` groups enabled accounts by
upstream identity and chooses the most recent known balance. Equal dates
prefer the smaller balance. An account without an upstream ID is counted
under its own name. An identity with no enabled login appears only in the
disabled group. Directory evidence uses the same scope checks as the account
board. A confirmed available Claude model takes priority, followed by a
restricted listing. All relevant catalogs must be complete to establish
absence. Other identities are unconfirmed.

Provider credit comes from the latest provider snapshot. Manual budgets
change the gateway balance independently. The after-reserve figure includes
only ready accounts above their floor. Model availability, key groups and
runtime limits can further restrict actual dispatch. Snapshots over 24 hours
old or without a successful sync time are counted as stale.

`GET /admin/llm-gateway/usage/kiro-credits?days_ago=0` selects the current
Beijing calendar day. Values 0 through 6 are valid within retention. The
worker reads a half-open UTC+8 interval by event creation time from the
active and archived DuckDB tiers. It counts each stable event ID once,
including linked review receipts on their actual billing key. Only Kiro
credit is included. The main request already sums the individual attempts.
An independent review receipt can fall on another day than its parent.
A missing or incomplete receipt marks the recorded total as a lower bound.
The source can lag in-flight activity until the journal is consumed. Balance
changes can also reflect resets and external use.

The worker limits reporting to one scan at a time, reads facts and compressed
receipts in batches, and never opens request detail objects. The scan fails
explicitly above 250,000 unique records or 10,000 keys in one day. It makes
no persistent changes to the analytics schema or the original receipts.

The worker can reuse one aggregate per completed day in the six-day
lookback. It rereads the active file and checks the ordered catalog and
immutable file identities on every query. Late data in the active file,
missing files, a WAL or a change to the archived generation requires a
fresh scan. Today's results and reports with incomplete archive coverage
are never cached. Each entry holds at most 512 key rows with 256 KiB of
combined key names and IDs. No event IDs or request payloads are cached.

An absent immutable file does not discard the other segments in the day.
For a missing file entirely inside that day the worker checks the existing
Postgres event locators, key totals and endpoint counts in one read-only
snapshot. It accepts an aggregate only when all events are accounted for,
the IDs are disjoint from the detail already counted, and every Kiro key
has either business or review rows alone. Extra receipt locators, mixed
roles and partial-day segments are not guessed. A file that is present but
cannot be read still returns an error.

The response reports recovered and unavailable segments under `archive`.
Recovered amounts count once in each key and in daily totals. They cannot
establish individual receipt availability or the time of a charge. Add
`archive.unallocated` to the sum of the 24 hourly buckets to reconcile the
daily totals. `archive.incomplete_hours` marks affected ranges. The console
flags these days as lower bounds and shows no invented detail or charge
times. A later read uses the original file again if it becomes available.
