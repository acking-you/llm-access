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

## Client harnesses

The request owner writes `harness` once in `routing_diagnostics_json`.
The gateway examines the original declared tools before translating a
Responses request to Messages. A retry or fallback reuses that decision.
Model, provider, transport, client-supplied labels and prompt text do not
identify the harness. Classification grants no permissions. Admission,
moderation, rate limits and routing still apply.

The detection rules and workspace contracts follow
[Liftgate at 9e2626a9](https://github.com/acking-you/liftgate/tree/9e2626a92e1ac33403ca124a732f5ebc46d1f97b/crates/liftgate-types/src/harness_prompt).
The gateway borrows the parsed JSON schemas and shares Liftgate's pinned
prompt compactor. A positive match enables shortening of recognized built-in
prologues and supported skill catalogs in system and developer text slots.
The gateway leaves conversational messages, tool calls, tool results,
tool definitions and separate project instructions intact. It preserves
unlabelled additions outside recognized sections.
Only tool declarations count as evidence. Tool calls or results in the
catalog and conflicting nested declarations disable client-specific changes.
Common billing metadata cleanup remains independent. The recorded sizes
measure changed instruction text in UTF-8 bytes and do not measure billed
tokens.

A positive identification alone cannot authorize changing a base prompt.
`reviewed_template` checks the complete stable section before shortening it.
A modified section or missing marker leaves the base untouched. A client
update can therefore preserve the icon while showing no base savings.
Surrounding text stays in place, including permissions, local paths and
project rules. An unmatched client never reaches this check.

| Tested client | First line retained after the reviewed section |
|---|---|
| Codex CLI 0.180.0 | `# Tool Guidelines` |
| Claude Code 2.1.332 | `# Executing actions with care` |
| OpenCode 1.19.6 | `# Tool usage policy` |
| Oh My Pi 19.8.16 | `# Tool Inventory` |
| Pi 1.12.0 | `<docs>` |
| DeepSeek Harness 0.4.0-rc.2 | `Track every background job` |

DeepSeek Harness embeds the selected model near the opening. Only the
static file guidance starting at `Check the [exit code:` is eligible.
Both native tools and programmatic calls keep the model, tool entry point,
job and untrusted-content rules, and any generated TypeScript declarations.

When updating a template, use a loopback fixture and an empty temporary
client home. Compare the same prologue under different workspace paths,
models and appended project instructions. Review the retained section and
exclude runtime data. Store only the SHA-256 of the trimmed, LF-normalized
static section before its boundary. Check that an edit within the prefix
disables that replacement, appends survive and a second pass is unchanged.
Do not save prompts or derive a template from Usage records.

| Filter | Meaning |
|---|---|
| `codex`, `claude-code`, `opencode`, `omp`, `pi`, `dsh` | A recognized tool profile |
| `unknown` | No reliable match, conflicting signals, invalid declarations or a catalog over budget |
| `no_tools` | No tool declarations |
| `internal` | A trusted internal review or provider receipt |
| `unavailable` | The request could not be inspected, for example an early rejection |
| `legacy` | The stored record predates attribution or has no client metadata |

An unknown client is highlighted in the console and gets no client-specific
rewrite. The classifier inspects at most 1,024 tools, with a 2 MiB traversal
budget for declarations and a 512 KiB budget for instruction processing.
An opaque signature groups requests with the same tool names, custom-tool
flags and top-level parameter names regardless of ordering. The 24 lowercase
hex characters are a truncated SHA-256 digest. Signatures can coincide across
different applications and must never be used as credentials or session IDs.
The new metadata stores no prompt text, tool names, arguments or files.

The authenticated Usage list and filter-options routes accept `harness`.
Select `harness=unknown` to request `unknown_harnesses` across all matching
pages and selected storage tiers. Each group gives its total count, most
recent timestamp, tool count and representative request ID. Invalid catalogs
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
