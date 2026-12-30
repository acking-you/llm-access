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
