# Usage memory bounds and crash recovery

The API, Cursor, and Antigravity data planes share the usage writer. Its flush
triggers remain independently configurable: 15 seconds, 256 events, or 8 MiB by
default. Reaching any trigger writes a batch. The byte budget covers accepted
records, including the batch currently being written. One oversized event can
occupy that budget exclusively; full diagnostics are not truncated to fit it.

## Producer admission

A second, process-local budget prevents completed requests waiting for writer
capacity from accumulating without limit. Authenticated HTTP inference requests
reserve capacity **before reading their bodies**. Both normal completion and
client cancellation retain that reservation through the terminal recording task,
the writer queue, and local journal persistence. Completion callbacks never wait
synchronously for capacity on an HTTP runtime thread.

The producer limits are separate from flush thresholds:

- `LLM_ACCESS_USAGE_PRODUCER_MAX_BYTES`: 256 MiB (268435456 bytes) by default.
- `LLM_ACCESS_USAGE_PRODUCER_MAX_REQUESTS`: 128 by default.
- `LLM_ACCESS_USAGE_PRODUCER_WAIT_MS`: 10000 ms by default. All three values
  must be positive and are read when each service process starts.

The request limit includes live upstream streams until their terminal usage is
written. Reaching it does not imply a full journal disk or a stalled writer.
Startup logs report the effective limits; capacity timeout logs report occupied
bytes and request slots separately. Increasing the request limit leaves the
independent byte budget in place.

Reservations initially charge three times the known body size for input/adapted
views, with a 256 KiB minimum. Unknown-length bodies use the 64 MiB HTTP read
limit as the body size in this estimate, reserving 192 MiB. Under the default
budget, one such request can coexist with smaller known-length requests.
A single oversized request can enter when the producer set is empty. Completed
payload sizes increase the reservation before any wait for writer capacity.
Already active requests may grow beyond the admission threshold; further
requests request an immediate journal flush and wait asynchronously for capacity
before reading their bodies. A release wakes pending requests; the original
deadline is retained across wakeups. Cancellation releases the waiter without
allocating a reservation, and shutdown wakes waiters immediately. HTTP 503 is
returned if capacity is still unavailable at the configured deadline.
These HTTP producer bounds do not cover native WebSocket connections or impose
a hard ceiling on the entire process RSS.
Saturation requests an immediate flush, so completed records do not occupy
admission solely while waiting for the normal timer. Capacity rejections retain
their usage ID in the error response. If no admission remains for their compact
audit record, the main API writes that ID and status to its process log instead
of queuing another journal waiter; those rejections have no full request body.

Usage records expose this phase as
`routing_diagnostics_json.timing_phases_ms.usage_admission_wait` in milliseconds,
and the console shows it as **用量容量等待**. Main API cumulative timings include
the admission wait once on the root event; managed-provider clocks already begin
before admission and must not add it twice. Compact timeout audit records include
their actual elapsed latency and admission wait when audit capacity is available.
If audit capacity is exhausted too, the usage ID, wait time, and capacity error
remain in process logs instead of creating an unbounded audit queue. Wait success
and timeout logs distinguish resumed requests from rejections; timeout diagnostics
include occupied/requested capacity and request counts.

Shutdown closes producer admission, forces a flush, waits for reserved terminal
records to finish, then closes and drains the writer. This includes recording
work detached by dropping a response body.

## Failure payload retention

HTTP 429 and 503 usage records retain status, error reason, routing, timing, and
billing counters, but no request, last-message, response, or error body. This
policy overrides full request logging and applies before completion queuing and
journal byte accounting, including intermediate Codex fallback attempts.
Authentication and quota failures (401/402 or explicit provider machine codes)
also omit request bodies; their upstream error remains available. Successful
requests and request-dependent validation/moderation failures keep their existing
capture policy. This changes newly written records only.

Cursor conversation cache eviction also runs when a binding's final live lease
is released. Active bindings remain protected; idle bindings no longer require
another incoming request to bring their resident bytes back under the cache
budget.

## Atomic recovery record

V2 usage journals use file magic `LLMUJNL2`. Each accounted batch stores its full
usage events and exact quota `batch_id`/deltas in **one CRC-protected compressed
block**. Failed appends roll back the whole block before retrying. Request bodies
are stored once; the compact rollup backlog contains counters only.

The producer continues to publish compact rollups for prompt quota updates.
The usage worker also applies the rollup embedded in a V2 block before marking
the file consumed. Both paths use the same Postgres idempotency key. Thus a
process exit after journal commit but before backlog publication cannot lose
quota accounting, and a replay after successful quota application cannot charge
it twice within the existing 90-day applied-batch retention horizon. Journal
backlogs must drain within that horizon; restoring older files after their
idempotency markers have been pruned is not a supported quota replay. A partial
final block recovers neither half. Recovery preserves earlier complete blocks
when a trailing record is cut off, including partial tags and headers. CRC
corruption remains an error and does not silently become a successful replay.

V1 journals are read unchanged and never synthesize new quota deltas: their
original accounting may already have been applied under older batch IDs.

## Release ordering

Deploy the V2-capable usage worker **before** upgrading any API/Cursor/Antigravity
producer. It can consume existing V1 files. Old workers reject V2 magic and must
not be used while V2 files remain pending. Keep a V2-capable worker during a
producer rollback and drain its pending journals before downgrading that worker.
No production deployment is part of this change.
