# Turn-state local snapshots

The API stores its current account pools in `tickets.json` under the local
usage-journal directory's sibling `codex-turn-state` directory. Production's
default is `/var/lib/staticflow/llm-access/codex-turn-state`. Override the directory
with `LLM_ACCESS_CODEX_TURN_STATE_DIR`; keep it on the host's local disk.

A single writer coalesces change notifications for 100 ms, writes and syncs a
temporary file, then atomically replaces the snapshot and syncs the directory.
Directory permissions are 0700 and snapshot permissions 0600. Graceful shutdown
flushes again. Abrupt process or machine failure can lose a pending write;
successfully synced snapshots survive. Write failures are logged, retried every
five seconds, and exposed in Turn State under `persistence.last_error`.

Startup checks the format version, current account identity, ticket envelope,
length, original issuance/expiry, clock adjustment, optional proxy binding and
original idle deadline. It never grants another TTL or idle lifetime merely
because the process restarted. Active accounts with an empty pool are retained
until their existing idle deadline so collection can resume. Cooldowns are also
restored when the account credential is unchanged. An unreadable or corrupt
snapshot fails startup explicitly rather than overwriting recoverable state.

Ticket ownership follows stable account identity; OAuth access-token refresh
keeps healthy tickets while invalidating publication rights of old collection
work. Invalid response candidates are observable but never evict existing healthy
tickets. Expired tickets are purged, and a full pool only admits a newer healthy
ticket by replacing its oldest member. Account reclamation still uses the shared
Arc/Weak timing wheel; resource Drop only signals the disk writer.

The authenticated Turn State page reports the directory, last successful save,
saved account/ticket counts, startup recovery counts and errors. Values remain
visible to the local administrator. Usage contains collection and injection
history; it is independent of the live pool snapshot.

# Request errors and model-chain timeouts

Public provider HTTP errors include `usage_id`, `error.usage_id`, a readable
`(usage id: ...)` message suffix and `x-llm-usage-id`. Streaming failure frames also
carry the ID. The ID identifies the source request event, whose chain links reach
later model attempts and provider account attempts. Upstream diagnostics retain
the original error text. No extra full request copy is written per retry.

`codex_fallback.first_output_timeout_seconds` retains its stored field name but
now limits waiting for Cursor/Grok HTTP response headers (default 10 seconds).
Receiving headers cancels that deadline even if no body bytes have arrived.
Body reads have an independent 300-second idle timeout and no overall generation
time limit. Non-streaming calls use internal streaming when necessary so headers
can arrive before generation finishes, then return a completed JSON response.
