# Kiro cold-account scheduling

`kiro_low_load_routing_enabled` is a per-key boolean, default `true` in the
create API, persistent schema and cached key decoder. Migration 119 enables it
for existing rows. The React console exposes it in create, edit and bulk edit.
Setting it to `false` restores pool/session-count ranking. It does not change
account `pool_strategy`, key pool preference, groups, fixed routes or fallback
stages.

Session ownership and known warm prefixes remain first. After their existing
bounded wait/fallback behavior, cold selection keeps proxy health, exact model
group preference and usable credit ahead of load. Among otherwise eligible
accounts, it compares:

1. Current in-flight scheduler leases, ascending.
2. Actual upstream starts in the rolling last 60 seconds plus uncommitted RPM
   reservations, ascending.
3. Last scheduler reservation time, oldest first; never-used identities first.
4. Existing pool preference/tiebreakers, then account name.

RPM-exhausted accounts are skipped before dispatch in both modes. If every
remaining account is in cooldown or out of RPM, selection returns 429 with
Retry-After so the configured fallback can proceed. The actual
upstream-start limiter remains authoritative and atomic; selecting or cancelling
a route does not invent an upstream request. Alias names share concurrency,
RPM, cooldowns and last-use state through `routing_identity` across all keys.

## Memory and concurrency

There is no extra per-account history, per-key RPM map, timer, polling task or
background writer. The scheduler reads its existing concurrency/last-start
maps; RPM reads the existing exact admission log. Each batch locks once, borrows
identity strings and reuses one scope-string buffer. Empty expired RPM logs are
removed and unseen identities do not create persistent state. Cold mode also
avoids building the old account/session-count map. In-place unstable sorting
needs no sorting scratch buffer; account names provide deterministic ties.

On a 64-bit target, each RPM snapshot is three u64s (24 bytes); 500 candidates
need 12,000 bytes for the temporary RPM vector. Scheduler snapshots contain a
usize and Option<Instant> (24 bytes on Linux x86_64), another 12,000 bytes. These
vectors and ranking entries live only during selection, not for each key or
session. Existing admission logs remain bounded by occupied rolling-window
starts (plus in-progress reservations); the feature adds no duplicate log.

A process-wide scheduler mutex covers cold snapshot/rank/reserve only; it is
released before async waits, persistence and network I/O. Concurrent cold
sessions therefore see earlier reservations instead of stampeding one idle
account. Existing affinity acquisitions keep their priority. These metrics are
process-local to the single production core; they are not distributed limits.

## Observability and verification

Usage `kiro_cache_routing` and its bounded attempt history include
`cold_selection_policy`, `selected_in_flight`, `selected_rpm.started`,
`selected_rpm.pending`, `selected_rpm.retry_after_ms`, `selected_rpm_limit`,
`load_scope` and `load_sample`. Samples are taken after route reservation and
before sending; the concurrency count includes this lease, while the RPM count
does not yet count this upstream attempt. The console displays those values
alongside affinity/cache decisions.

Regression coverage includes simultaneous cold reservations, concurrency/RPM/
last-use precedence, alias sharing, disabled-mode pool behavior, full-RPM
skipping, unchanged affinity/cache priority, reservation rollback/window expiry,
500-account repeated snapshots, default/patch semantics, and PostgreSQL
migration plus local-cache/restart round trips.
