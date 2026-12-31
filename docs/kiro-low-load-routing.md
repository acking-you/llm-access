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

## Optional account ceiling

`LLM_ACCESS_KIRO_ACCOUNT_MAX_RPM` sets a process-local ceiling for each
Kiro routing identity. A positive value uses the lower of that ceiling and
the route limit. This also puts native classifiers, safeguards and their
retries in the same rolling 60-second window as inference, pool reviews,
hosted search and catalog checks. It does not change the Liftgate budget.
An unset value or zero preserves the native classifier exemption. Invalid
values block Kiro starts and log a configuration error. The process reads
this setting when constructing the provider state.

The selector and the final reservation consult the same window. Saturated
review candidates appear as `local_rpm_limit` with the remaining wait in
milliseconds. A local rejection has no upstream health penalty. Classifiers,
hosted searches and model continuations recheck the active account before
dispatch. A change of identity, proxy or profile stops the continuation.
Lower limits and changed balances apply immediately from the active route
snapshot. Completed sends retain their usage if a later step cannot start.
No extra global queue or per-key rate history is created.

## Account session capacity

A business request reserves one slot for its key and root conversation on
the account's shared routing identity. Reusing the same slot still consumes
a concurrency permit and each actual start counts against the account RPM.
Changing a model or taking a branch within the same root does not allocate a
second slot. Alias names cannot create extra capacity.

The process defaults are three distinct slots per account
(`LLM_ACCESS_KIRO_SESSIONS_PER_ACCOUNT`, range 1–1024) and 60 seconds of idle
retention (`LLM_ACCESS_KIRO_SESSION_IDLE_SECONDS`, range 1–3600). Active
responses pin their slot through stream completion or cancellation. A
preflight failure leaves no new idle reservation. A single generated-ID turn
without tools or history releases its slot when its response ends. Auxiliary
requests, internal review and catalog checks do not reserve a business slot.
Their respective rate and concurrency policies still apply.

Full accounts are skipped immediately, including preferred and warm accounts.
If none can take the conversation, the route returns a local 429 and the
configured fallback can continue. An expired slot frees capacity while the
separate, longer-lived affinity record can still recover the same owner.

## Memory and concurrency

Slot entries retain only a scoped root digest, a counter and the last
successful release time. Admission prunes expired entries and periodically
sweeps inactive accounts. Reads exclude expired entries even without traffic.
There is no additional timer, polling task or background writer. The scheduler
uses the existing concurrency and RPM maps. Each batch locks once, borrows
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
alongside affinity/cache decisions. The `session_pool` field shows occupied,
running and maximum slots, idle lifetime, reuse and the number of distinct
full identities skipped. The failed selection reports `session_pool_full`.
The selected attempt can report `session_release=after_response` for a
single anonymous turn. When the Sol filter excludes a previous owner,
`sol_exclusion` identifies the measured reason. No candidate inventory or
raw root ID is included. The Claude access dashboard reports the current
`sessions` snapshot independently of these historical samples.

Regression coverage includes simultaneous cold reservations, concurrency/RPM/
last-use precedence, alias sharing, disabled-mode pool behavior, full-RPM
skipping, unchanged affinity/cache priority, reservation rollback/window expiry,
500-account repeated snapshots, default/patch semantics, and PostgreSQL
migration plus local-cache/restart round trips.
