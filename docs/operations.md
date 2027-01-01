# Production and release boundary

- A source change is not authorization to deploy. Release only when the user
  explicitly asks for production publication.
- Production cloud release scripts currently live in the StaticFlow integration
  repository and consume this checkout through `LLM_ACCESS_DIR` (default
  `deps/llm-access`). Run those scripts from the StaticFlow root, not from this
  workspace.
- Cloud services are independently deployable. Use the targeted release script
  from StaticFlow root and do not restart unaffected units:
  - Main API (`llm-access.service`, `127.0.0.1:19080`):
    `scripts/release_llm_access_cloud_api_only.sh`
  - Usage worker (`llm-access-usage-worker.service`, `127.0.0.1:19081`):
    `scripts/release_llm_access_cloud_worker_only.sh`
  - OpenCode decision gateway (`llm-access-opencode.service`, `127.0.0.1:19085`):
    `scripts/release_llm_access_cloud_opencode_only.sh`
  - Cursor / Grok gateway (`llm-access-cursor.service`, `127.0.0.1:19090`):
    `scripts/release_llm_access_cloud_cursor_only.sh`
  - Standalone OAuth manager (`llm-access-oauth.service`, `127.0.0.1:19194`)
    is a separate loopback service. Leave it running when only a gateway changes.

  - Host & process monitor (`llm-access-monitor.service`, `127.0.0.1:19092`):
    independent binary reading `/proc` and cgroup v2 into local SQLite WAL
- Never expose provider `/admin/*` or `:19194` OAuth endpoints on public Caddy
  routes; operators reach them exclusively through local pb-mapper subscriptions
  or authenticated SSH loopback tunnels.
- A release is complete only after the targeted service is active, its deployed
  binary matches the intended child-repository revision, restart counters are
  stable, and a focused health or real gateway request succeeds. A transient
  connection refusal during restart is not the final result.

## Grok Build account operations

Use the [private console](../apps/llm-access-frontend/README.md#grok-build-accounts).
Forward the Cursor gateway on remote loopback 19090 to local 19183 and the
OAuth manager on 19194. The console proxy exposes the Grok administration
namespace and the browser grant. These paths require the gateway admin
credential when configured. Never expose either listener publicly.

For a read-only smoke test, compare account names and limits in
`GET /admin/cursor-gateway/grok/accounts` and
`GET /admin/cursor-gateway/grok/activity`. The latter reports the last 60
seconds of upstream model attempts on this process, including retries.
In-flight work, reservations awaiting dispatch, and scheduled metadata
reads are separate. A process restart clears this live window. Multiple
independent gateway processes do not share a rolling window.
Pausing or reducing a cap leaves existing upstream work intact. A pending
attempt rechecks the live policy before sending.

## Request admission

Set `LLM_ACCESS_BLOCK_UNKNOWN_HARNESS_WITH_SYSTEM=1` on the primary API and
each managed ingress to enforce the temporary unknown-client policy. Unset
or `0` keeps observation only. A malformed value enables the restriction.
The [Usage record](usage-request-records.md#client-harnesses) distinguishes
admission from client detection. This switch has no effect on existing bans.
With native tools enabled, Kiro can accept a fully reversible catalog
regardless of its size within the [normal bounds](kiro-client-tools.md).
The request still needs to pass all other admission and review checks.

Set `LLM_ACCESS_KIRO_ACCOUNT_MAX_RPM=10` on the single Kiro dispatch owner
to cap each routing identity in a rolling 60-second window. Model requests,
review calls, classifier calls, retries and follow-up sends reserve from the
same window. Lower limits still apply. The counter is process-local. Drain
the previous dispatch owner before switching and avoid overlapping starts
across restarts. Unset or `0` keeps the configured per-route limits. An
invalid value blocks Kiro dispatch.

Set `LLM_ACCESS_KIRO_NATIVE_TOOLS=1` on the Kiro dispatch owner to use
[reversible client tool mappings](kiro-client-tools.md). The default is off.
Unset it and drain the dispatch owner to revert only this feature. Review,
unknown-client admission, model selection and the account limits use
independent controls. Older Usage entries remain readable in either mode.

## Optional Kiro services

Enable `LLM_ACCESS_KIRO_CATALOG_ROTATION=1` on the primary API with
background workers enabled. Every Beijing day, one deterministic slot per
eligible identity is assigned from 00:00 through 00:30, end exclusive.
Admission uses the same account and proxy cooldowns, concurrency leases and
RPM reservations as foreground traffic. Busy accounts and missed slots are
skipped. The worker never replays a backlog. A PostgreSQL claim prevents
repeat upstream starts after a restart. The estimate is reconciled at
midnight. Reading the private dashboard or listing public models causes no
upstream inventory sweep in this mode.

Normal requests reuse full nonempty directories through the next nightly
window, up to 24 hours and 30 minutes. Cold accounts can discover capabilities
when needed. A rejected model has a separate three-minute cooldown. Manual
verification is bounded and can update the directory sooner. Only finished
nonempty catalogs count toward the first observed absence.

The API runs PostgreSQL migration 0133 during startup. The additive migration
uses a two-second lock timeout. Leave the old binary and the event ledger in
place if a cutover needs to roll back. Validate `tracking_since_ms` on the
private security brief after startup. Pre-existing authentication issues
seed the baseline and do not add incidents on installation day. Old catalog
snapshots remain available for the first comparison. Each change belongs to
an account and is removed with that account. There is no new polling job.
Only a rejected refresh credential marks a new re-login requirement. A 401
without this evidence and a provider suspension have distinct labels.
An operator can confirm a recovery through a later successful refresh or
authenticated balance check. Manual enablement alone does not confirm it.

Kiro dispatch treats the configured credit reserve as a hard floor, including
when the last account runs out. A `ready` balance lookup can still report zero.
Reviews and Sol require a known balance above the floor. Ordinary traffic can
use a never-checked account only with a zero reserve. A model HTTP 402 blocks
the upstream identity immediately, including queued requests and aliases.
Eligibility returns after a newer successful balance check above the floor.
Review receipts distinguish a local skip from a model request. If the original
review chain also has no eligible model, review fails closed.

An invalid model ID for `permission-classifier` cools down just that model on
the affected identity, region and profile. Repeated refusals increase the
cooldown from 3 to 15, 30 and then 60 minutes. A successful decision or two
hours without a refusal resets the backoff. This does not revoke Claude access.

Enable `LLM_ACCESS_LIFTGATE_CLAUDE_CODE_ENABLED=1` only alongside the local
gateway. Supply the service credential named `llm-access-liftgate.key`
through systemd LoadCredential and use the same request-cache namespace on
every serving process. The API fails startup if the credential is missing
or unsafe. Keep the private source file in its original owner account.
Do not put credentials in CLI arguments, URLs, environment variables or the
fallback service catalog. The private fallback service inventory exposes
only the policy and availability of this [handoff](fallback-routing-graph.md#protected-liftgate-handoff).

Upgrade the co-located gateway first. Verify the authenticated directory and
recovery store on the same instance before sending protected handoffs. Review
the current recovery state in the Liftgate dashboard. It owns all temporary
files and garbage collection. The llm-access console can fetch one sanitized
record through the private admin API with a matching recovery ID and Usage ID.
The lookup uses the existing service credential and shares the rolling
20-request window with the catalog, handoffs and retries. It runs on demand
and has no periodic refresh. Reading a snapshot already present in Usage
uses no extra request.

Distinguish a loopback send from a confirmed CLI submission. An unverified
fork has no delta to retry on that session. A missing acknowledgement after
Enter has an unknown delivery outcome. Never resubmit it to the same node.
Use the content-free terminal receipt to separate paste, suffix and
authenticated hook failures. Check the
`transfer` section of the attempt for normalized input, the effective prompt
limit, reader acknowledgements and image pruning. An oversized prompt can
use a protected import. A context budget failure, display overflow or full
event queue requires its own diagnosis. A failed or cancelled import may
retain temporary files until the configured cleanup window expires.

## Enabling the terminal Sol pool

Apply migration 132 before enabling the new binary. The additive
`llm_key_route_config.kiro_sol_pool_fallback` column defaults to false.
Existing readers can still decode `codex_fallback`. Configure the shared
private reviewer with an enabled pool including `gpt-5.6-sol`. Verify
ready accounts in the review pool before saving the terminal switch on
individual inference keys. Turning off that switch removes this segment
without rewriting the graph or touching the reviewer. See
[terminal selection](fallback-routing-graph.md#terminal-sol-pool).

## Local liveness requests

An authenticated Kiro Messages or Responses request with a single user
text of `ping` (case insensitive, ignoring surrounding whitespace) and
only basic generation controls can receive `pong` without a route or model.
JSON and SSE responses carry `x-llm-access-local: ping`. Usage records
`special_request_type=local_ping`, zero model tokens and credits, and no
protocol attempts. A probe only establishes that the gateway can respond.
Use the normal model workflow to verify provider permissions.

The original body must fit 8 KiB. Instructions, prior turns, response IDs,
attachments, tool definitions and structured output options follow ordinary
routing. Authentication, active session bans and request limits still apply.
A required moderation review takes the normal policy path.

## Transfer the Kiro rolling window during a same-host API upgrade

The API accepts an optional private service credential named
`llm-access-kiro-rpm` in `CREDENTIALS_DIRECTORY`. With no credential,
startup is unchanged. Keep one API writer per Kiro pool. This transfer
does not coordinate concurrent gateways.

Stop new admissions for the handover and drain existing requests,
reservations and generation streams. If the preceding 60 seconds are
empty, no transfer is needed. Otherwise, snapshot the private account
inventory and its RPM projection. Include every account. Deduplicate
aliases by the same upstream identity the scheduler uses and take the
maximum start count per identity. Abort on inconsistent inventories,
incomplete coverage or any activity while taking the snapshot.

Use a private, one-use file on the host's memory filesystem. Its JSON
object has `version` 1, `captured_at_ms` in Unix milliseconds, and a
`starts` array of pairs. Each pair contains the lower-case SHA-256
hex digest of the routing identity and its positive outstanding count.
Never include credentials or raw account identifiers. Restrict the
file to its owner and remove the temporary service credential source
and override after confirming startup. Do not reuse it for a later cut.
On Linux the mounted service copy may also be root-owned with mode
`0440` when a POSIX ACL grants read access to the service UID only,
with no group or other access. Plain group-readable files are rejected.

Fresh counts are restored to the existing shared Kiro limiter before
serving traffic. Each count occupies a full 60 seconds from restoration
because the source reports counts without individual start times. This
can temporarily overstate occupancy. No Usage event, upstream call,
session or credit is created. Snapshots at least 60 seconds old are
ignored. An invalid handover fails startup, including an unknown identity
or a count above the configured ceiling. The limits are 128 KiB, 1,024
distinct identities and 4,096 total starts. If a rollback cannot consume
the counts, preserve the remaining window before reopening admissions.
