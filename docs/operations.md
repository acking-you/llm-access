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

Enable `LLM_ACCESS_LIFTGATE_CLAUDE_CODE_ENABLED=1` only alongside the local
gateway. Supply the service credential named `llm-access-liftgate.key`
through systemd LoadCredential and use the same request-cache namespace on
every serving process. The API fails startup if the credential is missing
or unsafe. Keep the private source file in its original owner account.
Do not put credentials in CLI arguments, URLs, environment variables or the
fallback service catalog. The private fallback service inventory exposes
only the policy and availability of this [handoff](fallback-routing-graph.md#protected-liftgate-handoff).
