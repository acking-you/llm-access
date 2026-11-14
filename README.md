# llm-access

Private workspace for StaticFlow's managed LLM gateway services (20 Rust crates
+ standalone React/Vite console). It owns the Codex, Kiro, Anthropic-pool,
Cursor/Grok, Antigravity, OpenCode decision, Codex image, OAuth manager,
host/process monitor, moderation, Neon Postgres persistence, Valkey request
cache, SQL migrations, usage journal / tiered DuckDB analytics, and AI-review
implementations.

The public StaticFlow repository consumes this repository as the
`deps/llm-access` submodule. Build this workspace directly.

The live operator console (Codex, Kiro, Cursor/Grok, Antigravity, and OpenCode
keys/accounts/groups, fallback routing graphs, usage, host resources, model
pricing, proxies, moderation, and AI review) is `apps/llm-access-frontend`, not
StaticFlow's Yew admin. See that app's [README](apps/llm-access-frontend/README.md)
and this repository's [AGENTS.md](AGENTS.md).

```bash
export CARGO_TARGET_DIR=/mnt/wsl/data4tb/static-flow-data/cargo-target/llm-access
cargo test --workspace --jobs 8
cargo clippy --workspace --all-targets --jobs 8 -- -D warnings
```

Runtime credentials and production configuration are never committed.

## Cloud Service Topology

| Binary / Unit | Default Bind | Responsibility |
|---|---|---|
| `llm-access` (`llm-access.service`) | `127.0.0.1:19080` | Main Codex/Kiro gateway, shared `/admin/llm-gateway*` & `/admin/kiro-gateway*`, Neon control plane, Valkey request cache, background status refreshers, hot usage journal producer |
| `llm-access-usage-worker` (`llm-access-usage-worker.service`) | `127.0.0.1:19081` | Sealed journal consumer, local active DuckDB + JuiceFS archived DuckDB segments, packed detail blobs, usage query endpoints |
| `llm-access-codex-image` (`llm-access-codex-image.service`) | `127.0.0.1:19082` | Independent Codex image-generation gateway |
| `llm-access-opencode-gateway` (`llm-access-opencode.service`) | `127.0.0.1:19085` | Typed OpenCode decision gateway (`jev-1.13-free`) for Kiro Thinking Guard review + `/admin/opencode-gateway*` (see [docs/opencode-decision-gateway.md](docs/opencode-decision-gateway.md)) |
| `llm-access-cursor` (`llm-access-cursor.service`) | `127.0.0.1:19090` | Cursor & Grok Build/Bot data plane (`/api/cursor-gateway/v1/*`) + `/admin/cursor-gateway*` |
| `llm-access-monitor` (`llm-access-monitor.service`) | `127.0.0.1:19092` | Standalone Linux `/proc` + cgroup v2 + PSI + JuiceFS sampler backed by SQLite WAL |
| `llm-access-antigravity` (`llm-access-antigravity.service`) | `127.0.0.1:19095` | Antigravity data plane (`/api/antigravity-gateway/v1/*`) + `/admin/antigravity-gateway*` |
| `llm-access-oauth` (`llm-access-oauth.service`) | `127.0.0.1:19194` | Loopback OAuth manager for Codex, Grok, Cursor, and Antigravity credentials + console handoff |
| `llm-access-ai-review` (`sf-ai-review`, local tmux) | `127.0.0.1:19190` | Local AI review workspace backend proxied through `apps/llm-access-frontend` |

### Kiro session identity and cache routing

Kiro preserves IDE conversation and root IDs, including `sess_<uuid>` and
opaque IDs up to 128 UTF-16 code units. New conversations use `sess_<uuid>`;
oversized or control-character IDs are deterministically encoded. Existing
Messages, Chat and Responses conversion paths retain common session headers,
metadata, conversation/thread IDs and parent/root lineage. A shared user ID or
prompt-cache key is not treated as a conversation ID. Requests without an ID
can recover a unique completed-history anchor; ambiguous histories start a
new conversation. Native retries preserve the original leaf and root IDs.

Account ownership is scoped by API key, root conversation and model, and is
reserved before dispatch. Short contention on the owner is queued before
account fallback; otherwise the longest known warm prefix precedes cold
selection, within configured model/account-group preferences. MCP searches
may reuse the owner but cannot overwrite it. Prefix evidence is scoped by
account identity and actual model, includes the transmitted system prompt,
and is a local estimate rather than proof of an upstream cache hit.

When the existing request-cache Valkey configuration is present, ownership,
lineage and completed-history anchors use shared storage with atomic ownership
updates. Without it, state remains process-local. Defaults are 4,096 local
records and a six-hour TTL, configurable through
`LLM_ACCESS_KIRO_SESSION_AFFINITY_MAX_ENTRIES` and
`LLM_ACCESS_KIRO_SESSION_AFFINITY_TTL_SECONDS`.
`LLM_ACCESS_KIRO_AFFINITY_WAIT_MS` controls the affinity wait (default 30,000 ms,
range 1–300,000); cold-pool admission has the same bounded wait separately.

Usage retains key-scoped session fingerprints, source, branch status,
ownership decisions, previous/selected accounts, waits, fallback causes,
estimated warm-prefix tokens and persistence errors even with full request
logging disabled. The console displays this evidence for individual attempts
inside a consolidated fallback request. Actual provider cache counters and
credits retain their existing separate Usage fields.

The standalone [`llm-access-oauth`](crates/llm-access-oauth/README.md) binary
provides remote Codex/Grok device authorization, Cursor remote link authorization,
quota inspection, and atomic OAuth/account replacement with an embedded Web UI.

## Cursor Responses interoperability

Cursor's Messages-to-Responses converter reports inclusive `input_tokens`
(ordinary input plus cache reads and writes), with separate
`input_tokens_details.cached_tokens` and `cache_write_tokens` counters.
`total_tokens` is input plus output, without counting cache tokens twice.
Streaming and non-streaming responses use the same conversion.

Usage is captured from Cursor's real `TurnEnded` **before** a same-update
client-tool handoff can finalize the response. Buffered and live paths share
the same optional-counter model; an explicit zero replaces any estimate, and
an absent counter never becomes a cache miss. A native MCP handoff must still
return immediately: waiting for the final upstream turn while Cursor is
waiting for a client tool result would deadlock.

Successful native Cursor requests return input, cache and output counters on
both Responses and Messages. Reported values, including explicit zeroes, take
precedence. Missing input/output use local prompt/output estimates. Missing
cache reads use the key's optional `cursor_cache_hit_rate_bps` (0–10000,
default 0); missing cache writes and reasoning default to zero. Wire
`usage.estimation` marks each filled field, so an estimate is never presented
as a measurement. Grok keeps its upstream usage and ignores this policy.

The same counts enter successful Cursor usage records and rollups. Raw optional
upstream counters remain in `cursor_usage`; `cursor_usage_accounting` and
`cursor_usage_estimation` retain resolved counts and provenance. `usage_missing`
continues to identify missing upstream input/output or cache breakdowns, even
when estimated accounting is available. Failed requests do not acquire token
estimates, and historical records remain unchanged. Codex model-chain source
keys propagate their own rate through authenticated internal hops; their usage
details retain the downstream estimation flags. See
[per-key usage configuration](docs/codex-key-fallback.md#cursor-usage-估算).

The model catalog advertises Cursor's hosted web search via
`supports_backend_search: true`. Responses clients must request
`{"type":"web_search"}` in `tools` to enable it; a custom function with that
name stays client-owned. Grok catalog entries retain their model-specific
search support. Hosted calls use Responses search lifecycle/output items and
can be replayed in subsequent requests.

## Codex alignment and Astra pricing

See [Codex 会话身份映射与账号路由](docs/codex-identity-routing.md) for the
source-backed design, seven diagrams, routing calculations, and troubleshooting.
A [standalone HTML edition](docs/codex-identity-routing.html) includes rendered diagrams.

The bundled catalog tracks `openai/codex` commit
`78245b47af2a7aafcabe025828ceecca69db4df1` on upstream main (CLI identity
`0.155.1`, the newest stable release). That release branched before this commit,
so the catalog includes mainline changes the released CLI does not carry.
Each version migration advances only the default it supersedes (88, then 103);
runtime-cache v11 prevents pre-migration cached settings from masking the new
default after restart.
GPT-6-Astra uses Responses Lite; local `ultra` resolves to the upstream catalog's
multi-agent effort (`xhigh` for Astra). Unpublished daybreak models are excluded.
Account-specific model availability remains controlled by the upstream account.

The mainline catalog retires GPT-5.2 and GPT-5.4-mini. Original image detail is
normalized according to model capability and removed for Responses Lite.
Quota handling recognizes upstream credit-balance and organization/project
limit codes, including `error.type=insufficient_quota`. HTTP clients keep only
allowlisted ChatGPT infrastructure cookies (including `__oailb`); jars remain
in memory and follow URL scope, expiry, and the provider client's proxy lifetime.

Admin Codex account responses include `rate_limit_buckets` with primary and
secondary `resets_at` timestamps in Unix **seconds**, plus `subscription` with
`active_start`, `active_until`, and `last_checked_at` in Unix **milliseconds**.
Subscription fields are entitlement metadata from the persisted upstream ID
token; they do not promise automatic renewal or a next billing date. Missing
claims remain unknown. The console displays both dates and snapshot timestamps.
Disabled accounts leave the scheduled refresh queue while retaining the last
successful quota snapshot and subscription metadata across restarts. Failed
refreshes retain prior quotas and expose the latest error separately. Anonymous
public status continues to include active accounts only.

HTTP and WebSocket accept `/v1/guardian` and `/v1/guardian-classifier`, including
the existing gateway prefixes. They preserve review instructions and
`client_metadata.parent_response_id`, omit `service_tier`, and support the
classifier's `tool_choice: "none"`. Parent inference can forward
`guardian_credits_requested`; upstream determines credit eligibility.
`persistent` reasoning is sent as `disabled`, and durable `configuration_update`
items are retained. Astra advertises `supports_experimental_context`.

Subagents prefer the account associated with `parent_thread_id` from Codex turn
metadata or `x-codex-parent-thread-id`. Request body metadata takes precedence
over WebSocket handshake metadata. The lookup is scoped to the authenticated
gateway key and indexes parent threads independently from root session IDs;
children keep their own thread/cache identity and strict rejection state.
Affinity remains a preference subject to account availability and concurrency.

Explicit `gpt-reserve` requests are accepted through native Responses and retain
client-provided model settings. Reserve is advertised only when the upstream
account catalog includes it; the gateway does not switch models automatically.
Usage refresh requests reserve quota metadata and preserves bucket `allowed`
and `normal_model_slug`. The latter is display metadata, never a model rewrite.

[Astra standard prices](https://developers.openai.com/api/docs/models/gpt-6-astra)
are USD 10 / 1 / 12.5 / 50 per million ordinary-input / cache-read / cache-write /
output tokens. Account costs separately accumulate raw request pricing buckets:
Priority 2x, Flex 0.5x; over 272,000 input tokens, all input/cache rates are 2x
and output is 1.5x, with tier multipliers applied on top. Existing Key quota
weights and customized model prices are unchanged. Actual upstream response
`service_tier` is used, not the requested tier or Key multiplier.

Responses `input_tokens_details.cache_write_tokens` is preserved (and mapped to
Chat Completions / Messages usage), stored in the existing Codex usage metadata,
and exposed in account costs and the console. Non-read input counters keep their
historical meaning, including writes; ordinary input cost subtracts writes first.
Historical rollups without per-request metadata remain standard-priced and are
not retrospectively split. Public prompt-cache request options are not inferred
to be supported by the separate ChatGPT Codex backend wire contract.

Migration 78 is additive to the account rollup table. The control-rollup journal
uses explicit `LLMRJNL2` / schema 2 records; the new reader also accepts V1 files.
Upgrade rollup consumers before producers. Before downgrading a consumer, drain
V2 files with the new reader; older readers cannot safely read V2 pricing data.
In the current deployment the API runtime owns both this backlog's producer and
consumer, so they upgrade together. The raw usage-event journal format is
unchanged; this change does not require restarting the separate usage worker.

## Optional Grok reset service

Grok reset inventory and redemption are disabled by default. To opt in, start
the separately installed browser verification service and configure the Cursor
process with `CCP_GROK_RESET_ENABLED=true` and
`CCP_GROK_CLEARANCE_SOLVER_URL=http://127.0.0.1:8191/v1`. A solver URL or an
account's automatic-reset policy alone does not enable browser work.

Before any browser or reset request, all accounts share one lightweight
`GET /health` check (three-second deadline). A missing/misconfigured service,
failed health check, or failed browser verification latches the process-wide
reset state to `unavailable`. There is no timed retry: restore the solver and
restart the Cursor process to check again. The dedicated automatic-reset loop
exits when disabled/unavailable; ordinary identity, model, and allowance
refreshes continue without reset inventory calls. Redemption is never retried
automatically after submission.

The authenticated `GET /admin/cursor-gateway/grok-reset/status` endpoint returns
`state`, `callable`, and a sanitized `message`. Inventory responses also include
this as `reset_service`; disabled/unavailable inventory has
`available_count: null` and no cards, rather than reporting an empty upstream
inventory as a successful read. The console displays the state and disables
redemption. Manual redemption returns HTTP 503 when the service is disabled or
unavailable. This state only describes reset preparation, not account health
or a guarantee that the upstream will accept a card.

## CI database

The Rust CI job runs Postgres integration tests on a temporary, schema-only
Neon branch. Configure these repository-level GitHub Actions values:

- Secret `NEON_API_KEY`: a project-scoped Neon API key.
- Variable `NEON_PROJECT_ID`: the Neon project that owns
  `llm_access_control` and the `llm_access_owner` role.

The workflow exports the temporary connection string as `TEST_POSTGRES_URL`,
deletes the branch after the tests, and also sets a one-day expiration as a
cleanup guard.

The workspace pins the MIT-licensed `StaticFlow-AI/jieba-rs` snapshot used by
moderation so builds do not depend on an account-owned GitHub fork.
