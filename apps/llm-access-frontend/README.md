# llm-access frontend

This React app manages Kiro, Cursor, Grok Build and OpenCode. The StaticFlow
Yew site links here for provider settings, usage and review.

Use the Kiro key workspace to choose Messages or Responses, toggle streaming,
and copy an example that uses an environment variable for the key. Edit the
private review key to configure the optional OpenCode step. The
[API guide](../../docs/services.md#kiro-responses-api) covers stateless calls.


| Operator task | Console path | Source |
|---|---|---|
| Create / list Kiro keys | `/console/kiro/keys` | `src/console/pages/InventoryPage.tsx` (`kiro-keys`) |
| Create / list Cursor and OpenCode keys | `/console/{cursor,opencode}/keys` | `src/console/pages/InventoryPage.tsx` |
| Edit an existing key & fallback routing graph | same pages, key workspace | `src/console/key-editor.tsx`, `src/console/fallback-editor.tsx`, `src/console/fallback-canvas.tsx` |
| Create-key form widgets | dialog on those pages | `TypedActionDialog` / `TypedValueFields` in `src/console/components.tsx` |
| Edit provider accounts & quotas | `/console/{kiro,cursor,opencode}/accounts` | `src/console/account-editor.tsx` |
| Host & process resource telemetry | `/console/system/resources` | `src/console/pages/SystemResourcesPage.tsx` |
| Runtime configuration and fallback credentials | `/console/system/runtime` | `src/console/pages/SettingsPage.tsx` |
| Per-model token pricing | `/console/system/model-pricing` | `src/console/pages/PricingPage.tsx` |
| Proxy slots, bindings, and checks | `/console/system/proxies` | `src/console/pages/ProxiesPage.tsx` |

Numeric create/patch fields such as `quota_billable_limit` must stay JSON
numbers. The typed dialog keeps number inputs for those fields and coerces
numeric strings on submit so Axum does not see `"100000000"` for a `u64`.

The console also keeps the AI Reviewer UI as a first-class workspace in the
same application.

## Local development

```bash
pnpm install --frozen-lockfile
pnpm dev
```

The default development and preview port is `127.0.0.1:19191`. Vite proxies the
control-plane paths to these local services:

| Path | Default target | Override env var |
|---|---|---|
| `/admin/cursor-gateway` | `http://127.0.0.1:19183` | `LLM_ACCESS_CURSOR_ADMIN_TARGET` |
| `/admin/opencode-gateway` | `http://127.0.0.1:19196` | `LLM_ACCESS_OPENCODE_ADMIN_TARGET` |
| `/admin/host-monitor` | `http://127.0.0.1:19092` | `LLM_ACCESS_MONITOR_TARGET` |
| other `/admin` paths | `http://127.0.0.1:19182` | `LLM_ACCESS_ADMIN_TARGET` |
| `/healthz`, `/version` | `http://127.0.0.1:19182` | `LLM_ACCESS_TARGET` |
| `/api/ai-review` | `http://127.0.0.1:19190` | `AI_REVIEW_TARGET` |

The Vite proxy uses loopback destinations. The OAuth manager uses port
`19194`. Operators reach remote admin listeners over private connections. A remote

admin token can be entered from the connection indicator; it is held only in the
current browser tab's `sessionStorage` and sent as `x-admin-token`.

The control-plane proxy streams upstream responses via `node:stream/pipeline` so
backpressure propagates cleanly and upstream sockets close immediately on
browser disconnect. JSON payloads >= 1 KiB are compressed on the fly with zlib
workers (`gzip`) when the browser advertises `Accept-Encoding: gzip`, keeping
large usage-detail payloads fast over remote pb-mapper links.

## Workspaces

- Overview and health signals (`/console`)
- Observability: traffic/failover metrics (`/console/observability`), host &
  process resource telemetry (`/console/system/resources`), unified multi-provider
  Usage logs (`/console/usage`), and Usage Journal / worker state (`/console/journal`)
- Kiro runtime/cache, keys, accounts, health, groups, models, Thinking Guard
  review chains, and Anthropic upstream channels (`/console/kiro/*`)
- Cursor and Grok Build keys, accounts (including optional Grok reset credits), and
  account groups (`/console/cursor/*`)
- OpenCode decision keys, accounts, and account groups (`/console/opencode/*`)
- Policy: moderation categories, blocklist, allowlist, banned sessions
  (`/console/policy/moderation`), and AI Reviewer (`/console/policy/ai-review`)
- System: runtime configuration (`/console/system/runtime`), per-model pricing
  (`/console/system/model-pricing`), and proxy slots / bindings / checks
  (`/console/system/proxies`)

The client treats the llm-access HTTP API as the source of truth. Raw detail
drawers apply an additional browser-side redaction pass before rendering or
copying fields whose names look like credentials. Credential-bearing proxy URLs
are rendered without their username and password components.

## Quality gates

```bash
pnpm typecheck
pnpm test:runtime\npnpm test:usage\n
pnpm build
python3 ../../scripts/ci_affected.py self-test
```

## Runtime configuration

The runtime workspace groups fields by purpose and supports cross-group search,
changed-fields filtering, sparse updates, and confirmation before discarding
edits. Fallback URL, model, and API key are edited together; the current API key
is visible by default, with hide and copy controls. Clearing an existing key
requires confirmation and sends an explicit empty string; unrelated updates do
not resend the secret.

Both GET and POST `/admin/llm-gateway/config` return the current
`moderation_fallback_api_key` after the existing administrator access check,
with `Cache-Control: no-store`. Shared runtime-config serialization remains
redacted. This credential is held in page state, not browser storage. Release
the matching API and console together; the console intentionally relies on the
admin response for the current value.
