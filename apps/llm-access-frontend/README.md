# llm-access frontend

This is the live llm-access operations console. Operators create and edit Codex
and Kiro keys here, not in StaticFlow's Yew `/admin/llm-gateway*` or
`/admin/kiro-gateway*` pages. Those StaticFlow routes are handoff pages into
this app unless the parent was built with `STATICFLOW_ENABLE_LEGACY_LLM_ADMIN=1`.

| Operator task | Console path | Source |
|---|---|---|
| Create / list Kiro keys | `/console/kiro/keys` | `src/console/pages/InventoryPage.tsx` (`kiro-keys`) |
| Create / list Codex keys | `/console/codex/keys` | `src/console/pages/InventoryPage.tsx` (`codex-keys`) |
| Edit an existing key | same pages, key workspace | `src/console/key-editor.tsx` |
| Create-key form widgets | dialog on those pages | `TypedActionDialog` / `TypedValueFields` in `src/console/components.tsx` |
| Runtime configuration and fallback credentials | `/console/system/runtime` | `src/console/pages/SettingsPage.tsx` |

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

| Path | Default target |
|---|---|
| `/admin/cursor-gateway` | `http://127.0.0.1:19183` |
| other `/admin` paths | `http://127.0.0.1:19182` |
| `/healthz`, `/version` | `http://127.0.0.1:19182` |
| `/api/ai-review` | `http://127.0.0.1:19190` |

The Cursor target is a separate local pb-mapper subscription to the
`llm-access-cursor` process. Override these targets with
`LLM_ACCESS_CURSOR_ADMIN_TARGET`, `LLM_ACCESS_ADMIN_TARGET`,
`LLM_ACCESS_TARGET`, and `AI_REVIEW_TARGET`. A remote admin token can be
entered from the connection indicator; it is held only in the current browser
tab's `sessionStorage` and sent as `x-admin-token`.

The `/admin` proxy buffers each control-plane response before returning it.
This keeps the response boundary intact when the preview service itself is
published through a pb-mapper TCP tunnel. Large JSON responses are gzip
compressed when the browser supports it so usage-detail payloads remain usable
over slower remote links.

## Workspaces

- Overview and health signals
- Usage metrics, proxy traffic, request-level Codex and Kiro usage
- Usage Journal and worker state
- Codex keys, accounts, account groups, imports, and review queues
- Kiro runtime/cache, keys, accounts, health, groups, models, and Anthropic
  upstream channels
- Moderation categories, blocklist, allowlist, banned sessions, and AI Reviewer
- Runtime configuration, proxy slots, provider bindings, checks, and traffic

The client treats the llm-access HTTP API as the source of truth. Raw detail
drawers apply an additional browser-side redaction pass before rendering or
copying fields whose names look like credentials. Credential-bearing proxy URLs
are rendered without their username and password components.

## Quality gates

```bash
pnpm typecheck
pnpm test:runtime # Node.js 24; pure configuration-editing regression tests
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
