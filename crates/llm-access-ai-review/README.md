# llm-access-ai-review

A local AI-assisted moderation console and worker for the `llm-access` gateway.
It batch-reviews banned moderation sessions with a configurable model, applies
unban / keep-banned decisions through the existing admin API, and provides an
operator console for moderation management.

## What it does

- **AI review worker** — scans banned sessions, asks the configured model
  (via [`rig`](https://docs.rs/rig-core)) to decide whether each ban is a false
  positive, and applies the decision through the admin API. Runs on demand or on
  a background loop. Decisions are recorded per session so the console can show
  what the bot saw, asked, decided, and wrote.
- **Default-deny policy** — the review prompt keeps a session banned unless the
  *entire* request is unambiguously benign (a wrong keyword or category is never
  grounds to unban). An unban is additionally refused below a confidence floor.
- **Configurable prompts** — the review system prompt, review user template,
  completion probe, and keyword-extraction instruction are stored in the DB and
  editable from the console. Un-customized defaults refresh from source on
  connect; operator edits are preserved.
- **Moderation management** — the console proxies the admin moderation endpoints
  so operators can manage the keyword blocklist, range-scoped allowlist, and
  categories, view gate stats, and browse banned sessions (filter by status /
  review-state, sort, paginate) with each session's latest AI verdict shown
  inline. An allowlist phrase exempts only blocklist hits fully contained by
  that same phrase; it never skips the rest of a request.
- **AI keyword extraction** — feed pasted content or a banned session to the
  model to propose high-risk keyword candidates; the operator reviews, edits,
  and approves which to write to the blocklist. Nothing is written without the
  human approval step.

## Running

```sh
# HTTP API used by the TypeScript console (default 127.0.0.1:19190)
llm-access-ai-review serve --bind 127.0.0.1:19190

# One-off CLI batch
llm-access-ai-review run --limit 50
```

Configuration is read from the environment (optionally sourced from the
`--env-file`, default `/mnt/llm-access/config/neon.env`):

| Variable | Purpose |
|---|---|
| `LLM_ACCESS_CONTROL_DATABASE_URL` / `DATABASE_URL` | Neon/Postgres control DB |
| `LLM_ACCESS_AI_REVIEW_ADMIN_BASE_URL` / `LLM_ACCESS_ADMIN_BASE_URL` | admin API base (default `http://127.0.0.1:19182`) |
| `LLM_ACCESS_ADMIN_TOKEN` / `ADMIN_TOKEN` | admin API token forwarded on privileged calls |
| model API-key env vars | per model profile (`api_key_env`) |

The console (`apps/llm-access-frontend`) is a Vite + React app. For local
operator use, run `pnpm build && pnpm preview`; the preview server proxies `/api/ai-review`
to the backend. Fonts are bundled locally, so it runs offline.

## Security & deployment model

The console backend is an **operator-local tool**. It binds `127.0.0.1` by
default, has no browser-facing CORS allowlist, and is expected to be consumed
through the bundled UI (or another same-origin proxy) rather than called
cross-origin from arbitrary web pages.

Remote operator access should go through
[pb-mapper](../../tools/pb-mapper) or another authenticated tunnel/reverse
proxy that terminates on the local UI/backend pair. The privileged actions
(unban, blocklist writes, category changes) still run with the admin token held
server-side and forwarded to the local `llm-access` admin API, which remains
local-only / token-guarded.

> **Do not bind the console API to a public interface directly.** If you expose
> it remotely, put an authenticated proxy in front of it and keep the browser on
> the same origin as the API.
