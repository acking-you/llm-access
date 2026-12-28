# Kiro operator console

From this directory, use Node 24+ and the pinned pnpm to run from source.

```sh
pnpm install --frozen-lockfile
pnpm console
```

Open the printed URL, normally <http://127.0.0.1:19191/console>. Stop with Ctrl+C.
For distribution, run `pnpm build` once and copy **only**
`dist/llm-access-console.cjs`. On a machine with Node, run
`node llm-access-console.cjs --port 19191`. Port 0 selects a free port.
The file contains the HTML, bundled React pages, lazy modules, fonts and icons.
No Vite process, package install or static file server is needed at runtime.
`pnpm preview` starts the last packaged file. `pnpm dev` still provides hot reload.

## Process boundaries

The CLI serves the UI on IPv4 loopback and streams same-origin requests to
existing private services. It does not start a gateway, database, OAuth manager
or review worker. Use a private tunnel to reach remote listeners. Configure
HTTP(S) origins at launch, without URL credentials, path prefixes or queries.

| Service | Default local port | Environment variable |
|---|---:|---|
| Gateway health and version | 19182 | `LLM_ACCESS_TARGET` |
| Kiro, usage and policy administration | gateway port | `LLM_ACCESS_ADMIN_TARGET` |
| Review and moderation | 19190 | `AI_REVIEW_TARGET` |
| Host telemetry | 19092 | `LLM_ACCESS_MONITOR_TARGET` |

Enter an admin token in the connection dialog when needed. It stays in the
tab's session storage. The CLI sends it only on admin routes. OAuth opens its
existing isolated manager on port 19194. Keep all of these listeners private.

## Operator paths

| Task | URL |
|---|---|
| Kiro metrics, reviewer, cache and journal | `/console` |
| Session evidence, human decisions, keywords and allowlist | `/console/policy/moderation` |
| Asynchronous jobs, model profiles, prompts and rollback | `/console/policy/ai-review` |
| Per-key inference graph, model preview and request links | `/console/policy/fallback` |
| Shared reviewer, Thinking Guard and policy rejection targets | `/console/system/runtime` |
| Key switches, accounts, routing groups and models | `/console/kiro/keys`, `/console/kiro/accounts`, `/console/kiro/groups`, `/console/kiro/models` |
| Request and attempt history | `/console/usage` |

Review and inference have distinct chains. Applying a graph updates the draft.
Saving the route patches only that key's fallback field and loads the normalized
response. Saving a reusable service in the canvas writes that shared service
immediately. See the [routing contract](../../docs/fallback-routing-graph.md).
Historical usage and configured managed targets retain their original identities.

## Verification

Run `pnpm typecheck`, `pnpm test` and `pnpm build`. The build uses fresh Vite
output in memory, atomically replaces the CLI and smoke-tests it on a temporary
port. The smoke test only requests embedded assets.
