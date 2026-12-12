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
  - Codex image gateway (`llm-access-codex-image.service`, `127.0.0.1:19082`):
    `scripts/release_llm_access_cloud_codex_image_only.sh`
  - OpenCode decision gateway (`llm-access-opencode.service`, `127.0.0.1:19085`):
    `scripts/release_llm_access_cloud_opencode_only.sh`
  - Cursor / Grok gateway (`llm-access-cursor.service`, `127.0.0.1:19090`):
    `scripts/release_llm_access_cloud_cursor_only.sh`
  - Antigravity gateway (`llm-access-antigravity.service`, `127.0.0.1:19095`)
    and standalone OAuth manager (`llm-access-oauth.service`, `127.0.0.1:19194`):
    `scripts/release_llm_access_cloud_antigravity_only.sh` (when OAuth is
    unaffected, replace only `llm-access-antigravity` without bouncing OAuth)
  - Host & process monitor (`llm-access-monitor.service`, `127.0.0.1:19092`):
    independent binary reading `/proc` and cgroup v2 into local SQLite WAL
- Never expose provider `/admin/*` or `:19194` OAuth endpoints on public Caddy
  routes; operators reach them exclusively through local pb-mapper subscriptions
  or authenticated SSH loopback tunnels.
- A release is complete only after the targeted service is active, its deployed
  binary matches the intended child-repository revision, restart counters are
  stable, and a focused health or real gateway request succeeds. A transient
  connection refusal during restart is not the final result.
