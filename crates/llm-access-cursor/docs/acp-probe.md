# Cursor protocol

`llm-access-cursor` speaks Cursor's HTTP/2 Connect `AgentService/Run`
protocol, not ACP stdio.

- OAuth account pool is stored in Postgres (`llm_cursor_accounts`)
- Local `~/.config/cursor/auth.json` is imported when the pool is empty
- Native Read/Write/Bash and hosted web_search / web_fetch are bridged for
  Claude Code
- Fable 5 is advertised as `claude-fable-5[1m]`

Operator visualization: `/status` and `/admin/cursor-gateway/*`.
Usage events use `provider_type=cursor`.
