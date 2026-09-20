# Grok Bot model, fallback and protocol release

Scope: publish the verified Bot catalog, include Bot default in authenticated
Cursor-channel fallback, improve request/tool conversion and retain observable
account/model/tool/usage provenance. The user authorized production publication.

Evidence: desktop 0.57.1 and host d31e22f, plus real inference probes on
2026-09-20. AvailableModels is a shared catalog, not the Bot entitlement list.
Verified IDs: default, grok-4.6, grok-4.5, composer-2.5, gpt-5.6-luna,
gpt-5.4-mini, claude-haiku-4-5, gemini-3.1-pro, gemini-3-flash,
gemini-2.5-flash. Public Bot IDs use the grok-bot: prefix.

Acceptance:

- Public catalog excludes unverified Bot models even with an old persisted
  shared catalog. Other providers' catalogs remain independent.
- Authenticated fallback exhausts its authorized Cursor/Grok accounts before
  grok-bot:default, and only then returns to the configured outer chain.
  Ordinary explicit model requests retain their model/transport selection.
  Account groups, concurrency/RPM, review policy and cancellation still apply.
- Messages and Responses cover streaming/buffered text, reasoning, images,
  documents, function/custom/namespaced tools and matching tool histories.
  Hosted search/fetch execute on the selected Bot account and expose native
  downstream tool lifecycle events. Unsupported constraints fail explicitly.
- Usage records distinguish requested/effective model, provider/account attempts,
  conversion decisions, token provenance and hosted tool invocations/errors.
- Exact-diff review, scoped formatting, workspace tests and zero-warning Clippy;
  isolated Postgres only. Child publication precedes parent gitlink publication.
- Deploy affected cloud binaries including the earlier OAuth fix; verify binary
  revision/SHA, health, restart counters, real requests and correlated Usage.
  Preserve the usage worker and unrelated services/dirty work.

Unrelated pre-existing work: antigravity-protocol/src/provider.rs and
docs/codex-turn-state.md must remain outside this release.

## Verification before publication

- Dedicated local review covered model admission, authenticated route ownership,
  account permits, cancellation, upstream error propagation, foreign reasoning,
  conversion constraints and usage attribution.
- Full workspace: 3,226 passed, 2 optional live-Valkey tests ignored; isolated
  PostgreSQL integration tests ran. Workspace/all-target Clippy passed with
  `-D warnings` (the Redis dependency reports an existing future incompatibility).
- Real Bot account: default Messages, streaming Responses, inline text document,
  image recognition and authenticated fallback from an unavailable Grok pool
  completed. Default resolved upstream to `cursor-grok-4.5-high`.
- Real Grok 4.6: Messages and Responses function calls and result continuation
  completed; both returned the fixture token. Hosted search returned five
  documents; hosted fetch retrieved example.com. Both continued inference and
  recorded two inference rounds plus tool duration/status and invocation IDs.
- Upstream limitation reproduced: default and Haiku tool-bearing requests can
  return `ERROR_PROVIDER_ERROR` / 429 despite successful text inference. Do not
  claim every catalog model supports every modality. Keep the requested Bot
  default for fallback and propagate its error to the outer configured chain;
  do not silently replace it with another named Bot model.

Production acceptance is recorded in the integration repository release record.
No credentials or raw live-probe payloads are committed.
