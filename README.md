# llm-access

Private workspace for StaticFlow's managed LLM gateway services. It owns the
Codex, Kiro, Anthropic-pool, image, moderation, persistence, migration, usage
journal, and AI-review implementations.

The public StaticFlow repository consumes this repository as the
`deps/llm-access` submodule. Build this workspace directly.

The live operator console (Codex/Kiro keys, accounts, usage, moderation) is
`apps/llm-access-frontend`, not StaticFlow's Yew admin. See that app's README
and this repository's `AGENTS.md`.

```bash
export CARGO_TARGET_DIR=/mnt/wsl/data4tb/static-flow-data/cargo-target/llm-access
cargo test --workspace --jobs 8
cargo clippy --workspace --all-targets --jobs 8 -- -D warnings
```

Runtime credentials and production configuration are never committed.

The standalone [`llm-access-oauth`](crates/llm-access-oauth/README.md) binary
provides remote Codex/Grok device authorization, Cursor remote link authorization,
quota inspection, and atomic OAuth/account replacement with an embedded Web UI.

## Cursor Responses interoperability

Cursor's Messages-to-Responses converter reports inclusive `input_tokens`
(ordinary input plus cache reads and writes), with separate
`input_tokens_details.cached_tokens` and `cache_write_tokens` counters.
`total_tokens` is input plus output, without counting cache tokens twice.
Streaming and non-streaming responses use the same conversion.

The model catalog advertises Cursor's hosted web search via
`supports_backend_search: true`. Responses clients must request
`{"type":"web_search"}` in `tools` to enable it; a custom function with that
name stays client-owned. Grok catalog entries retain their model-specific
search support. Hosted calls use Responses search lifecycle/output items and
can be replayed in subsequent requests.

## Codex alignment and Astra pricing

The bundled catalog tracks `openai/codex` commit
`8e4b7d31dede18adba90479cab2bbf75c258ad40` (client contract `0.153.0`).
GPT-6-Astra uses Responses Lite; local `ultra` resolves to the upstream catalog's
multi-agent effort (`xhigh` for Astra). Unpublished daybreak models are excluded.
Account-specific model availability remains controlled by the upstream account.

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
