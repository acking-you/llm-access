# Grok Build protocol alignment

The reference checkout is `xai-org/grok-build` at
`2bdd1d6a6369de0e8c68132ea4539e9abd9e14a8` (CLI `1.0.45`). This audit covers
the managed Grok Build inference path, including the gateway's Messages
translation and native Responses forwarding. Grok Bot and the consumer billing
reset RPC are separate protocols.

## Contract and implementation

| Area | Upstream contract | Gateway behavior |
| --- | --- | --- |
| Endpoint and authentication | JSON `POST /v1/responses`; Bearer plus `X-XAI-Token-Auth` | Managed account credentials and proxy selection remain authoritative; callers cannot replace auth or CLI version headers. |
| Client identity | Version from `xai-grok-version`, `grok-shell` identifier/User-Agent, default interactive mode, inference authentication-response marker | Shared identity for inference and account metadata; `CCP_GROK_CLIENT_VERSION` updates both version header and User-Agent. |
| Request identity | Conversation, session, request, model and optional agent/turn/retry headers | Reuse admitted client/session ids; cache key defaults to conversation id. Model header always matches the resolved body model. Optional native agent/turn/retry/detector headers are bounded and filtered. No new session map. |
| Defaults | `store: false`, include `reasoning.encrypted_content`, concise summary | Applied to both request paths; explicit storage, summary and include controls are retained. |
| Reasoning input | Original ordered reasoning items; omit output-only `status`; content needs `reasoning_text` discriminator | Preserve native ids and encrypted payloads and normalize these fields before sending. |
| Messages reasoning replay | Responses reasoning has no direct Anthropic item equivalent | Carry the original item in an opaque `grok_reasoning_v1:` thinking signature. Restore it on a later Messages or Responses turn; never send the envelope upstream. Foreign thinking signatures are not treated as Grok state. |
| Multimodal input and tool output | Images use `input_image`; function output can be a string or text/image parts | Preserve images and their order in tool results. Image content uses a real enum variant, so ordinary text cannot become an image through a sentinel prefix. |
| Sampling and structured output | `temperature`, `top_p`, `text.format` JSON schema | Messages controls are translated and validated; schema is strict and named `structured_output`, as in the CLI. Native Responses fields remain native. |
| Tool controls | Function choice, parallel calls, optional `stream_tool_calls` | Translate `disable_parallel_tool_use` and `eager_input_streaming`; retain existing function/schema and hosted-search conversion rules. |
| Hosted search history | `web_search_call` and server-owned `custom_tool_call` X-search items remain native input | Shared compatibility lowering preserves Grok-owned `x_*` calls. Explicit client tools with matching names still follow the client-tool mapping. |
| SSE framing | Eventsource framing, optional UTF-8 BOM, `[DONE]`, required Responses terminal event | BOM works across byte boundaries; `[DONE]` alone is not success. Premature native EOF emits one failure, and terminal completion stops relay; JSON/SSE payloads are re-encoded to carry provider provenance. |
| Function arguments | Delta and final argument snapshots | Reconcile a final snapshot with its emitted prefix, emit only the missing suffix, reject disagreement, and bound both delta and final payloads. |
| Failures and retries | Nested/flat error events; `Retry-After`; `x-should-retry: false` veto | Preserve error details and retry headers. A veto stops credential refresh, account rotation, shared account/transport retries, and outer same-node retries. The configured next-node policy remains authoritative. HTTP status normalization remains the gateway's public contract. |
| Model metadata | Context window, completion limit and models ETag response headers | Retained by the Grok adapter. The shared streaming dispatcher may strip attempt-specific headers when it can still switch providers before committing output. |
| Usage | Billable usage and `context_details` are separate | Preserve actual input, cached input, output and provider cost details. Never substitute the CLI UI's post-compaction context estimate for billable tokens. |

## Bounds and deliberate gateway choices

- SSE frames and function arguments remain capped at 1 MiB; incomplete client
  functions remain capped at 128. Completed item-id mappings are released.
- Native reasoning replay is limited to 512 KiB before base64 encoding. It is
  carried by the request/response, with no disk storage or resident session cache.
- Existing request admission, account permits, proxy routing, header deadlines,
  stream idle deadlines and buffered-response limits remain in force.
- The gateway does not invent a CLI machine agent id, deployment id, user id,
  turn counter or remote model setting. Optional client protocol values are
  forwarded only when present and allowed; credentials remain account-owned.
- The CLI enables zstd only after the exact origin advertises it in remote
  settings. This adapter sends plain JSON; it does not assume compression
  support or maintain a remote-settings cache. This is the CLI's supported
  uncompressed request format.
- The gateway retains explicit model eligibility/reasoning policy and its
  existing schema/hosted-search adaptations. CLI UI, local tools, session
  persistence, remote workspaces, telemetry upload and consumer billing reset
  operations are outside the inference wire contract.

## Source anchors and regression coverage

Reference source paths are relative to the Grok Build checkout:

- `crates/codegen/xai-grok-sampler/src/client.rs`: headers, Responses defaults,
  HTTP errors, model metadata and eventsource framing.
- `crates/codegen/xai-grok-sampling-types/src/conversation/responses.rs`:
  ordered input, reasoning replay, multimodal function output, tool declarations
  and structured output.
- `crates/codegen/xai-grok-sampling-types/src/error.rs`: retry veto semantics.
- `crates/codegen/xai-grok-shell/src/util/config/resolve/request_compression.rs`:
  exact-origin compression capability negotiation.
- `crates/codegen/xai-grok-shell/src/session/acp_session_impl/turn.rs`:
  session/turn/retry identity on actual sampling requests.

Regression tests use real local HTTP transport for both Messages/Responses and
streaming/buffered paths. They also cover thinking replay through a tool turn,
byte-fragmented BOM/SSE, model-header consistency, final function arguments,
native X-search history versus explicitly declared client tools, premature EOF,
retry vetoes at both adapter and shared-dispatch boundaries, and resource limits.


## Cross-provider fallback and replay

Both native Responses output (JSON, output-item events and completion snapshots)
and Messages thinking signatures carry `grok_reasoning_v1:` plus base64 of the
original bounded item. This is a source/format marker, not encryption or an
authorization credential. The original Grok ciphertext remains opaque.

On a later Grok turn the adapter restores the original id, content and ciphertext.
The authenticated internal fallback's plaintext conversion now recognizes Grok
state and retains it until the Grok boundary. A turn returning to native Codex
(HTTP or WebSocket) or Kiro instead retains readable assistant context and removes
the foreign opaque state. Ciphertext with no readable summary cannot reconstruct
missing history. Only protocol reasoning fields are inspected; application data
inside tool arguments/results does not acquire special meaning from a prefix.
No persistent replay map or session cache is introduced.

Every Codex-to-external-provider dispatch checks for upstream-owned
`previous_response_id`, `conversation`, stored prompt ids, item references and
file ids, including automatic error fallback. These require complete inline
history or the owning native route; the gateway does not invent missing state.

Managed `/v1/responses/compact` uses the existing portable summary operation,
under the same authentication, moderation, key admission and usage path. It
returns a `response.compaction` with `llm_access_compaction_v1:` only after a
complete, nonempty summary. The checkpoint is explicitly a plaintext summary,
restored as user-level continuation context on both managed and native Codex
requests. Failed/incomplete summaries never become checkpoints.

Messages adaptations added for this boundary:

- Adaptive/enabled thinking uses the requested effort or the model default;
  conflicting effort controls are invalid. `thinking.display: omitted` maps to
  explicit null summary. `thinking.display: updates` also hides reasoning
  summaries while preserving ordinary text and tool output: Grok has no
  separate Anthropic progress-update block channel. Unknown display values
  remain invalid. Fixed token budgets map to reasoning effort rather than a
  token cap; disabled thinking has no supported Grok equivalent and fails explicitly.
- Inline UTF-8 text/base64 documents preserve text and title/context metadata.
  Binary documents, remote document sources and citation-coordinate requests
  require a provider that supports them. There is no implicit network fetch.
- Explicit custom function declarations accept `strict`, `input_examples`,
  direct `allowed_callers` and `defer_loading`. Deferred functions become
  available when a client ToolSearch result references them; missing declarations
  are rejected, and the reference names remain in tool-result history. Native
  server tool discovery and non-direct execution are not emulated.
- Nonempty stop sequences, `top_k`, server containers and MCP-server execution
  are explicit unsupported capabilities, not silently discarded parameters.
  Unsupported capabilities return 422 with `x-should-retry: false`; malformed
  requests return 400 with that same retry veto. Further fallback follows node
  policy; these failures do not consume an upstream account attempt.

Limits: replay items 512 KiB decoded, SSE frames 1 MiB, buffered native responses
8 MiB, inline text documents and portable summaries 4 MiB decoded. Encoded input
sizes are checked before decoding. Existing node/review deadlines and account
permits still apply.

`provider/tests/key_fallback/grok.rs` exercises the outer Codex and Kiro gateways,
authenticated managed context, shared protocol conversion, the actual Grok
adapter and local HTTP upstream. It covers two-turn reasoning/tool replay,
foreign-state removal from native Kiro requests, portable compaction and one
source Usage record per turn. Focused boundary regressions additionally cover
native Codex HTTP/WebSocket replay, JSON/SSE provenance, malformed/oversized
markers, capability errors, source-owned history rejection and retry vetoes.

## 2026-11-16 production parameter audit

A fresh fetch of official `upstream/main` still resolves to the reference above.
The current request defaults, encrypted reasoning replay, streamed tool controls,
and request identity match that source; no CLI version bump is warranted.

The complete hot + archive query for 2026-11-14 22:00 through
2026-11-15 21:51 UTC returned 26 Cursor/Grok failures: 19 schema 400s,
four upstream refusals, two upstream-header timeouts, and one client disconnect.
Example schema failure: `llm-usage-251628c8-76f3-42cb-9a03-513a6ac6fcd4`,
Grok Build account, resolved model `grok-4.7`.

The failing tool schema used `^[^\uD800-\uDFFF]*$` below
`properties.expected_server_path.allOf`. A fixed-account minimal Messages
request reproduced the rejection. This excludes UTF-16 surrogates, which cannot
occur in the gateway's Unicode scalar strings; Grok's regex validator rejects
the surrogate escapes themselves. The selected Grok boundary now lowers the
complete negated surrogate class to `[\s\S]`, preserving anchors, quantifiers,
newlines, and every other schema constraint. It does not remove arbitrary
patterns, double-unescape caller input, or weaken other invalid schemas.

The same lowering applies to nested function schemas and structured-output
schemas on both Messages and Responses. Traversal follows schema positions,
including definitions and union branches, never example/default/enum data.
Regression coverage checks Unicode and newline matching, bounds, escaped
literals, idempotence, preservation of non-schema data and transport parity.
Upstream refusals, deadlines, and client disconnects remain distinct failures;
this parameter change does not turn them into success or extend their deadlines.
