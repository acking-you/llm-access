# llm-access Cursor/Grok data plane

This binary owns the Cursor/Grok HTTP boundary: both the provider data plane
and `/admin/cursor-gateway/*`. It does not own a second persistence or policy
implementation; the administration surface and request path use the same
shared store traits and Neon control repository as llm-access.

```mermaid
flowchart TD
    Client[Anthropic or Responses client] --> Gate[Shared key, quota, moderation gate]
    Gate --> Route[Shared key route, group, account policy and proxy resolution]
    Route --> Cursor[Cursor-specific selection and AgentService/Run]
    Route --> Grok[Grok-specific selection and xAI Responses request]
    Route --> Bot[Grok Bot InferenceService/Stream]
    Bot --> Monitor[Terminal request monitor]
    Cursor --> Monitor[Terminal request monitor]
    Grok --> Monitor
    Monitor --> Journal[Shared usage journal]
    Journal --> Worker[llm-access usage worker]
    Console[llm-access operator console] --> Admin[Cursor admin HTTP]
    Admin --> Control[(Shared Neon control plane)]
    Control --> Gate
    Control --> Route
```

The shared `cursor` provider type is the control-plane and usage identity. Each
account also has an `upstream_provider` (`cursor`, `grok`, or `grok_bot`) so the adapters
can filter candidates and implement their own rotation, refresh, retry, and
wire protocol. A retryable Grok transport failure switches to another account;
the only same-account replay is a request after a successful OAuth token
rotation.

Proxy policy follows the existing llm-access path end to end: the shared store
resolves each account's `inherit`, `none`, or `fixed` mode into a
`ProviderProxyConfig`, and the shared reqwest helper applies that resolved
value. The Cursor process has no provider-specific proxy environment switch or
second proxy configuration format.

## Grok Bot OAuth inference

Grok Bot runs in this same `llm-access-cursor` binary. Its implementation is
`llm-access-cursor-protocol/src/providers/grok_bot`; accounts, keys, groups,
concurrency/RPM limits, proxies, refresh persistence and usage journals reuse
the existing Cursor control plane. Register an account with
`upstream_provider: "grok_bot"`, or log in through the existing
`llm-access-oauth` binary and bind that login to a Bot account. Migration 85
must be applied by the service first.

Desktop OAuth authenticates identity/dashboard calls. Current Host inference
requires the separately issued `grokBotToken` (`type: grok_bot`), renewed using
the account's official box credential at `/sand-box/inference-credential`.
Bind that server-issued renewal credential with
`POST /admin/cursor-gateway/oauth/sessions/{id}/inference-credential` and body
`{"renewal_credential":"<secret>"}`. The endpoint verifies the renewed tokens'
subject against the OAuth identity before a compare-and-swap update, retaining
the OAuth ID and sole credential owner. It never returns tokens. Provisioning
or retrieving the official box credential is separate from browser OAuth;
the service does not scrape a desktop or cloud process environment. Rebind
after the official box is replaced or its renewal credential is revoked.

The existing account auth JSON stores it as
`grok_bot_inference_renewal_credential`. Short-lived tokens are cached only in
memory, isolated by account, OAuth, renewal credential, endpoint and proxy,
with singleflight renewal two minutes before expiry. Inference uses the Bot
token; hosted tools use the corresponding short-lived session token. OAuth
refresh preserves this separate field. Login without it remains saved but is
shown as needing an inference identity, rather than claiming inference works.
The Bot checksum follows the official JavaScript 32-bit shift and base64url
semantics; the existing Cursor Agent checksum is unchanged.

Use `grok-bot:<model id>` to pin the transport in mixed pools. The public
catalog and request routing accept the ten inference-verified IDs listed below.
Unverified IDs from the shared `AiService/AvailableModels` response are filtered,
including old persisted snapshots. A Bot-only key also accepts unprefixed
verified IDs. The catalog entry's `name` is the request ID; parameters are
separate from that ID.

Ordinary `grok-4.7` / `grok-4.6` requests include Bot's named `grok-4.6` model in the
shared quota-aware account pool described below. For other configured models,
authenticated moderation/per-key fallback exhausts the eligible Cursor/Grok
accounts before trying `grok-bot:grok-4.6` with the same key/group's Bot accounts.
If those fail, the outer configured chain continues. Explicit transport prefixes
remain pins. This does not authorize accounts outside a key's group or bypass
formal review, RPM or concurrency policy.

Both interfaces support streaming and buffered JSON:

```json
{"model":"grok-bot:grok-4.6","max_tokens":1024,"stream":true,
 "messages":[{"role":"user","content":"Hello"}]}
```

POST this body to `/v1/messages`. The corresponding `/v1/responses` body is:

```json
{"model":"grok-bot:grok-4.6","max_output_tokens":2048,"stream":true,
 "grok_bot":{"parameters":{"effort":"low"}},
 "input":"Hello","tools":[{"type":"web_search"}]}
```

Text, inline UTF-8 text documents, images (including tool-result images), signed reasoning and native function call/result history use
InferenceService protobuf fields. Hosted web search/fetch call the official
AiService methods using the selected OAuth account, append their results,
and continue inference with that same account. Client functions return to the
caller for execution. Responses custom/namespaced tools use the shared reversible
compatibility bridge; schema-less Anthropic text-editor/bash tools receive their
client-side schemas. Binary/remote documents must be supplied as extracted text.
Tool IDs are reversibly encoded for the public APIs.
Up to eight hosted-tool rounds are allowed per request; `max_uses` is enforced
per hosted tool. Tool failures return typed tool errors that the model can handle.
Responses `parallel_tool_calls` and Messages `tool_choice.disable_parallel_tool_use`
are accepted as compatibility hints. InferenceService exposes no parallel-tool
control, so it may still return multiple calls; the adapter preserves every call
and records the requested setting and `upstream_default` control in diagnostics.
Unsupported domain/location constraints, constrained output formats, other
unsupported tool restrictions, forced tool choices and state-only
`previous_response_id` requests return a request error; send the full conversation
history.

The catalog proves inference access, not identical tool support on every model.
Bot defaults to the named `grok-4.6` model, including new console route presets.
On 2026-09-25, direct Bot inference resolved it to `cursor-grok-4.6-high-fast`
and returned a native function call. Direct `grok-4.7` tool inference returned
`ERROR_PROVIDER_ERROR` with an inner provider status of 422, so the shared
`grok-4.7` alias maps to Bot's verified `grok-4.6` model. Cursor and Grok Build
retain their own Grok 4.7 mapping.
A local canary with real authorized accounts also completed buffered Responses,
streaming Messages, and full function-call/result round trips on both APIs using
the bare `grok-4.7` pool entry. Account usage identified the Grok Bot account and
resolved model `cursor-grok-4.6-medium-fast`.
Explicit `grok-bot:default` still requests the upstream-selected model. Its
tool-bearing requests returned upstream 429 on 2026-09-21 and 2026-09-25;
ordinary text requests succeeded. These errors remain visible to the configured
outer fallback chain. Existing route configurations are not rewritten.

Optional `grok_bot: {"max_mode":true,"parameters":{"context":"1m"}}`
sets `RequestedModel` (the example context parameter belongs to GPT-5.6 Luna).
Explicit parameters must match the verified catalog and override generic hints.
Grok uses `effort`; GPT uses `reasoning`; Haiku supports the `thinking` switch.
Generic effort is bounded to the model's supported levels. Models such as
`default` without a published effort parameter retain upstream defaults, with
requested hints and effective parameters recorded in conversion diagnostics.
Authenticated cross-provider fallback retains reasoning text but omits foreign
opaque signatures/redacted content and records that conversion.

Usage comes only from upstream basic/extended snapshots, aggregated across
hosted-tool invocations. Input, output, cache read/write counts, resolved
model and web-tool request counts enter the existing journal/console. The
`transport_attempts` trace includes the next model; `responses_adaptation.grok_bot`
records conversion choices; `provider_usage_body` retains inference invocation
IDs, round counts and hosted-tool durations/errors/results. Missing
fields remain unknown. InferenceService does not expose a reasoning-token
counter, so the existing strict Responses usage contract can return
`usage: null`; the available raw token fields remain observable in the usage
detail. Truncated streams fail instead of becoming successful zero-usage
requests. Bot account allowance reads DashboardService `GetSandUsageStatus`,
including its own period/reset time and usage percentage; Cursor billing
amounts are not substituted for Bot allowance.

The weekly included percentage, `hasAvailableUsage`, enterprise-pool flag and
on-demand enablement are separate observations. In particular, an upstream
`hasAvailableUsage: true` does not override an inference `sand_included_limit`
error. No account-link operation or paid on-demand setting is changed by login
or by inference-credential binding.

Source: Grok Bot desktop **0.57.1** (commit
`c4074f405d36a56b406f11cc6485404ff8b395eb`) and the official host bundle
[`sand-host-bundle-d31e22f.tgz`](https://public-asphr-vm-daemon-bucket.s3.us-east-1.amazonaws.com/sand-host-bundle/sand-host-bundle-d31e22f.tgz)
(SHA-256 `6c973cc0eede053c93d378c1edf32eb2d1bd482e96ef35d0800d2b1d5c44414e`).
Relevant host symbols: `InferenceStreamRequest`, `ProtoPromptExecutor`,
`createSandInferenceInterceptor`, `InferenceCredentialStore`,
`renewSandBoxInferenceCredential`, `fetchSandModelCatalog`, and
`GetSandUsageStatusResponse`. This host still obtains its renewable box
identity from `SAND_INFERENCE_RENEWAL_CREDENTIAL`; browser OAuth does not
return that credential. Inference uses the renewed Bot bearer, while model
catalog and dashboard calls use the appropriate session bearer.
HTTP/protobuf/OAuth fixtures verify the implementation locally; live model
entitlement and inference access require an actual authorized upstream account.

A live authorized check on 2026-09-20 returned 38 entries from this catalog.
Ten IDs accepted inference: `default`, `grok-4.6`, `composer-2.5`, `grok-4.5`,
`gpt-5.6-luna`, `gemini-3.1-pro`, `gpt-5.4-mini`, `claude-haiku-4-5`,
`gemini-3-flash`, and `gemini-2.5-flash`. The other 28 returned HTTP 403;
`claude-opus-5` and `gpt-5.6-sol` explicitly reported
`ERROR_NOT_HIGH_ENOUGH_PERMISSIONS` / model unavailable for Grok Bot inference.
This is a dated account observation, not a permanent model allow-list.
Catalog visibility therefore does not establish Bot inference permission.

## Web tool ownership and execution

The Messages/Responses definition determines who executes a web tool; its
display name alone does not. Cursor's hosted tools and client tools must not
share an execution path:

| Incoming definition | Cursor catalog | Downstream result |
| --- | --- | --- |
| Custom `WebSearch` / `WebFetch` (including lowercase names) | MCP with the client's exact schema; corresponding native web capability disabled | `tool_use`, then the client's `tool_result` |
| Messages `web_search_...` / `web_fetch_...` | Native hosted capability; excluded from client-tool allow-list and MCP | `server_tool_use` and paired server result |
| Responses `web_search` / `web_search_preview` | Native search and page-fetch capabilities | `web_search_call` items and lifecycle events, not `function_call` |
| Responses function named `WebSearch` | Client MCP tool | Ordinary `function_call` / `function_call_output` |

In Claude Code, custom `WebSearch` issues a nested Messages request with
`web_search_20250305`. That nested consumer handles server search progress;
the main conversation renderer does not render arbitrary server-tool blocks
as a `WebSearch` invocation. Preserve both layers instead of renaming a
server-owned call into a client-owned one (which would execute it twice).

Two Cursor wire details are essential:

- `RequestContext.web_search_enabled` (tag 17) and `web_fetch_enabled` (tag
  24) are optional booleans. Send explicit `false` for capabilities absent
  from the request; omission retains Cursor's defaults. Approval queries also
  enforce this policy for older/resumed checkpoints.
- `ExecServerMessage.mcp_args` (tag 11) is the execution boundary.
  `tool_call_started` is a progress notification, not evidence that an MCP
  tool finished. Once Cursor requests execution, hand the exact call to the
  client without waiting for END or returning an unsupported-exec error.
  Match duplicate notifications by call identity, not tool name.

`RequestContext.env.project_folder` is Cursor's private project cache, not
the client's working directory. This gateway owns no such remote cache, so
it leaves that field empty while retaining `workspace_paths` and
`process_working_directory`. Setting it to the user's workspace caused
hosted search to request `Write` of large internal `agent-tools/*.txt` files
inside the project. Never acknowledge a file write that was not performed.

An unfinished hosted call at a client-tool pause is not an `unavailable`
result. Responses failures/incomplete calls retain those statuses; they must
not be converted to completed searches. Replayed `web_search_call` items
contain action/source metadata, not fetched page bodies: preserve that
metadata without synthesizing empty successful documents. Aggregate Cursor
references without URLs are not published as blank source links.
Responses reasoning deltas also declare and finish their own output item,
using the same allocated index in streaming events and the final output array.
Reasoning content remains content, not a fabricated summary; the response
enters `in_progress` before any output, including when a ping arrives first.

### Source and runtime evidence (2026-09-05)

- [Cursor Desktop 3.19.7 Debian download](https://api2.cursor.sh/updates/download/golden/linux-x64-deb/cursor/3.19), package version
  `3.19.7-1788393004`, SHA-256
  `76ba7e221f621edf7beff9e8e39b5a865272bc95855607e58946a9dcc27917e4`.
  In `workbench.desktop.main.js`, search `agent.v1.RequestContext`,
  `agent.v1.ExecServerMessage`, `agent.v1.McpArgs`, and
  `requestContextExecutor.js`; the environment builder takes `projectFolder`
  from `projectDir`, separately from `workspacePaths`.
- [Claude Desktop 1.46388.2 Debian download](https://downloads.claude.ai/claude-desktop/apt/stable/pool/main/c/claude-desktop/claude-desktop_1.46388.2_amd64.deb), SHA-256
  `98bf54e85e4916068c4281459b0f0431d8ff68034773f3ee98311d7206566ab1`.
  Extracted `app.asar` and `ion-dist/assets/v1` contain generic stream/SDK
  handling. Acceptance of `server_tool_use` by those parsers is not evidence
  that the Claude Code main renderer displays it. The packaged agent SDK is
  `0.3.260`.
- Claude Code `2.1.261`, matching the incident's user-agent: its embedded
  WebSearch implementation constructs the nested versioned-server-tool
  request. The main renderer reports `Unable to render server tool block`
  for unsupported server tools. This exact binary was exercised against a
  loopback canary with only WebSearch execution allowed.
- The production incident contained a native search followed by a client
  `Write` of approximately 27 KB, `stop_reason: tool_use`, and a second
  request supplying the file-write result. The first request took 13.425 s,
  with zero routing wait and 13.290 s after upstream headers. This establishes
  the unwanted write/continuation, not a general upstream latency guarantee.

Protocol references: [Anthropic server tools](https://platform.claude.com/docs/en/agents-and-tools/tool-use/server-tools),
[Anthropic web search](https://platform.claude.com/docs/en/agents-and-tools/tool-use/web-search-tool),
[Responses web search](https://developers.openai.com/api/docs/guides/tools-web-search).

### Grok OAuth web search

The independent Grok account route uses `cli-chat-proxy.grok.com/v1/responses`,
not Cursor's AgentService. Its Messages adapter follows the same ownership
boundary: custom `WebSearch`/`web_search`/`XSearch` definitions remain client
functions; versioned `web_search_*` definitions enable Grok's native search.
No user-text phrase enables a tool, forces a search, replaces the caller's
tool list, or injects search-specific system instructions.

Messages `allowed_domains` becomes `filters.allowed_domains`, and
`blocked_domains` becomes `filters.excluded_domains`. The Grok limit is five
domains; mutually exclusive lists and unrepresentable options such as
`user_location` are rejected explicitly rather than silently ignored.
`max_uses` maps to the built-in `max_tool_calls` cap (web search is the only
Messages hosted tool supported by this adapter). Client function schemas and
tool choices retain their original ownership.

The OAuth endpoint was verified to reject `{type:"web_search"}` as a forced
tool choice with HTTP 422, despite supporting the native search tool itself.
Both API entrypoints express that explicit selection as the single declared
web-search tool plus `tool_choice:"required"`. Ordinary Responses requests
and their native events remain passthrough; filters, history, citations,
usage, and unrelated vendor fields are not round-tripped through Messages.
An empty tool catalog omits the no-op `auto`/`none` choice, which the OAuth
endpoint otherwise rejects even on a search-free continuation.
String-valued upstream validation errors are also retained in diagnostics.

The bare `grok-4.7` model (and legacy `grok-4.6` alias) shares the
key-authorized Cursor, Grok Build and Grok Bot account pool. Bot calls use
the named `grok-4.6` model. Fixed-account and group restrictions still apply.
Known exhausted accounts are skipped. The highest remaining-allowance band wins;
within the same ten-percentage-point band a key/session/account hash keeps
selection stable, without storing conversation data. Unknown or expired quota
snapshots remain eligible after accounts with known positive allowance.
Quotas use normalized remaining percentages, not comparable currency balances.
Account RPM/concurrency and credentials remain enforced by each adapter.
Pre-output replay-safe failures can exhaust the other authorized transports;
committed output and nonportable continuations cannot switch transports.

Use `cursor:grok-4.7`, `grok:grok-4.7`, or `grok-bot:grok-4.6` to pin a
transport. Prefixes never bypass account eligibility. Cursor resolves the shared
alias to its catalog model and effort tier. Messages and Responses use the same
transport resolver.

Cursor conversation retention is **off by default**. Set the service environment
`CCP_CURSOR_CONVERSATION_PERSISTENCE_ENABLED=true` and restart Cursor to opt in.
When off, completed-run checkpoint/KV payloads are neither retained in the global
conversation store nor read from or written to `CCP_CURSOR_CONV_DIR`. Existing
files are left untouched. Each new run receives full request history. Active
BiDi tool exchanges and reconnect state remain owned by their live driver until
it finishes; account affinity is independent of retention. When enabled, the
existing TTL, memory budget and durable continuation behavior apply.

Codex Responses Lite requests can begin with one developer `additional_tools`
item instead of top-level `tools`. Grok rejects that item with HTTP 422 and the
old Cursor converter silently lost its tools. Both paths now reuse
`openai::request::normalize_request`, which lifts the leading declaration and
removes Lite-only `reasoning.context`. It preserves all developer messages,
tool schemas, call IDs, results, and the remaining history. Later or conflicting
declarations are rejected explicitly because hoisting them would change tool
visibility. See the [Responses tool declaration contract](https://developers.openai.com/api/docs/guides/tools-tool-search#add-tools-at-a-specific-point-in-the-input).

Cursor's bridge keeps structured tool-result text/images and rejects malformed
function arguments or unknown history item types instead of erasing them.
All Responses function definitions use the existing client MCP transport with
their exact JSON schemas, including native-looking names such as `read`,
`bash`, and `Write`. The same reversible name mapping applies to declarations,
history, tool choice, and streamed/JSON output, while call IDs are unchanged.
Native Cursor `Read(file_path)` must never be relabeled as a user-defined
`read(path)`. No tools (or `tool_choice:"none"`) means an empty client catalog.
Omitted `stream` defaults to JSON, matching Responses; hosted search/page-open
ownership follows the Cursor transport even when the model is named Grok.
OAuth continues forwarding native Responses fields/events without round-tripping
through Messages. Cursor remains bounded by its Agent protocol capabilities
(for example it has no native `max_output_tokens` field); this adapter does not
claim to implement every OpenAI-hosted tool or encrypted cross-provider state.

Raw Responses replies preserve the upstream content type: non-streaming JSON
must not be labeled as SSE. Transport failures while reading JSON remain body
errors, not SSE events appended to a JSON document. Source-side fallback usage
records distinguish an early client disconnect (499), an internal stream
failure (502), and a terminal response observed before the client closes.

Messages follow-up requests preserve hosted call/result metadata and text
citations as context, without inventing client function results or erasing
the source URLs. A client-tool pause does not fabricate a failed pending
search. Failed/incomplete searches are not rendered as successful results,
and an upstream output-token limit becomes Messages `max_tokens`.

Source evidence: local `grok-build` revision `72a61251`, especially
`crates/codegen/xai-grok-tools/src/implementations/web_search/client.rs` and
`crates/codegen/xai-grok-sampling-types/src/tool_overrides.rs`, plus the
[xAI web-search documentation](https://docs.x.ai/developers/tools/web-search).
The live OAuth canary verified domain-filtered search, source/citation
replay, and Claude Code `2.1.261` performing one client `WebSearch` followed
by its nested hosted search and final answer with no `Write` or API error.
Both Messages (streaming search followed by a non-streaming answer) and
native Responses (including forced search) passed a two-turn history replay
with no additional search on the follow-up.

The process exposes `/v1/messages`, `/v1/messages/count_tokens`,
`/v1/responses`, `/v1/models`, and the local-only
`/admin/cursor-gateway/*` management surface. Production Caddy publishes only
the data-plane routes under `/api/cursor-gateway/v1/*` and strips the gateway
prefix before forwarding to the loopback listener. The admin routes remain
reachable only through the dedicated local pb-mapper subscription.

## Shared request and stream primitives

```mermaid
sequenceDiagram
    participant Client
    participant Gate as shared policy gate
    participant Adapter as Cursor/Grok adapter
    participant Upstream
    Client->>Gate: headers + JSON body
    Gate->>Gate: shared credential/status/route/quota validation
    Gate->>Gate: parse once + moderation
    Gate->>Adapter: PreparedJsonRequest
    Adapter->>Upstream: provider-specific wire request
    Upstream-->>Adapter: Connect frames or Responses SSE
    Adapter->>Adapter: shared bounded SSE decoder/encoder
    Adapter-->>Client: Anthropic or Responses SSE
```

`llm-access-support` owns the provider-neutral pieces used by the primary
Codex/Kiro service and this process: credential parsing and key authorization,
proxy application, and bounded SSE framing. The Cursor boundary stores the
already validated bytes and JSON value in a request extension, so its protocol
router does not buffer and parse the same client body again. Protocol-specific
event reduction, retry classification, Cursor live-run state, and Grok OAuth
remain in `llm-access-cursor-protocol` because their semantics are not shared.

Protocol logs use the same `tracing` subscriber, hourly rotation, and retention
as the other llm-access binaries. The imported standalone `proxy.log` writer
and its separate rotation/configuration knobs have been removed.
