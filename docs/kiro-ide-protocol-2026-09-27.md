# Kiro IDE request alignment

## Stable 1.7.54 alignment (2026-12-29)

The stable [macOS arm64 release](https://prod.download.desktop.kiro.dev/releases/stable/darwin-arm64/signed/1.7.54/kiro-ide-1.7.54-stable-darwin-arm64.dmg)
has application commit `15711abe6565d86b328f100e448d4a2740e492ad`, Agent 1.1.1534
and KAS 0.66.172. The agent bundle SHA-256 on macOS and Linux x64 is
`47af96d126985d88f34752c875389408c5fb5aedfdbd3b91f3a269e99b21d007`.
The static shape comparison against 1.5.49 found 91 runtime and 95 control
plane definitions. The model listing inputs, pagination, and generation
contracts remain compatible.

Feature discovery sends the release version and supports repeated optional
`include` parameters. The gateway requests only regular feature configuration.
Optional attestation material is neither requested nor retained. The wire
crate distinguishes stored model-picker settings from explicit patches and
decodes notifications, profile metadata and new client error fields. Desktop
preference writes and notification polling are outside the gateway request
path. User visibility never overrides a key policy or account availability.

A complete account catalog supplies positive entries for five minutes.
A model missing from it or explicitly rejected with `INVALID_MODEL_ID` cools
for three minutes on the matching routing identity, region, profile and
control endpoint. Reads do not extend the timer. Untargeted empty catalogs
refresh after 30 seconds. Errors during pagination do not publish a snapshot.
Cool-down state is process-local. Usage reports filtered accounts separately
from generation attempts. Each new dispatch permits at most ten uncached
catalog misses independently of the generation retry limit.

## Stable 1.5.49 alignment (2026-11-29)

The Linux stable feed advertised [IDE 1.5.49](https://prod.download.desktop.kiro.dev/releases/stable/linux-x64/signed/1.5.49/tar/kiro-ide-1.5.49-stable-linux-x64.tar.gz),
application commit `a2108536b733d3d511bab39ebd8939f4c753c2fe`. The bundled
agent extension is 1.1.1191, KAS is 0.66.123-hotfix.2, and Electron 44.11.4
runs Node 24.22.3. The archive SHA-256 is
`7781ef331bf92e54b68cf0caefc4af1881029a6645c66299f0ab69ef872b2062`.
The SHA-256 of `resources/app/extensions/kiro.kiro-agent/dist/extension.js`
is `96c33041490731910fcfe66d6e4aeeaf2530f41857622ae7231203a88b9dabe6`.

The normalized comparison against 1.4.62 matched all 88 Runtime definitions.
Control Plane grew from 71 to 84 definitions for user preferences, including
model fallback and consent values. `OptInFeatures` gained the `memorySync`
member. The gateway uses the existing model-catalog and usage operations.
Gateways continue to resolve the model fallback chain from the authenticated Key.

| Gateway surface | Fields checked against 1.5.49 |
| --- | --- |
| Runtime and MCP | Smithy operation paths, generation envelope, feature query version, profile headers and modeled EventStream messages. Spec generation carries `x-amzn-kiro-mode-identifier: spec`. Generation reports the native policy fallback position in `x-amzn-kiro-fallback`. |
| CreateResponse | `rWa` emits `kiro:mode_identifier` in metadata for a supplied mode. The gateway maps a `spectask` to `spec`, and requests one `text/event-stream` response. Existing conversation IDs, profile, tools and reasoning replay retain their wire positions. |
| Auxiliary decisions | `tVr` selects CreateResponse when both `create_response_api` and `create_response_api_auxiliary` enable it. The six bounded-history reference cases and the sibling-tool case match `kuu` and `Tuu`. |
| Reasoning | `_gt` uses the advertised effort schema and limits `xhigh` or `max` when thinking is explicitly disabled. `iWa` and its readers serialize the level to `reasoning.effort` on Responses. All 12 reasoning fixtures match these helpers. |
| Authentication | Social refresh retains its JSON operation and the IAM Identity Center client uses SSO OIDC SDK 3.980.0. IDE, KAS and Node identities follow this artifact. |

On the Anthropic-compatible gateway an explicit `output_config.effort` takes
priority over an effort suffix on the selected model. An enabled fixed-budget
request with either named selection uses adaptive thinking to carry the
level. A budget-only request keeps the fixed-budget behavior. The Key's
`force` mode selects its configured level. For Kiro, a `cap` bounds the
client's selection and starts from `high` when a default is needed. A native
policy fallback to a model with an effort schema requires that model to
support the requested level. New Kiro Keys default to `high`. The native and
Responses transport fixtures cover the legacy budget request with an explicit
model suffix, the capped request, and the transport-specific spec metadata.

## Stable 1.1.70 alignment (2026-09-27)

Inspected the official stable Linux x64 IDE on 2026-09-27 and compared its
bundled JavaScript with the previously extracted 1.0.437 release. The older
archive and extraction were preserved.

## Artifact evidence

- Discovery: <https://kiro.dev/downloads/>
- Archive: <https://prod.download.desktop.kiro.dev/releases/stable/linux-x64/signed/1.1.70/tar/kiro-ide-1.1.70-stable-linux-x64.tar.gz>
- Archive size: 264,674,550 bytes.
- Archive SHA-256: `7afe74589b71f4c9cf171e2e2a1f7012ba05cae1584f136072e9b1cca1847f54`.
- Embedded application version: `1.1.70` in both `package.json` and `product.json`.
- Application commit: `8ce1870416c7dc7e51fffb01765d93ef7ad55102`.
- Agent extension: `1.1.158`; agent runtime (KAS): `0.66.7`.
- Embedded runtime: Node `24.18.0`, Electron `42.7.0`, verified by running the
  extracted executable with `ELECTRON_RUN_AS_NODE=1`.
- The extracted `bin/kiro --version` also returned the expected version, commit,
  and `x64` architecture, with `DONT_PROMPT_WSL_INSTALL=1` on this WSL host.
- Inspected bundle:
  `resources/app/extensions/kiro.kiro-agent/dist/extension.js`.
- Bundle SHA-256: `cf6a5124f2fed75144b9d4236e0ffff85a5b22732d739807070783323c071b87`.

Local artifacts are under
`/home/ts_user/Downloads/kiro-ide-1.1.70-stable-linux-x64/`, with the archive
and download metadata alongside that directory. No desktop installation or
account credentials were replaced.

## Protocol findings

The embedded Smithy shapes were compared after resolving minified constant
and shape references. All 88 `com.amazon.kiro.runtimeservice` shapes and all
54 `com.amazon.kiro.controlplane` shapes matched the 1.0.437 bundle. The
runtime SDK version remains `1.0.0`; the desktop SSO OIDC SDK remains `3.980.0`.

The relevant endpoints and request envelopes remain:

| Operation | Endpoint / fields |
| --- | --- |
| Generation | `POST https://runtime.<region>.kiro.dev/generateAssistantResponse`; `conversationState`, optional `profileArn`, `additionalModelRequestFields`, feature-gated `systemPrompt` |
| Model catalog | `POST https://management.<region>.kiro.dev/List-Available-Models`; per-model JSON schema remains authoritative for effort and thinking controls |
| Feature discovery | `GET /featureConfiguration?origin=AI_EDITOR&version=1.1.70`; profile ARN remains a header |
| MCP | `POST /mcp` and `POST /mcp/stream` on the runtime host |
| Social refresh | `POST https://prod.us-east-1.auth.desktop.kiro.dev/refreshToken`; JSON `refreshToken` |
| IdC refresh | `POST https://oidc.<region>.amazonaws.com/token`; existing client credentials and refresh-token grant |

Bearer authentication, auth-method `TokenType`, opt-out, client attribution,
agent mode, SDK invocation ID, and attempt headers keep their existing roles.
New BFF-specific identity headers and hosted-agent session fields belong to
other clients and are not added to generation requests.

## Implemented changes

`auth_file.rs`, `kiro_headers.rs`, and `kiro_refresh.rs` now identify the current
IDE, Node, and KAS versions. The header builders also follow the actual SDK
escaping and client boundaries. Reference custom user-agent suffixes, with
`test-machine` as a placeholder, are:

| Client | Serialized custom suffix |
| --- | --- |
| Legacy agent generation / model catalog | `KiroIDE-1.1.70-test-machine-KAS/0.66.7` |
| Feature-enabled refactored agent | `KiroIDE/1.1.70 KAS/0.66.7 os/linux md/appVersion-1.1.70` |
| Desktop usage / profiles | `KiroIDE-1.1.70-test-machine` |
| Social refresh | `KiroIDE-1.1.70-test-machine` |
| SSO OIDC refresh | `KiroIDE` |

AWS SDK API identifiers are lowercased, including `kiroruntime`,
`kirocontrolplanebearer`, and `sso-oidc`. The desktop usage/profile and refresh
clients do not receive the agent's KAS suffix. Source anchors in this exact
bundle are `BRo`, `bLe`, `cdt`, `Ewr`, `xoe`, `jEe`, and `yoe`.

`kiro_capabilities.rs` now detects the native thinking toggle only when
`properties.thinking.properties.type.enum` includes both `disabled` and
`adaptive`. Both the ordinary dispatcher and policy fallback send the selected
type in `additionalModelRequestFields.thinking.type`. Previously, explicit
disabled thinking could disappear before reaching the runtime.

When thinking is disabled, an explicit `max` or `xhigh` effort is capped to
the last advertised non-`max`/non-`xhigh` level, or omitted when none exists.
This matches the extracted request-builder helpers `Swr` and `xft`; schema
detection follows `lOl`. Effort still uses the model-advertised `output_config`
or `reasoning` path. Both object and JSON-string schemas are accepted.

The gateway preserves its API policy rather than copying the editor's UI
defaults into every request: omitted client controls remain omitted in
passthrough mode; key defaults respect explicit client choices; force mode
still overrides them. Existing budget-driven thinking and models without a
native toggle retain their prior behavior. A native adaptive toggle without
an effort schema is sent without inventing an unsupported effort field.

## Verification

The relevant pure JavaScript helpers were extracted from the pinned bundle
with Babel and executed in an isolated Node VM. Their serialized user-agent
suffixes and thinking/effort objects were checked against the Rust tests.
No extension startup, login, telemetry, or provider traffic was needed for
that comparison.

Regression coverage includes buffered and streaming request capture, native
adaptive/disabled controls, capped effort, key default/force/passthrough
policies, legacy budget requests, schema gating, feature discovery, auth
headers, and a real dispatcher policy fallback between two mock upstream
models. Postgres-dependent tests use a fresh local temporary database.

Local gates:

```sh
cargo test -p llm-access -p llm-access-kiro -p llm-access-store \
  -p llm-access-kiro-responses --locked --jobs 4
cargo clippy -p llm-access -p llm-access-kiro --all-targets \
  --locked --jobs 4 -- -D warnings
```

Result: 1,536 tests passed. Three existing tests remained ignored (two require
Valkey, one is a manual allocation benchmark). All-target Clippy passed with
`-D warnings`; Cargo separately reported the existing future-incompatibility
notice for the third-party `redis 1.6.0` dependency. Exact changed Rust files
were formatted, and the final diff was reviewed for capability gating,
client/key precedence, fallback behavior, and credential exposure.

These establish local protocol and regression coverage. They do not establish
live account eligibility or server-side feature rollout. This source-alignment
change has not been deployed to production.

## Image, document, and web-search alignment (2026-09-28)

The 1.1.70 and 1.0.437 bundles have the same image/document conversion rules,
MCP envelope, and local `web_fetch` schema. This follow-up fixes gateway gaps
against that contract; it does not indicate a newly changed upstream endpoint.

| Capability | Bundle evidence and gateway behavior |
| --- | --- |
| Images | `lvu` / `avu`: PNG, JPEG, GIF, and WebP still use `images[].source.bytes`. Existing conversion and image-limit coverage remain applicable. |
| Documents | `mvu` / `gvu` / `fvu`: validate standard base64 and PDF, DOC/XLS, DOCX/XLSX signatures before dispatch. Text, Markdown, HTML, and CSV have no magic-byte requirement. The gateway now applies these checks during normalization and direct conversion, including when strict request validation is disabled. |
| MCP | `GBi` / `Wk`: `/mcp`, JSON-RPC `tools/call`, optional `isError`, default-empty `content`, optional `structuredContent`, and polymorphic content blocks. The parser now accepts those shapes and finds JSON results beyond the first text block. |
| Web fetch | `MNr`: `full`, `truncated`, `selective`, and `rendered` remain local IDE tool modes. They are not a new hosted Kiro API. |

Document checks match the IDE's four-byte signatures; they do not parse or
certify whole files. Non-canonical trailing base64 bits accepted by Node are
decoded and re-encoded before sending the same bytes upstream. Existing text
source support and MIME aliases are preserved.

Search results containing an explicit empty `results` array remain successful.
MCP tool errors, missing/malformed result payloads, and terminal transport or
JSON-RPC failures now return an error and record failed usage, instead of
fabricating a successful empty search response. These events use the public
`/v1/messages` endpoint and its usage ID, with `/mcp` retained as the upstream
operation. This prevents duplicate rejection records and broken correlation.
Failed direct searches carry missing usage and zero estimated billable tokens.

Custom tools named `web_search` are ordinary client-executed tools and now
survive both single-tool and mixed-tool generation. Only a hosted
`web_search*` type can select the explicit MCP search shortcut. Automatic and
mixed hosted search now use the model/MCP coordinator described below.
Unsupported search constraints still return HTTP 503 with operator diagnostic
`kiro_hosted_web_search_unsupported`, before account selection or provider
traffic. A configured next provider receives the original tool definitions;
no required capability is silently removed and no Kiro account is put into
cooldown for a capability mismatch. Public errors retain normal redaction and
the correlated usage ID.

Dispatcher regressions exercise buffered and streaming responses, document
rejection before upstream traffic, retained client tools, current MCP result
shapes, and failed-search usage. A real local HTTP fallback-chain test sends
an unsupported hosted-search request through Kiro, then verifies that the
next provider receives both tools, search domain constraints, and the original
requested model.

The extracted IDE document validators were also executed directly: 24 fixture
comparisons confirmed malformed-input rejection, Node-compatible trailing
bits, and the five binary MIME signature checks used by the Rust regressions.

Follow-up verification: the same affected-crate commands above passed 1,544
tests using an isolated local Postgres instance. The three pre-existing
ignored tests remain unchanged. All-target Clippy passed with `-D warnings`;
only the existing Cargo future-incompatibility notice for `redis 1.6.0`
remains. The exact changed files were formatted and reviewed. These follow-up
changes are local and have not been pushed or deployed.

## Model-driven hosted search

`kiro_hosted_search.rs` handles automatic basic hosted search, including
requests that also declare custom tools. It exposes the search query schema
to Kiro as a native tool, executes requested searches via the selected
account's MCP client, and appends the actual assistant message and native
tool results before requesting the next model turn. Conversation identity,
sealed reasoning, model settings, and account/key permits are retained.
Client tools remain client-executed: a turn with pending client calls returns
`stop_reason: tool_use` with their original IDs and inputs.

The existing buffered Kiro response validator is reused for each model turn,
including refusal handling, token accounting, cache anchors, and retry
controls. `hosted_tools.rs` supplies shared block-event rendering and usage
aggregation. One request produces one correlated usage event containing all
completed model turns, known credits, and a search count. MCP does not return
a credit meter in the integrated response, so its costs are marked missing
rather than claiming the known model credits cover searches. If search fails
after a model turn, the consumed model tokens/credits remain accounted.

Streaming replies send headers and keepalives before the first model turn
finishes. Validated model content is emitted at **model-turn granularity**,
followed by `server_tool_use` / `web_search_tool_result` progress and subsequent
model content. This path does not yet relay individual tokens within each
model turn. There is one message start/stop and monotonically increasing
content-block indices. Dropping the response cancels pending work and records
completed turns as a client disconnect; the coordinator never detaches model
or MCP execution in the background.

Supported hosted types are `web_search_20250305` and the existing
`web_search` spelling. The default budget is five searches; callers can select
up to ten. Model turns are bounded by the search budget plus two recovery
turns, and accumulated output is bounded. A model that exceeds its search
budget receives `max_uses_exceeded` and can finish without more searches.
`tool_choice: none` and zero search uses disable gateway search execution.
Custom tools named `web_search` remain custom tools.

Domain allow/block lists, user location, dynamic-filtering variants, and
larger explicit search budgets are not implemented by this adapter and retain
the early fallback path. Their capability is not inferred from the generic
MCP envelope. References for the external block shapes and error codes:
[server tools](https://platform.claude.com/docs/en/agents-and-tools/tool-use/server-tools)
and [web search](https://platform.claude.com/docs/en/agents-and-tools/tool-use/web-search-tool).

Local HTTP regressions cover model → MCP → model, streaming and buffered
results, original native tool IDs/history, mixed client calls, bounded
repeated searches, aggregated tokens/credits, MCP errors, cancellation during
search, and streaming startup while the first model response body is stalled.
Automatic no-search answers are also covered. Final affected-crate testing
passed 1,550 tests against isolated local Postgres, with the same three
pre-existing tests ignored. All-target Clippy passed with `-D warnings`.
These tests use local HTTP upstream fixtures;
live account eligibility and search service availability are not established
by the suite. Production has not been updated.

## Stable 1.2.56 alignment (2026-10-12)

The official stable download page still lists IDE **1.2.56**. This update pins
KAS **0.66.32** and the agent bundle SHA-256
`ad80fe24b08aa8b8ab9987c9f42870e5b8539c6e97aa4243d8ebfeac3a72da1e`.
The previous 1.1.70 archive remains available. All 88 Runtime Smithy shapes
remain identical; the control-plane catalog adds consent/disclaimer/fallback
metadata. Source comparison and pure-helper probes were performed against this
bundle, not inferred from SDK types alone.

| Surface | Implemented behavior / source anchor |
| --- | --- |
| Tool schemas | `d2r`, `g0t`, `G6u`: retain root unions and referenced definitions; collapse nullable array wrappers only when references remain valid, then relocate local JSON pointers. Images no longer replace tool schemas with permissive objects. |
| Reasoning replay | `XKu`, `S0t`: retain ordered sealed phases across consecutive assistant blocks; validate `.KAS-LRP1:` envelopes against the selected model, exact text and tool set. Invalid envelopes lose only the envelope. `KIRO_LEGACY_RESPONSES_REPLAY=false` disables restoration. Hosted-search continuation keeps sealed phases even when client thinking is hidden. |
| Recovery | `QKu`: complete a retryable transport/stall after stop only with no unfinished tool; complete a stalled trailing tool only after its stop. Pure open reasoning has one retry. Standard downstream SSE cannot retract committed content, so retry is restricted to requests with no committed output. |
| Region | `VAe`, `HAe`, `zJo`: explicit API override, profile ARN Region, login Region, then `us-east-1`. Authentication Region remains separate. Refreshed profiles affect canonical Runtime endpoints; explicit endpoint overrides remain respected. |
| Model catalog | Read `defaultModel.modelId`; retain disclaimers, consent status/description/terms and advertised refusal fallback models. Metadata does not grant consent or change configured gateway fallback policy. |
| Images | `u$r`, `jDi`, `L4u`: model/count limits and Base64 byte ceilings, bounded encoding ladder, and no-vision placeholders. See [image preprocessing](kiro-image-preprocessing.md) for codec/resource boundaries. |
| CreateResponse | `l6u`, `M6u`: feature-selected `/v1/responses`, `instructions`, reasoning seals, documents/images, tools, SSE usage/credits, refusals, code references and normalized errors. Model handoff compaction maps to `model_context_window_exceeded`. |

`create_response_api` is read from the hashed, account-scoped feature
configuration. Only the exact value `create_response` selects the new path;
missing, disabled, boolean or unknown values keep native generation. Native
`systemPrompt` remains governed by `system_field_injection`; mapping that field
to Responses `instructions` does not override server-side eligibility. No
account feature flag is forced on locally.

The adapter feeds both protocols into the existing native event pipeline, so
streaming/buffered clients, hosted search, usage accounting and error routing
share the same behavior. Missing metering after recovered stream tails remains
missing; the gateway does not synthesize credits. Recovery reasons are recorded
as `post_stop_complete`, `stall_tool_complete` or `reasoning_stall` in the Kiro
timeout diagnostics. Complete tools can be returned to a client for execution;
the gateway does not execute arbitrary client tools itself.

Control-plane opt-in/telemetry/device-sign-in SDK shapes are retained as source
findings, not exposed as account mutations. The inspected IDE does not exercise
those new organization-management shapes on the API generation path.

Validation used an isolated local PostgreSQL database: the full workspace suite
passed 3,542 tests with four existing ignores. After adding the consecutive
replay-envelope regression, the final affected-crate suite passed 1,404 tests
with three existing ignores. The ignored cases require Valkey or a manual
allocation benchmark. Full-workspace all-target Clippy passed with
`-D warnings`; Cargo still reports the existing Redis dependency's future
incompatibility notice. Local HTTP tests exercise native/Responses dispatch in
both streaming and buffered modes. Account eligibility and production behavior
have not been verified by these local fixtures; this change is not deployed.

## Stable 1.4.62 alignment (2026-11-01)

The pinned official stable Linux artifact is
[IDE 1.4.62](https://prod.download.desktop.kiro.dev/releases/stable/linux-x64/signed/1.4.62/tar/kiro-ide-1.4.62-stable-linux-x64.tar.gz),
published on 2026-10-28. Archive SHA-256:
`93eefb73a3f72cd2d43b0e6259faa8c5105942cd914100eeb3e44a467a362821`.
The agent bundle SHA-256 is
`68d2a63c6af4e8b8bc7283ccdf5c32d73776d1baec522046630c427731e37358`;
application commit `8afe855172044f1d29d45a1ca6c7a1084c6ac123`, extension
1.1.641, KAS 0.66.70, Node 24.21.0 and Electron 44.4.3. Runtime SDK 1.0.0 and
SSO OIDC SDK 3.980.0 remain unchanged. Header defaults now use these versions.

The normalized Smithy comparison with 1.2.56 includes scalar aliases, lists,
maps, structures, unions, errors and operations, resolving minified references:
all **88 Runtime definitions match**, including field types, header/query
traits and required-field counts. The earlier 59-structure field-name check
was narrower. Control plane grows from 62 to 71 definitions: nine additions
for `GetUserPreference`, model consent and stored fallback metadata; three
existing structures gain `bonusType` or OpenTelemetry connectivity fields.
Those fields do not require extra generation calls or authorize new account
mutations. The gateway's configured routing remains authoritative; the IDE's
stored fallback preference does not re-enable a disabled Key fallback chain.

| Generation surface | Source and gateway check |
| --- | --- |
| Native envelope | `buildRequestCommand` and `buildConversationState`: conversation/root/continuation IDs, profile, agent mode, additional model fields and feature-gated system prompt retain their roles. No native `safeguards` field exists. |
| Responses conversion | `Fhd`, `Lhd`, `Bhd`, `y5o`: ordered user/assistant/tool output, image/document data URLs, function schemas, sealed reasoning and conversation metadata. `spectask` now emits `kiro:agent_task_type`. |
| Reasoning controls | `fZl`, `HGe`, `iOt` select model-supported thinking fields before `Uhd`, `N2o`, `O2o`, `M2o` map them to `reasoning.type`, `effort`, `summary`. Disabled thinking no longer rewrites effort to `none`; output-config effort takes precedence. Nonempty summary/display forwarding requires Responses and an emitted, schema-supported type. |
| Errors and stream termination | Responses refusal details are preserved. Unknown incomplete responses remain incomplete; they cannot become successful end-of-turn or a safe judgment. Existing context-limit conversion still yields the client compaction error. |
| Endpoint and headers | Runtime vs Responses remains account-feature-selected. Bearer/token type, profile, origin, invocation ID, attempt count, opt-out, client attribution and refactored UA retain separate client roles. Test-only IDE execution/presentation headers are not fabricated. |
| Other API paths | Model catalog/schema gating, feature discovery, MCP, region resolution and social/IdC refresh retain their existing wire shapes. New organization preferences and telemetry configuration are outside the generation adapter. |
| Native permission classifier | `U2p`, `P2p`, `YLp`, `jLp`, `zLp`, `lDs`, `PLs`, `dQ`: real two-stage judgments, bounded evidence, six-second stage deadline and bounded pre-response retries. See [auto-mode usage](kiro-claude-auto-usage.md). |

The Responses reasoning fixture was generated by executing the pinned IDE
helpers, and the classifier selection oracle does the same for seven Unicode,
budget-sharing and sibling cases. Existing dispatcher tests capture native
and Responses requests, JSON/SSE output, images/documents, tool replay, feature
headers, hosted search and account/model usage. This verifies the gateway's
supported API paths; it is not a claim to implement every IDE UI, local tool,
organization-management operation or server-side feature rollout.

Claude 2.1.316's server review contract is bridged to Kiro's real classifier;
Kiro does not natively emit Anthropic `safeguard_results`. The gateway preserves
original tool-use IDs and turns genuine verdicts into the client's JSON/SSE
shape. The legacy XML path continues to use real judgments. Review tokens and
credits join the main request's totals; internal and recognized XML reviews
are exempt from local Kiro RPM reservations while physical-call metrics remain
complete. Production deployment is a separate operation.

Reproduce the normalized SDK comparison without starting either extension:

```sh
node scripts/kiro-protocol/compare-shapes.cjs \
  /path/to/kiro-1.2.56/extension.js /path/to/kiro-1.4.62/extension.js
```

The script reports both bundle hashes, definition counts and exact changed
shapes; it uses the console's pinned TypeScript parser. Classifier evidence
fixtures use a separate allowlisted VM execution script linked in the usage
guide.

### Responses summary capability regression (2026-11-01)

The official [Linux stable metadata](https://prod.download.desktop.kiro.dev/stable/metadata-linux-x64-stable.json)
was rechecked and reports `currentRelease=1.4.62`. Its `HGe` helper omits a
thinking type when the model does not advertise the adaptive/disabled toggle;
`iOt` then builds the supported effort-only fields. Checking `Uhd` alone is
insufficient: that serializer will also serialize a caller-supplied summary
without a type, which the live Runtime rejects with HTTP 400.

The gateway now forwards display only inside the supported thinking object.
For a model without the toggle, `adaptive` plus `summarized`, `updates`, or
`omitted` retains the previously working effort-only wire shape. Models with
the toggle retain explicit type and display on Responses. Native EventStream
requests never gain a display field. Budget-based thinking and downstream
visibility rules remain unchanged; the gateway does not invent an upstream
type or alter a Key's reasoning ceiling to repair a rejected request.

The regression test first reproduced the malformed summary-without-type
request. Coverage now spans native/Responses, both toggle capabilities,
adaptive/disabled/budget-based thinking, absent/empty display, `omitted`, and
the observed `summarized` and `updates` values. The dispatcher test sends the
production model `claude-opus-5.5` through real local HTTP in buffered and
streaming modes,
applies the Key's medium ceiling to a high-effort request, and checks the
complete upstream reasoning object. Its Responses fixture rejects an orphaned
summary with the production error message.

The same incident window also contained upstream capacity failure after
visible output, provider RPM/quota exhaustion, client disconnects, and
rejections before provider dispatch. Those require their existing error
boundaries: do not switch models after committed output, bypass a rate limit,
replay a cancelled request, or bypass authentication. The existing capacity,
fallback-exhaustion, disconnect and admission regressions cover those paths.
They are not evidence of another malformed reasoning conversion. Local test
success does not establish production recovery; deployment and live Usage
verification remain separate steps.

### Account model availability for bundled aliases (2026-11-01)

Post-release Usage exposed another unnecessary model fallback: a bundled Opus
4.6/4.8 alias could be sent to an account whose current catalog did not contain
the resolved upstream ID, producing `Invalid model ID` HTTP 404. The native
dispatch catalog check previously covered synced/unknown models only. It now
also covers bundled aliases, so an unavailable account is skipped within the
existing account retry budget before any inference call. If no routed account
advertises the model, the existing explicit model-unavailable error and Key
routing policy apply. The gateway does not substitute a different model or
change account health for a catalog mismatch.

The local HTTP regression covers both affected aliases, buffered and streaming
clients, a preferred account missing the model followed by a supporting account,
and an exhausted pool. It verifies that unsupported accounts receive no
inference request and that the supported account retains the original model.


### Runtime request validation and short throttling (2026-11-02)

Stable metadata still reports **1.4.62**. Two live request conversions were
reproduced against the public gateway: Opus 4.8 rejects `thinking.display=updates`
with an enum containing `summarized` and `omitted`; Opus 5 rejects an inline root
`oneOf` in a tool schema. These are distinct from model availability and account
quota failures.

Display now follows the selected model's `additionalModelRequestFieldsSchema`
(object or serialized JSON). A supported value passes through; `updates` maps
to the supported `summarized` value, and unsupported values are omitted. Missing
schema metadata uses the Runtime's known `summarized`/`omitted` values. Existing
thinking-type and Responses capability gates still apply.

After the IDE schema normalization, the gateway places root `allOf`, `anyOf`
and `oneOf` constraints in a collision-free `$defs` entry and references it from
the root. Existing root references join that entry, and local pointers into
moved constraints are relocated. Properties, required fields and branch
exclusivity are preserved. This is a gateway adaptation for the observed Runtime
validator, not a claim that the IDE performs this extra transformation. A public
request with the referenced constraints returned the requested tool call; local
JSON Schema validation tests compare valid and invalid instances before/after.

Native generation, Responses and MCP can retry an HTTP 429 three times on each
account before rotating. Retryable transport errors allow two retries on each
account; with stream-error recovery enabled, pre-output EventStream errors,
including temporary capacity and throttling failures, do too. Account rotation
resets the per-account allowance. Nine shared retry slots cover same-account
retries and account changes within a native level:
for a simple generation this permits up to ten attempts including the first.
The configured account-attempt limit and the number of eligible accounts can
stop the chain sooner.

Modeled millisecond hints and HTTP `Retry-After` are respected; absent hints use
jitter. A hint above five minutes, an explicit daily/five-minute credit limit,
and a 402 switch accounts within that request without retrying early. The native
review classifier keeps its separate retry policy and deadline. Usage records
the retry reason, count and accumulated delay. Local admission, client
cancellation and errors after committed output retain their existing boundaries.

Cache affinity no longer waits for an upstream-cooled account when another
eligible account can serve the request. It keeps the cooldown and proceeds to
warm/cold alternatives; local concurrency/RPM waiting is unchanged. This avoids
concentrating the next burst on the same upstream-throttled account.

Validation: full-workspace tests passed 3,640 cases with six existing ignores,
using an isolated local PostgreSQL database. Workspace all-target Clippy passed
with `-D warnings`; the existing Redis future-incompatibility notice remains.
The console typecheck/build passed. Public post-deployment request and Usage
verification remain separate from these local gates.
