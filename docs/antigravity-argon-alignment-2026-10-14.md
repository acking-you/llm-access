# Antigravity Argon request alignment (2026-10-14)

The official rollout enables Gemini 4 Argon for Google AI Ultra and eligible
Gemini Enterprise subscriptions. It does not promise access for Google AI Pro.
Our account catalog remains provider-advertised: recognizing an Argon model ID
in the converter does not grant an account access to it.

## Inspected artifacts and boundaries

The [official download page](https://antigravity.google/download) distributes
both the newer Antigravity desktop app and a separate standalone IDE:

| Artifact | Version | SHA-256 |
| --- | --- | --- |
| Linux x64 desktop app | 2.23.0 / 5238607586394112 | `95d6e267501ee32babdd8a643e90da4229752ca34547a16072fc41a4badcdf10` |
| Linux x64 standalone IDE | 2.5.5 / 4923483625488384 | `0c5233b297d2b3aebb61af49f8944012c2953d361a5ebb16978490636917f831` |

Downloads:

- [Desktop archive](https://storage.googleapis.com/antigravity-public/antigravity-hub/2.23.0-5238607586394112/linux-x64/Antigravity.tar.gz)
- [IDE archive](https://edgedl.me.gvt1.com/edgedl/release2/j0qc3/antigravity/stable/2.5.5-4923483625488384/linux-x64/Antigravity%20IDE.tar.gz)

The IDE product commit is `ecfbad74d93962fc8ca485d93ab9b4f3d4cb6cf8`.
Its archive is unchanged from the October 6 investigation. Its VS Code base
version, 1.107.0, is not the Antigravity IDE version.

Desktop `resources/app.asar` contains `dist/languageServer.js`. The launcher
passes `--standalone`, `--subclient_type hub`, `--override_ide_name antigravity`,
`--override_ide_version <app version>`, `--override_user_agent_name antigravity`,
`--api_server_url https://generativelanguage.googleapis.com`, and
`--cloud_code_endpoint https://daily-cloudcode-pa.googleapis.com` to the native
`resources/bin/language_server`.

Generation is implemented in that native server, not wholly in JavaScript.
The new binary contains `gemini-4-argon` and its `-low`, `-medium`, `-high`
model IDs. Extracted protobuf descriptors retain the Cloud Code request fields
`project`, `request_id`, `request`, `model`, `user_prompt_id`, `user_agent`,
`request_type`, and `enabled_credit_types`. Their presence is schema evidence,
not proof that every optional field must be sent on every request. The app's
UI, local agent loop, and Interactions-related native internals are not gateway
request-conversion features and are not claimed as implemented here.

## Confirmed gaps and implementation

| Boundary | Previous behavior | Aligned behavior |
| --- | --- | --- |
| Session metadata | Generation and account refresh had separate implementations; refresh used `antigravity/1.0` | Shared IDE metadata (`ideName`, `ideType`, `ideVersion`) and versioned client identity |
| Entitlement load | One load, plus endpoint fallbacks in snapshot discovery | Production control endpoint; one provisioning reload when `paidTier` is absent and project is not the explicit empty string, matching IDE JS |
| Catalog routing | Sandbox-first discovery could differ from generation | Catalog and generation share the session's project and `paidTier.usesGcpTos` host selection |
| Discovery failures | Could drop project, probe other hosts, or return a partial successful refresh | Preserve the selected production endpoint and HTTP failure; do not overwrite catalog from an unrelated environment |
| Generation User-Agent | Bare `antigravity` | Same versioned client identity validated against the current service |
| Gemini effort | Only Gemini 3 names selected level-based thinking | Argon base and native low/medium/high IDs use `thinkingLevel`; explicit effort wins; explicit token budgets stay explicit |
| Argon transport | Buffered callers used the unary generation RPC | Use native streaming and aggregate for buffered callers, avoiding the lower unary output cap |
| Native signatures | Tool signatures preserved; buffered thought signatures and normal-text/empty-part signatures lost | Preserve exact native part boundaries in provider-owned replay, across Messages and Responses, stream and unary |
| Hosted search | Multi-step replay present, single-step signed text could lose its signature | Retain signed single-step responses through native content replay |
| Cross-provider fallback | Tool/search replay recognized as foreign | Content replay also stays within the Antigravity boundary |

The versioned User-Agent is derived from the inspected standalone IDE's JS.
It is not an assertion that every native server binary uses that exact header.
An account-pinned differential test established the practical requirement:
same production endpoint, model, account proxy and minimal request, versioned
`antigravity/2.5.5 linux/x64` returned 200, while bare `antigravity` returned 404.
Adding the existing `GOOGLE_ONE_AI` credit declaration did not cause the error.

`ag_content_v1` is a gateway transport envelope, not a Google wire field. It
carries the original model parts, their client tool call IDs, and the number of
visible converted parts, so replay restores signed parts without deleting
preceding assistant context. It is carried as opaque Messages reasoning or
Responses encrypted content. Malformed owned envelopes are rejected before
network dispatch; user/tool JSON is not searched for these prefixes. Existing
compact tool-call replay remains unchanged for tool-only signatures. Hosted
search continues to own its complete multi-step replay.

Google's [thought-signature documentation](https://ai.google.dev/gemini-api/docs/generate-content/thought-signatures)
requires signatures to remain attached to their original parts. Text and
signature-only final parts matter as well as function calls. Clients must
return the opaque reasoning items they receive for faithful replay.

Existing Claude output/thinking budget limits, client-instruction
normalization, account admission, and same-account OAuth renewal remain in
place. The gateway does not advertise Argon to Pro accounts by inventing
catalog entries or silently translating Argon into another model.

## Live account evidence

All seven configured accounts were checked using their actual bound proxies.
Six successfully loaded their subscription and catalog as Google AI Pro; the
seventh returned 401. The six production catalogs contained 22 models,
including the native Gemini 3.8 Flash low/medium/high variants, with no Argon
entry. The old sandbox discovery reported 19 for those accounts.

| Observed state | Accounts | Result |
| --- | ---: | --- |
| Working generation credentials | 3 | Flash control request 200; both `gemini-4-argon-low` and `gemini-4-argon` returned 404 `NOT_FOUND` |
| Google verification required | 3 | Flash returned 403 `PERMISSION_DENIED`, `Verify your account to continue.`; no further model probes |
| Invalid current credential | 1 | Session load returned 401 `UNAUTHENTICATED`; not evidence of account suspension |

These results establish that none of the current accounts was demonstrated to
serve Argon. The successful Flash controls distinguish Argon access failures
from a generally broken transport. They agree with the
[official rollout eligibility](https://antigravity.google/blog/gemini-4-argon-in-google-antigravity).
A further account-pinned check used desktop version 2.23.0 in both session
metadata and User-Agent: Flash still returned 200, the production catalog still
contained no Argon, and Argon base/low/medium/high all returned 404. This rules
out the older IDE identity as the explanation for those model-access results.

A successful Argon generation/tool-loop test still requires an eligible account;
converter fixtures cannot substitute for that entitlement test.

The public Gemini API also documents Argon's multi-hop long decode, including
`CONTINUATION` and continuation tokens. Automatic long-decode continuation is
not implemented in this gateway change. The native binary contains the schema
fields, but no current account can validate that lifecycle through Cloud Code.
This report therefore does not claim all Argon-specific runtime features are
fully aligned. Ordinary streaming/buffered requests and signature replay are
the implemented scope; long decode remains an explicit follow-up. See
[thinking and output limits](https://ai.google.dev/gemini-api/docs/generate-content/thinking)
and [long decode](https://ai.google.dev/gemini-api/docs/generate-content/long-decode).

This work does not change any account's subscription, key policy or proxy
binding. Account refreshes were requested through the existing admin API. No
production service was deployed or restarted for this investigation.

## Verification record

Checks ran in an isolated worktree containing this diff on top of
`670f0f7`, including the independently completed Kiro change, with a temporary
local Postgres database. No integration test used the production database.

- Workspace tests: 3,560 passed, four existing optional Redis/Valkey or manual
  benchmark tests ignored; Postgres integration tests ran.
- After the final Argon transport changes, all five affected/reverse-dependent
  packages were retested: 1,225 passed, three existing ignored tests.
- After removing the duplicate untagged Gemini thought signature, the protocol
  and shared replay suites were rerun: 108 tests passed, none ignored.
- Signature boundary regression tests cover both public protocols, streaming
  and buffered responses, native thought/text/signature-only parts, function
  IDs and name qualification, hosted search, malformed replay, and foreign
  provider handling.
- Workspace all-target Clippy ran with `-D warnings`. Cargo still reports the
  existing future-incompatibility advisory for the Redis dependency.
- An independent executable using the modified provider ran against a pinned
  production Pro account through its configured proxy. Both caller stream
  modes completed a real Flash tool call, tool-result replay returning `OK`,
  and a third turn replaying the signed text and returning `DONE`.

No successful Argon generation is claimed. The missing entitlement and the
unimplemented long-decode follow-up remain distinct from the verified Flash
transport, tool-loop and signature fixes.
