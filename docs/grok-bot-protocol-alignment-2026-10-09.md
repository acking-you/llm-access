# Grok Bot 0.68.1 protocol alignment

The official stable Linux update feed returned desktop **0.68.1**, build
`33103062f95061ccf9c81c5b365d37ab152c3b66`, on October 9, 2026. The downloaded
AppImage is 134,055,925 bytes. Its SHA-256 matches the update feed:
`2fe7c5acecccd557a133b0c6192997ec0c1320f1e9fc7beffcca6b5e8cefba5b`.
The extracted `package.json` also reports 0.68.1. The previous 0.59.1 package
was retained. This inspection did not replace the running desktop application.

Sources:

- [Official update feed](https://api2.cursor.sh/updates/api/update/linux-x64/sand/0.59.1/0000000000000000000000000000000000000000/stable)
- [Pinned official AppImage](https://downloads.cursor.com/grokbot/stable/33103062f95061ccf9c81c5b365d37ab152c3b66/linux/x64/Grok_Bot_0.68.1.AppImage)
- [Official model-selection documentation](https://cursor.com/help/grok-bot/models)
- Extracted desktop modules: `dist/electron-main/proto.cjs`,
  `dist/electron-main/main-app.cjs`, and `dist/node-agent-coordinator/main.cjs`.
  Protocol comparisons use the exported message descriptors, including field
  numbers, JSON names, optionality and enum values, rather than minified names.

## Model selection

Neither `CreateGrokBotTemporalAgent` nor `SendGrokBotUserMessage` gained a model
selector. No model-selection RPC was added to `GrokBotService`. The desktop
package is a client for server-managed agents; it does not contain the deployed
server's model catalog or model-routing implementation.

The package does **not** establish whether a particular request uses Claude
Opus 5.5. Model-like strings in shared client code are not an entitlement list.
The official documentation continues to describe server-selected models without
a per-user/per-request selector or disclosure of the selected model.

The old `sand_model_selection` feature flag is absent from 0.68.1. The shared
`SAND_DEFAULT_MODEL_ID` constant remains `grok-4.5` in both inspected versions;
it is not the server agent's model catalog. Searches of the shipped application
JavaScript found no `Opus 5.5`, `claude-opus-5.5` or `claude-opus-5-5` identifier.
This cannot rule out a newer model deployed behind the server-managed agent.

`grok-bot:default` therefore remains the truthful gateway model ID. A server-side
model upgrade can serve that ID without adding named-model aliases to our
adapter. Custom client tools still use the existing validated simulation
protocol; these RPCs do not accept client-defined inference tools, sampling
controls, or reasoning-depth settings.

## Changes found in the package

`GrokBotService` grew from 239 to 270 methods. Most additions concern Bot tasks,
library documents, group-chat documents/canvases, image precaptioning, meeting
records, notification permissions and team Bot access/management. They are
product operations, not a new Messages/Responses model endpoint.

| Area | Verified change or current contract | Adapter behavior |
| --- | --- | --- |
| Agent creation | Optional `createdAutomatically`; desktop verifies returned `agentId` and `harness` | Retain ordinary creation semantics and verify Temporal identity before sending |
| Prompt dispatch | New `initiator` and optional `taskId` | Mark API conversation input as user-initiated; omit task IDs for a fresh agent |
| Acceptance | Desktop accepts Box, Temporal and duplicate delivery; refusal has `failureCode` and `message` | Honor delivery status without replay; preserve explicit refusal details and return an error before accepting downstream SSE |
| Turn failures | Added `UNPAID_INVOICE` and account attribution (`OWNER` / `ACTING_USER`) | Preserve account/summary; classify billing as 429 and unavailable team policy as 503 instead of generic 502 |
| Transcript bodies | Desktop resolves inline, omitted and blob-backed bodies | Re-list the exact omitted sequence and retrieve the corresponding presigned `blobs/<hash>` object, with bounded reads and checksum verification |
| Completion | New `ListGrokBotAgentStatuses`; live probes returned a complete reply without watch running/idle transitions | Confirm the exact agent is idle, then read the durable transcript tail because status can overtake watch delivery; retain checks for composing, retries, subagents and approval/handoff requests |
| Agent listing | Added `truncated` | An incomplete list cannot prove an ambiguously created agent is absent during cleanup |
| Upload/watch/delete | Their request schemas remain unchanged | Retain scoped attachments, transcript watching, interruption and deletion |

Transcript retrieval was already part of the desktop reader in the previous
package; this alignment closes an omission in our adapter. Omitted-body reads
check the agent/session request, sequence, generation and entry kind. Presigned
blob requests carry no account authorization header and do not follow redirects.
Response size limits and exact reply/tool validation still apply after retrieval.

The new image-precaption and document-library APIs are not advertised as native
vision, hosted-search or document-input support by this adapter. Those require
their own end-to-end API conversion work. Request capability checks continue to
reject unsupported controls before upstream execution, so routing can select
another eligible provider without silently losing the requested capability.

## Validation

Regression coverage includes both Messages and Responses, buffered and SSE
output, simulated tool calls and history, large-prompt attachments, explicit
refusal before SSE acceptance, numeric/string failure enums, unpaid-invoice
account attribution, exact omitted-row retrieval, blob-path/checksum checks,
and cleanup with truncated listings.

Completion regressions also cover missing live-state transitions, a final reply
that is durable while the watch still contains only progress, transient idle
status between native steps, and generation changes. A live attachment probe
confirmed that ending on the first idle status could interrupt the request
between its progress message and correctly framed final reply. Completion now
requires the final reply's explicit wire-frame opener as well as idle status;
the entire frame and tool payload are then validated normally. Final-tail reads
paginate by sequence. Progress messages cannot become tool calls.

Post-review completion corrections:

- Completion waits until every partially received Connect frame has been
  decoded. A split `turnFailed` or Connect error frame cannot be bypassed by
  either watch-state completion or the status RPC. An incomplete frame at EOF
  remains an error.
- A clean Connect end can finish an already-completed reply. Typed Connect
  errors still take precedence; malformed endings and trailing data already
  received after an end frame are rejected. A clean end alone cannot complete
  a busy turn.
- The latest owned live state determines watch completion, including multiple
  states in one snapshot. A later busy state cancels an earlier idle decision.
  Completion survives a split heartbeat, but new or changed reply text requires
  confirmation again so an earlier idle state cannot finish a newer reply.

Nine additional regression tests exercise these cases through the public
provider against a local mock RPC server, including split headers and payloads,
status-based completion, actual final replies after resumed work, and exactly
one agent deletion per request.

Final local verification after these corrections:

- `cargo test -p llm-access-cursor-protocol -p llm-access-cursor --locked --jobs 4`:
  1,077 tests passed, zero failures (`RUST_TEST_THREADS=1`).
- `cargo clippy -p llm-access-cursor-protocol -p llm-access-cursor --all-targets
  --locked --jobs 4 -- -D warnings`: passed. Cargo still reports the existing
  Redis 1.6.0 future-incompatibility notice; there are no Clippy warnings.
- Exact changed Rust files formatted; dedicated local diff review completed.

Before the post-review completion corrections, the adapter was also called
directly with the existing managed OAuth account and its configured proxy,
outside the running production service. These live checks were not repeated
for the transport/state corrections, which use the local regression server.
Each check asserted its expected output marker; the tool check additionally
asserted `tool_use`, and the streaming check required `response.completed`
without `response.failed`.

| Live case | Result | Duration |
| --- | --- | --- |
| Messages text | HTTP 200, expected text | 14.8 s |
| Responses SSE | HTTP 200, completed stream | 13.2 s |
| Forced simulated client tool | HTTP 200, expected tool and arguments | 14.4 s |
| Actual tool-result continuation | HTTP 200, expected continuation | 12.8 s |
| Prompt above 210 KB, uploaded as an attachment | HTTP 200, expected final text | 45.9 s |

Each request interrupted/deleted its own temporary agent. The blob-backed body
path is covered by local validation tests; these live replies did not establish
that the server used blob storage for their response bodies.

Production publication is separate from this source alignment.
