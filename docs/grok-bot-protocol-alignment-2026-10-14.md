# Grok Bot 0.70.2 alignment and completion race

## Official package

The [stable Linux update feed](https://api2.cursor.sh/updates/api/update/linux-x64/sand/0.68.1/33103062f95061ccf9c81c5b365d37ab152c3b66/stable)
returned **0.70.2**, commit `52da656f56d317510ca65ad6af3d69a2cde461e0`.
The [official AppImage](https://downloads.cursor.com/grokbot/stable/52da656f56d317510ca65ad6af3d69a2cde461e0/linux/x64/Grok_Bot_0.70.2.AppImage)
was downloaded and extracted. Its SHA-256 matches the feed:
`63feec8c0b9976cb25289b13a5c8598cdb882ba9ef2d292ce990cc427b46a2e0`.
The extracted `package.json` confirms the version. No local desktop installation
was replaced.

Comparison used the exported `dist/electron-main/proto.cjs` service/message
descriptors, recursively including each RPC's request, response, nested types
and enums, plus the actual `main-app.cjs` dispatch/upload implementations.
`GrokBotService` grew from 270 to 309 methods. Most additions implement document,
meeting, Teams, vault, file-library and account-management UI operations.

The request-relevant changes are:

- Versioned client identity is now 0.70.2.
- `SendGrokBotUserMessage` adds `sendSource`; API chat requests use `CHAT`, while
  retaining the user initiator and a fresh message ID.
- Attachment upload first negotiates with `BeginGrokBotAttachmentUpload`.
  The gateway supports store-backed single PUT, completion aliases and abort
  on failure. Box chunk upload is used only for an explicit `USE_BOX` response.
  The supported 1 MiB API prompt fits a single PUT, so multipart support is not
  advertised. Neither prompt truncation nor error-based endpoint fallback is
  added.
- The new `pageTitleChanged` watch frame does not contain API reply content and
  needs no conversion. Agent creation, message delivery, transcript body
  hydration, statuses and cleanup retain their inspected wire contracts.

Presigned PUTs carry only their target headers, with no account bearer,
checksum or team headers. Redirects are disabled; production upload URLs must
use HTTPS. Content length and complete-upload refusal are validated. Failed
uploads are aborted by their exact token, then the request's agent is cleaned
up through the existing lifecycle.

The [official model-selection documentation](https://cursor.com/help/grok-bot/models)
still describes a server-selected model without a per-request model picker.
This change retains `grok-bot:default`, validated client-tool simulation, and
the existing explicit capability checks. Product operations are not advertised
as native gateway inference features.

## Reproduced production failure

A fixed-account request through the running AWS Cursor/Bot service reproduced
HTTP 502 in 11.5 seconds, usage ID
`8429d5b6-f6e8-47b6-aba6-a1ecf2a6757b`.
Both its persisted Usage detail and the service log report:
`Grok Bot ended without a text reply`.

The old transcript state machine treated a running-to-idle notification with
no delivered `send-message` row as a failed turn. Status and transcript rows
arrive independently; the idle notification can precede a valid durable reply.
The adapter therefore interrupted and deleted its agent before recovering that
reply. A plain-text control succeeded on the same account and proxy.

The corrected reader accepts the idle state without inventing an answer,
checks the exact agent's status even before the first reply, and reads its
durable transcript tail using zero as the initial anchor. It still requires
the complete framed reply and validates the entire tool payload before
exposing it. Approval, handoff, busy/retrying/subagent states, typed failures,
partial Connect frames, generation changes and unrelated agents retain their
existing checks. Explicit null optional interaction fields equal absence.

## Verification

- Cursor protocol and data-plane tests: **1,079 passed**, zero failures.
- Workspace all-target Clippy with `-D warnings`: passed; only Cargo's existing
  Redis future-incompatibility advisory remains.
- New regressions exercise idle-before-first-row recovery in both response
  modes; store PUT exact bytes and header isolation; abort on rejected PUT;
  explicit Box negotiation and existing ownership/acknowledgement validation.
- A standalone executable using the modified provider and the production
  account's actual bound proxy completed two tool/result rounds in buffered
  and SSE modes. Exact quotes, newlines and backslashes in tool arguments were
  checked, followed by the expected continuation text.
- The modified provider also completed a request above 200,000 UTF-16 units
  through negotiated attachment upload. The single-PUT branch is covered by a
  mock endpoint; the live result alone does not establish which negotiated
  backend was selected.

Account credentials stayed in memory, and temporary gateway test keys were
deleted. Publication and deployed-service checks are recorded separately.
