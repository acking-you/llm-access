# Grok Bot agent API and shared tool simulation

For the subsequent desktop 0.68.1 schema comparison and adapter changes, see
[October 9 protocol alignment](grok-bot-protocol-alignment-2026-10-09.md).

The September 27 live probe confirmed that OAuth-authenticated
`GrokBotService.SendGrokBotUserMessage` works, while the old
`InferenceService.Stream` rejects this Bot account and `RunInferenceSSE`
explicitly rejects Sand traffic. The adapter follows desktop 0.59.1's agent
protocol. It exposes only `grok-bot:default`: the server chooses the underlying
model. Named models continue through Cursor or Grok Build.

The separate `grok-pool:auto` routing alias explicitly opts into choosing among
Cursor/Grok Build models and Bot's server default according to available quota.
It does not add model selection or reasoning-depth control to the Bot API.
Reasoning levels on this alias are best-effort preferences: Bot uses server
defaults and records the unapplied request settings in Usage diagnostics. Forced
key reasoning still excludes Bot. Named Grok requests still cannot fall through
to Bot.

`llm-access-managed-protocol::tool_simulation` is the reusable, stateless part.
Providers pass a normalized Messages request to `prepare`, send its `prompt`
through their own text transport, and pass the complete response to `answer`.
The returned text and calls can then be encoded in the provider's normal API
response. The module has no account, transport, model-selection, or persistence
logic. Existing native-tool providers retain their own implementations.

The shared module preserves system text and paired tool history, carries schemas
in the prompt, and validates the complete answer before exposing any calls.
It checks exact declared names, argument schemas, required/named/none tool choice,
and disabled parallel calls. JSON Schema resolution is offline; regex validation
uses the linear-time engine. Invalid output fails without repairs or partial tool
dispatch. Existing Responses conversion preserves custom and namespaced tool
identities. The gateway never executes client tools.

A live replay of a failing coding request exposed invalid JSON escaping inside
a long string argument. Tools with one declared string property now advertise
`raw_string_argument`. The reusable simulation protocol accepts a single-line
`{"tool_call":{"name":"catalog name","argument":"property name"}}` header,
followed by a newline and the literal string through the end of the message.
The parser preserves the string bytes, validates the exact tool/property and
original JSON Schema, and applies the same tool-choice controls. Other calls
and final text use the existing JSON envelope. It never repairs malformed JSON
or extracts calls from prose. Usage reports `tool_envelope: json_or_raw_string`;
invalid envelopes report the parse category and location without logging the
model's argument text.

The desktop host's `normalizeSendMessageTextContent` rewrites escaped newlines
and quotes outside code spans, including inside JSON strings. This caused both
invalid tool envelopes (502) and corruption of otherwise valid literal code.
The Bot adapter therefore requires an outer tilde code fence labeled
`llm-access` around every complete reply. Four or more tildes are allowed; the
marker must exceed any closing-fence line in the payload. The native host
preserves code-range bytes. The adapter removes only the exact outer frame and
one separator newline, then invokes the unchanged shared tool validator.
Missing, truncated, early-closing or extra-prose frames fail the request; the
adapter does not repair the payload or extract an inner call from prose.
Plain text receives the same protection. Usage records
`reply_framing: tilde_code_fence` in addition to the inner `tool_envelope`.

Grok Bot creates a new temporary agent for each request. It watches only that
agent's default session, confirms completion through live state or the status
API plus the durable transcript tail, and interrupts
and deletes the agent on completion, errors, timeouts, and client disconnects.
Creation with an ambiguous response is reconciled by its random agent UUID.
Cleanup failures are logged and are not reported as successful requests.
There is no retained gateway conversation; clients send complete history.
A process crash can prevent cleanup; logs identify the temporary agent UUID.

The live `SendGrokBotUserMessage.text` limit is 200,000 UTF-16 code units,
measured on the complete prepared prompt including instructions, tool schemas,
and serialized history. Boundary probes accepted 200,000 ASCII characters and
rejected 200,001. They accepted 100,001 Chinese characters (300,003 UTF-8 bytes)
but rejected 100,001 emoji (200,002 UTF-16 code units).

Prompts above that inline limit use the desktop protocol's
`UploadGrokBotAgentAttachmentChunk`, with the complete UTF-8 prompt and SHA-256
in one upload (within the desktop's 4 MiB chunk size). The adapter verifies the
complete byte acknowledgement and an attachment path belonging to its own
temporary agent before sending a short message with `attachmentPaths` and
`attachmentNames`. It neither truncates history nor splits one API request into
multiple agent turns. A live 260 KB attachment probe recovered independent
markers from its beginning, middle, and end; the attachment became unreadable
after deleting that temporary agent.

The transcript may contain progress messages while the agent reads its request
attachment. At turn completion, the last complete `send-message` is validated as
the final tool envelope; preceding messages are preserved as assistant text.
The adapter never searches prose for JSON or executes an earlier message as a
tool call. An invalid final message still fails the complete request.

The gateway's existing 1 MiB simulation limit remains a local supported-size
limit, including the final prepared prompt. Larger requests fail during request
preparation, before account acquisition, OAuth refresh, agent creation, or any
upstream call. Within a fallback graph this request error advances to the next
eligible provider/layer without retrying Bot accounts. Usage diagnostics record
`prompt_delivery`, `prompt_utf16_units`, `prompt_utf8_bytes`, and the inline
limit. Connect error details are retained rather than reduced to a generic
`HTTP 400: Error`.

This is an adapter over a server-managed agent, not constrained model decoding.
The prompt tells the upstream agent to avoid its computer, connectors, other
agents and native tools, with read-only access to the single request attachment
as the exception for large prompts. An empty MCP configuration is sent and native
interaction requests are rejected. These instructions do not create an upstream
security sandbox or revoke account-level permissions. The per-agent plugin
configuration RPC returned `not_found` for fresh Temporal agents in the probe,
so the adapter does not claim that RPC disables built-in tools.

Responses are buffered until the complete turn and tool batch validate, even
when the downstream uses SSE. The agent API has no model selector, sampling
controls, authoritative token usage, or hard output-token limit. `max_tokens`
is an answer-length instruction; usage provenance remains unknown. Explicit
reasoning controls on `grok-bot:default`, sampling/structured-output controls,
and non-text input are rejected.
Optional key reasoning defaults are applied only where the provider's catalog
supports reasoning control. Explicit client controls and forced key settings
still reach provider validation; only the automatic pool without a forced key
opts into best-effort reasoning. This does not relax sampling or
structured-output validation.
Model discovery identifies `tool_call_mode: simulated`, server model selection,
and unknown context size. Legacy Box renewal credentials remain optional admin
metadata and are not required for the agent API.

The design was informed by
[sub2api's Basispoints adapter at 9f24d1d](https://github.com/ranxi2001/sub2api/tree/9f24d1d18c39ef078fcb7afa5980ec405a059111/backend/internal/service/basispoints).
That adapter transports client calls through a native `run_officejs` envelope;
this implementation uses a text JSON envelope and does not copy its transport.
