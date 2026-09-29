# Kiro input-content preflight

The native `generateAssistantResponse` path now returns HTTP 413 before
generation when the converted conversation contains more than 1,000,000 text
characters. The response remains an Anthropic-compatible `invalid_request_error`
starting with `Prompt is too long`, and states the character count and limit.
It does not manufacture a token count from a character-length failure.

This check is independent of `kiro_compact_trigger_tokens`, request-validation
configuration, streaming mode and model token-window estimates. A compaction
summary request is also checked: exemption from the proactive token threshold
does not exempt a request from the native content limit.

The check runs after normalization, orphan removal, system-prompt placement and
legacy thinking-prefix insertion, before cache projection, credential refresh
for generation, retries or generation dispatch. Existing synchronous moderation
and account capability resolution still precede it.

Keys may opt into [local budget compaction](kiro-budget-compaction.md) before
this preflight. It shortens tool outputs and removes only eligible completed
tool exchanges, then applies the same hard check.

## What is counted

`llm-access-kiro::request_limits::input_content_chars` counts Unicode scalar
values in the final current and historical message text, tool-result text,
string values nested in historical tool inputs, and a separately transported
system prompt. It counts that system prompt once. It does not count UTF-8 bytes,
JSON escaping, image/document Base64, signatures or request identifiers.

The count is deliberately a **lower bound**. Tool-input JSON syntax, property
names and numeric values, tool definitions, reasoning blocks, attachments and
upstream-added framing are not assigned speculative contributions. Consequently
some requests at or below this boundary can still fail upstream. Existing
upstream length-error handling remains in place. A model's advertised token
window alone cannot predict this content-length rejection.

## Evidence collected on 2026-09-29

The production Usage query from 09:00 China time to the investigation snapshot
returned 87 HTTP 413 events: 72 Opus 5 and 15 Opus 5.5, all carrying
`CONTENT_LENGTH_EXCEEDS_THRESHOLD`. They took 1.483–9.916 seconds. One detail
was inspected for each of the ten distinct request-body sizes; every sampled
converted conversation exceeded 1,000,000 characters in message/tool-result
text alone. One contained a 1,931,217-character tool result despite the old
local estimate counting only about 29,000 input tokens. That estimator omits
tool content, so it is not used to enforce this character limit.

Controlled requests through the production public endpoint produced:

| Input | Result |
| --- | --- |
| 990,000 ASCII padding characters plus a short instruction | HTTP 200 and text delta |
| 1,010,000 ASCII padding characters plus a short instruction | HTTP 413 |
| Two 600,000-character user messages with an intervening assistant turn | HTTP 413 |
| 500,000 Chinese characters (over 1.5 MB serialized) | HTTP 200 and text delta |
| Tool result containing 1,000,001 ASCII characters | HTTP 413 |
| Historical tool-input string containing 1,000,001 ASCII characters | HTTP 413 |
| 600,000 tool-input characters plus 600,000 tool-result characters | HTTP 413 |
| Historical assistant text containing 1,000,001 ASCII characters | HTTP 413 |

Probes with 999,999 and 1,000,000 client text characters were also rejected;
gateway/upstream framing can consume additional space. These observations
establish a safe upper bound, **not an exact promise that every request below it
is accepted**. An additional oversized tool-description probe succeeded because
the existing converter caps each description at 10,000 characters; this is why
the preflight examines the converted request instead of the client JSON.

Successful production histories included request bodies over 2.3 MB, much of
which was image Base64. A blanket 1 MB HTTP-body ceiling would reject those valid
requests. Raw customer requests, credentials and generated Usage snapshots are
not included in this repository.

## Usage and regression coverage

Local rejection records `kiro_input_content_length_exceeded`, zero input/output
and billable tokens, and `kiro_input_content_preflight` diagnostics containing
the character lower bound, limit and `generation_dispatched: false`. It records
no generation retry, failover, missing upstream credit or upstream-header time.
Account health is unchanged.

Unit coverage checks cumulative content, nested tool parameters, Unicode,
escaping, media exclusion and system-prompt transport. Dispatch coverage checks
plain text, accumulated history, tool results, tool parameters and compaction
requests, with proactive compaction and optional validation disabled. Both
streaming and buffered requests return a JSON error before any generation call.
Multibyte text below the character limit is forwarded. Upstream-specific errors
below the known boundary retain their existing handling.

Offline replay through the compiled Rust function checked 20 saved production
requests: all 13 sampled 413 requests were rejected, and all seven successful
long conversations from the reported screenshot stayed below the limit. The
five synthetic dispatch rejection cases took 1–27 ms locally with no generation
calls; this is a local measurement, not a production latency claim. Full
workspace tests passed (3,385 passed, three pre-existing ignored tests).

## Claude Code automatic compaction

The response is HTTP 413 with `error.type: "invalid_request_error"`. The shared
`kiro_input_content_too_long_message` builder preserves `Prompt is too long`
and `context window`, matching the markers used by the existing token-limit
errors. Its message reports characters, not a fabricated token-overflow gap:

```text
Prompt is too long: input content length is at least 1000001 characters, exceeding the 1000000 character limit. Reduce the conversation to fit the context window before retrying.
```

The installed Claude Code 2.1.280 client recognizes the prefix through its
general error handler. Its status-specific 413 handler also checks
`context window`. The numeric `N tokens > M tokens` parser is optional; without
a token gap the client's compaction retry can discard whole earlier exchanges.
The existing proactive token-limit response retains its numeric format.

Actual Claude Code tests used an isolated local Anthropic-compatible server
and a fresh configuration, with no external model calls. After two completed
turns the server returned this 413 on the third turn. The client automatically
requested a summary, emitted `system/compact_boundary`, retried the original
turn and completed successfully. The earlier character-only wording also
completed this flow; adding the second marker aligns all prompt-too-long
responses rather than fixing a proven failure of that client version.
In a second scenario the first summary request also returned the same 413;
the client retried compaction, emitted the boundary and successfully continued.

This verifies error recognition and the client recovery flow. It does not
guarantee that every oversized request can be compressed: a single exchange,
an oversized fixed system prompt, or an upstream summary failure may still
require the caller to reduce content.
