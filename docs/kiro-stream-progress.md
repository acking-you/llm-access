# Kiro thinking visibility and stream latency

## Responses snapshots and tools

The Responses decoder streams text immediately and retains a byte count
and digest per message part. Later snapshots can supply only a missing
suffix. A conflicting prefix or a late insertion before emitted text stops
delivery. Item IDs, output positions and public call IDs must agree.
Tool generation advances upstream progress without exposing actionable
arguments. A successful terminal response releases the batch after every
argument object passes validation, including nested duplicate-key checks.
Partial, refused and contradictory batches cannot start client tools.

The decoder bounds a line to 4 MiB, accumulated function arguments to
8 MiB and output items and text parts to 4,096 each. After a conflict in an
active stream it reads up to 8 MiB more for a terminal receipt within the
existing timeouts. A billed failure retains its token and credit observations.
Duplicate terminal events do not add a second receipt.

An administrative model probe reads at most 1 MiB of response data in
30 seconds. It requires text and rejects explicit model mismatches, errors,
refusals and truncated replies. A successful reply without a reported
model ID is labeled as such. A probe never grants a model entitlement.

In Usage, each Kiro send retains its requested wire model. Optional
`protocol_attempts[].model_receipt` compares it with explicit Generate
`modelId` or Responses `response.model` observations. An exact match uses
only a status. Known aliases and differences include a bounded model ID.
An automatic selection is a resolution, and contradictory IDs or opaque
values carry only a warning. Missing and older receipts remain unknown.
The receipt is diagnostic only. It cannot affect health, pricing, retry
decisions, the client-visible model or the system template.

## Thinking visibility

The native Kiro adapter defaults to exposing thinking summaries when the
request enables thinking (`adaptive` or `enabled`) and omits `thinking.display`.
This is a gateway presentation policy. It does not change the selected model,
effort, thinking budget, or conversation history. Explicit `display: "omitted"`
still suppresses summaries; disabled thinking remains disabled.

The September 29 Opus 5.5 investigation found successful long-context turns
where a `message_start` arrived within seconds, but reasoning was hidden for
several minutes before text or a tool appeared. Forwarding the native reasoning
deltas provides visible progress during that interval. It does not reduce the
model's computation time. Upstream reasoning signatures are preserved as before.

JSON-format requests still return JSON text after the thinking block. The
internal tool used to enforce the JSON schema is not exposed as a client tool
call merely because thinking is visible.

## Usage accounting

Native reasoning text contributes to locally estimated output tokens regardless
of whether it is displayed. Final upstream `metadataEvent.tokenUsage` totals
remain authoritative when supplied. Structured-output finalization retains
reasoning already counted, and incomplete streams retain observed reasoning.

Kiro does not supply an authoritative reasoning-token breakdown. Responses no
longer fabricate `output_tokens_details.thinking_tokens: 0`.
`kiro_runtime_response.estimated_native_reasoning_tokens` in routing diagnostics
is explicitly a local estimate of native reasoning text; it is not a second
billable quantity or an estimate of redacted/undelivered reasoning.

## Reading stream progress

`first_sse_write_ms` measures the first SSE event, which may be only
`message_start`. It must not be labeled time to first text. SSE comment
heartbeats keep the connection open without counting as model content.

New streaming Usage records include `kiro_stream_progress.upstream` and
`.downstream` in `routing_diagnostics_json`:

- `first_content_ms`, `first_thinking_ms`, `first_text_ms`, `first_tool_ms`, and
  `first_tool_input_ms`: elapsed time from request handling to the first
  corresponding content. A tool announcement is distinct from its parameters.
- `last_content_ms` and `last_content_kind`: the latest observed content.
- `max_content_gap_ms` and `max_content_gap_after`: the longest interval between
  content events and the kind preceding that interval.
- `trailing_wait_ms`: time between the last content and completion, failure, or
  downstream disconnection. Null means no content was observed.

Downstream framing, signatures, empty blocks and whitespace-only deltas do not
establish visible content. The upstream side describes native events, so inline
thinking embedded in an assistant-text event is classified as upstream text.
Buffered/non-streaming responses and historical Usage records do not invent
these streaming measurements. Counters stay in memory while streaming and are
serialized only when Usage is recorded, including disconnection paths.
These are gateway observation times, not upstream generation timestamps;
downstream backpressure and local scheduling can also lengthen content gaps.

The console separates `stream_stalled` warnings from actual timeouts and
retries. A warning with action `waiting` keeps the connection open and can be
followed by a successful response. The idle watchdog measures time since the
last complete upstream EventStream event, not time since a downstream heartbeat.

## Remaining upstream constraint

Some long Write calls announce a tool, then pause while Kiro buffers a large
parameter before releasing it. The adapter forwards available parameter deltas
immediately. The inspected Kiro IDE 1.1.70 native tool schema does not advertise
Anthropic's `eager_input_streaming` control; no unsupported field is injected.
Content timing distinguishes this interval from hidden reasoning, but cannot
eliminate upstream buffering. Explicit high/max effort is not silently reduced.

## Live-upstream validation (2026-09-29)

An isolated local candidate used the real Kiro upstream through the account's
existing AWS proxy. Production configuration and the public API binary were not
changed. Claude Code sent bare adaptive thinking without a display override.

| Scenario | First thinking | Completion |
| --- | --- | --- |
| Claude Code creates a dashboard with Write | 10.9 s | 64.4 s, tool result accepted |
| Same conversation updates the dashboard | 5.1 s | 55.2 s, tool result accepted |
| Replay of a 599-message request with max effort | 19.0 s | 254.2 s, `tool_use` then `message_stop` |

The long replay emitted 2,352 thinking deltas and its local Usage record marked
the stream cleanly completed with no downstream disconnect. The Write calls
still showed 44–46 s gaps between parameter fragments, confirming the upstream
constraint. These runs verify visible progress and completion, not a controlled
benchmark of model compute speed. Customer payloads, credentials and raw traces
are not included in this repository.
The final candidate also completed a real structured JSON request in 6.7 s,
returning valid JSON with `end_turn` and no exposed schema-tool call.
