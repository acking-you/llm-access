# Native Kiro budget compaction

`kiro_context_compaction_enabled` is an opt-in Kiro Key setting, defaulting to
`false` for new and existing keys. The React console exposes it in Create Key
and the Key editor. The Kiro key create/PATCH APIs accept the same boolean.
No existing key is enabled by the migration.

Enabled keys compact the final native generation request locally, without
requesting a model summary. This applies to streaming and buffered generation,
including preparation of a policy fallback model. Each account/model attempt
starts from the original converted conversation and uses its own budget.
Direct Anthropic upstream pools and search-only MCP calls do not use this path.
Existing moderation and Thinking Guard behavior is independent of this setting.

## Automatic Sol limit

Every attempt resolved to `gpt-5.6-sol` or `gpt-5-6-sol` has a ceiling of
272,000 estimated input tokens, including aliases, fallback, summary requests
and hosted-search continuations. The per-key switch cannot raise this limit.
A lower model, route or native character budget still applies. An estimate of
exactly 272,000 fits if the other limits allow it.

The estimate combines embedded o200k_base text tokenization with image
patch estimates and separate PDF reservations. Repeated blocks of at least 1 KiB share a bounded cache of
8,192 SHA-256 digests and counts. Provider billing can differ from the estimate.
The gate has no remote tokenizer or summarizer dependency.

An ordinary PDF with a visible page tree and matching leaf count reserves
the larger of 4,096 tokens per page or one token per two decoded bytes.
This conservative local estimate excludes the Base64 transport text and
retains the attachment and metadata on the wire. No streams are inflated.
Opaque or inconsistent page trees, encrypted files and encoded inputs over
8 MiB retain the wire estimate. Usage reports the measured PDF count, pages,
bytes and token reserve separately before and after any compaction.

An oversized Sol request first drops a prefix of complete historical turns.
The cut is aligned to 32,000-token increments where possible to keep the
retained prefix stable across small appends. A smaller sufficient cut protects
a recent large exchange. The cut cannot cross an open or protected tool call.
Duplicate or unmatched results abort the cut. If tokens still exceed the
budget, Sol omits whole signed or redacted reasoning blocks on older tool
turns, oldest first. All calls in the phase must have results in the next
historical user turn. Protected tools, unfinished phases, and the phase
answered by the current message are ineligible. This step keeps prose,
tool arguments, results and media, and remeasures the actual projection.
Usage records the block count and token delta without the signatures.
If additional reductions are needed, the tool stages below operate on
the retained history. The canonical
changes are local to this attempt for both Responses and Generate.
Usage records the threshold, estimator, removal target and number of omitted
messages in `sol_short_context`. Original messages are never copied into this
report.

## Budgets and transformations

The input token budget is the account model catalog's input window minus its
output allowance and a safety reserve of `min(window / 20, 8192)`. Native Kiro
currently does not forward Anthropic `max_tokens`, so a small caller limit
must not override a larger catalog output allowance. If the catalog has no
limit, the existing model window and caller output limit supply the fallback.
The local Opus 5.5 window is 1,000,000 tokens.

A nonzero `kiro_compact_trigger_tokens` additionally caps the input budget at
`trigger - 1`. Client summary requests retain their exemption from that
proactive threshold, but must still fit the model and native character budgets.
Setting the global trigger to zero does not disable an enabled key's model or
character budget. With the switch off, other models retain their previous 413 behavior.

The token estimate covers the final serialized messages, schemas, nested tool
arguments/results and separately transported system prompt. Claude image
attachments use their decoded dimensions and the documented
28-by-28 visual patch count after the model's aspect-preserving edge/token
resize (standard tier: 1568 px / 1568 tokens; Claude 4.7 and newer: 2576 px /
4784 tokens). Base64 transport strings are excluded from text estimation.
Headers are read once per compaction and costs are reused across stages;
image bytes are never changed. Current, historical, and converted tool-result
images all use the selected model's limits. Invalid image headers produce an
explicit validation error before compaction. Other native model families and
document attachments retain their existing conservative estimates.

This estimate is not the model's exact text tokenizer; upstream framing or
tokenization can still reject an estimated fit. Image counting follows
[Claude's vision rules](https://platform.claude.com/docs/en/build-with-claude/vision-coordinates).
The separate native text
limit remains 1,000,000 Unicode scalar values, using the existing lower-bound
counter in [the preflight design](kiro-input-content-limit.md).

Only over-budget requests are changed, with these stages stopping once both
budgets fit:

1. Shorten old tool-result text to head/tail excerpts, first 4096 characters per
   text block, then 512 if necessary, visiting oldest results first.
2. Apply the same stages to the current tool results if older outputs were
   insufficient. Keep their calls, IDs and result status.
3. Remove uniquely matched, completed historical tool call/result pairs,
   oldest first. Never remove a call completed by the current message. Empty
   message bodies receive an explicit omission notice; message order remains.

Within the retained turns, system instructions, prose, tool definitions, media,
pending calls and current call arguments are preserved. Built-in user-answer,
plan and skill tools (`AskUserQuestion`, `request_user_input`, `EnterPlanMode`,
`ExitPlanMode`, `update_plan`, `skill`, `activate_skill`, case-insensitive) are
protected from both output shortening and exchange removal. Shortening inserts
an explicit omission marker; it does not claim that omitted text is retrievable.

This is lossy context reduction. It only affects the forwarded request, does
not rewrite the client's transcript, and may reduce prefix cache reuse.
If protected content cannot fit, generation is not sent. The response remains
HTTP 413, `invalid_request_error`, with `Prompt is too long` and `context window`
markers so clients can attempt their own summary compaction. Upstream length
error normalization is unchanged.

## Usage visibility

Usage `routing_diagnostics_json.kiro_context_compaction` records the last
attempt's versioned report: outcome, trigger, budgets, model/window source,
output/safety reserves, original/final token and character estimates, separate
`estimated_image_tokens`, processing time and ordered transformations. Each transformation includes output and pair
counts. `summary_model_calls` is always zero for this algorithm. Up to 32 reports
are retained in `kiro_context_compaction_attempts` for retries/model fallback.
Reports contain no original tool text or arguments.

The Usage list marks compacted and cannot-fit requests. The request detail
shows before/after budget bars and a stage table. A cannot-fit native preflight
records `kiro_context_compaction_cannot_fit` and zero generation billing. If a
policy fallback cannot fit after a prior generation, that prior attempt remains
accounted for; it is not a zero-call request.

Regression tests cover opt-in persistence and cache invalidation, old-schema
migration, Unicode, protected user answers, tool pairing, oversized nested
arguments, streaming/buffered dispatch, zero summary generations and explicit
413 recovery markers. Production payload replay is performed locally; private
payloads and credentials are never committed.

Offline replay on 2026-09-29 checked all 13 saved native 413 requests. All fit
both budgets after compaction, with protected non-tool fields unchanged. Twelve
needed output shortening only; one also omitted 72 completed historical tool
exchanges. The local debug replay took 94–475 ms per request; this is not a
production latency measurement. Public endpoint verification is performed
separately during release with a temporary, non-public key.

Offline image-budget replay accepts a Messages request or saved Usage JSON,
prints only counts/timing and whether the forwarded payload stayed unchanged:

```bash
cargo run -p llm-access-kiro --release --locked --jobs 4 \
  --example budget_compaction_replay -- /tmp/request.json
```

The two 1672-by-941 PNGs in the 2026-10-25 incident contribute 4080 visual tokens,
instead of 811151 tokens from counting their Base64 as text. Offline replay of
the original converted request changed the total estimate from 824014 to 16943
and verified that the complete forwarded payload was unchanged. Regression
coverage also checks encoding-size invariance, both resolution tiers, historical media
through tool-exchange removal, invalid images, real text overflow, and streaming
and buffered dispatch. Private request payloads are never committed.
