# Antigravity 429 from Anthropic billing metadata

The October 6 production incident was a request-conversion error, not evidence
that the displayed account allowance had run out. In a fixed six-hour Usage
window, 951 Antigravity requests included 934 HTTP 429 responses, 11 successes,
and 6 downstream disconnects. The 429 bodies contained only Google's generic
`RESOURCE_EXHAUSTED`, with no `Retry-After` or quota violation details. Every
429 in that window was a large fallback request (1.77–4.24 MB); size was a
correlation, not the trigger.

## Controlled reproduction

A captured failing Messages request contained 1,250 history messages and 41
tools. Its Cloud Code conversion retained a Claude Code
`x-anthropic-billing-header` line inside `systemInstruction`. Both generation
endpoints rejected the original request. The same payload also failed through
the existing Singapore AWS and Japan proxy exits. No proxy policy was changed.

The following tests used the same account and existing proxy:

| Request | Result |
| --- | --- |
| Small prompt, streaming and buffered | 200 |
| Synthetic history with about 960,000 input tokens | 200 |
| Original request; remove tools, shorten history, or lower thinking replay to text | 429 |
| Original system parts joined into one string | 429 |
| Small prompt with only the 70-character billing metadata line as its system | 429 |
| Small prompt with each other original top-level system block | 200 |
| Original full request, remove only the billing metadata line | 200; 744,084 input tokens |

The final control preserved all history, tools, generation settings, and actual
instructions. This isolates the billing metadata as the reproducible trigger;
it does not imply that every Google 429 has this cause. Google's response did
not disclose why it rejected this line.

## Latest IDE source comparison

The official Linux IDE download was version **2.5.5**, product commit
`ecfbad74d93962fc8ca485d93ab9b4f3d4cb6cf8`, built August 13, 2026. Its archive
SHA-256 was
`0c5233b297d2b3aebb61af49f8944012c2953d361a5ebb16978490636917f831`.

`resources/app/out/main.js`, in `cloudCodeMainService`, sends IDE metadata to
`loadCodeAssist`, retains the returned project, and chooses the generation
service according to the subscription's GCP terms. It treats quota summaries
and optional AI credit balances separately. The extension's JS launches the
native language server with `--cloud_code_endpoint` and `--subclient_type ide`;
the JS is not itself the complete generation implementation. The inspected JS
does not compose Anthropic's client billing telemetry as system instructions.
The IDE main-process User-Agent must not be assumed to equal the language
server's generation User-Agent.

Official artifacts: [IDE download](https://www.antigravity.google/download?os=linux),
[IDE changelog](https://www.antigravity.google/docs/changelog?tab=ide),
[plans and limits](https://www.antigravity.google/docs/plans).

## Fix and visibility

Client instruction normalization is now owned by
`llm-access-core::client_instructions` and runs at JSON ingress, before session
identity, cache lookup, provider conversion, or fallback request capture. The
main API, the shared Cursor/Antigravity policy boundary, standalone protocol
HTTP parsing, token counting, and Codex WebSocket frame parsing call the same
implementation. Provider converters no longer contain separate billing-line
filters.

The normalizer covers Messages `system`, Responses `instructions`, and
system/developer messages in `messages` or Responses `input`, including text
blocks and supported WebSocket envelopes. It removes only recognized Claude
Code billing metadata lines. User/assistant content, reasoning, tool results,
tool arguments, schemas, and unrelated metadata are untouched. Remaining
instruction bytes, block metadata, and line endings are preserved. Retry and
fallback stages receive the already-normalized body; original client bytes are
retained only for the existing Usage audit policy. Oversized or broken bodies
keep the original endpoint validation and error-accounting behavior.

Usage records expose the provider-neutral
`client_instruction_normalization.stripped_client_billing_metadata_lines`.
A source gateway can report one removed line while its downstream provider
reports zero: the internal hop already received a clean request. The previous
provider-specific removal counter under `responses_adaptation.antigravity`
has been replaced by this ingress field. The converted system/contents counts
and effective output/thinking limits remain in `responses_adaptation`.
`transport_attempts` retains each generation endpoint's HTTP result, header
latency, quota-project-header presence, numeric Retry-After, and safe Google
error status/reasons. Validation URLs, tokens, project IDs, and raw prompt
content are excluded from these diagnostics. Existing heavy-body retention and
account/model fallback policies remain in force.

The first deployed diagnostics also exposed an independent source-alignment
defect: even successful requests first received `USER_PROJECT_DENIED` from
`x-goog-user-project`, then a generic 429 from the enterprise generation host,
then another quota-project rejection before succeeding on the consumer host.
Generation now follows the IDE's loaded `paidTier.usesGcpTos` selection directly:
`cloudcode-pa` for GCP terms and `daily-cloudcode-pa` otherwise. The returned
companion project remains in the JSON envelope; it is not sent as a
caller-owned quota-project header. Session lookup errors are preserved rather
than silently generating without the loaded session, and OAuth may still be
renewed once when a token expires during the request. Account/model failover
remains available on the appropriate endpoint.

Regression tests cover both Gemini and Claude conversion, both caller stream
modes, metadata-only and mixed instruction blocks, CRLF, idempotence, untouched
user/tool data, and redaction of endpoint error details.
