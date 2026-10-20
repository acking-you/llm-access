# Claude Code auto-mode local usage

Locally answered Claude Code auto-mode classifier requests return estimated
input and output tokens in both buffered Anthropic responses and SSE streams.
Their persisted Usage records retain the same cached/uncached input and output
totals. In SSE, `message_start` reports zero output tokens and `message_delta`
reports the final cumulative output count.

Input counting calls the same local function as `/v1/messages/count_tokens`,
including client-instruction normalization, the managed model's system prompt
and its configured token offset. Output counting estimates the returned text.
This does not replace the existing estimator with a model tokenizer or change
its handling of tool content.

The resolved Key route supplies the effective cache policy. With cache
estimation enabled, the existing minimum cache-hit policy splits the input;
the Anthropic cache-creation ratio then splits the uncached portion in the
response, as it does for ordinary Kiro responses. Disabling cache estimation
keeps cache-read tokens at zero. Both formula and prefix-tree modes use these
policy rules for local requests: there is no provider-credit measurement or
account/model prefix-cache evidence to infer additional cache hits from.

These estimates do not incur upstream credits or billable tokens. No account
is attributed and the upstream prefix-cache/anchor simulator is not warmed.
Diagnostics retain `special_request_type=claude_code_auto_mode` and
`claude_code_auto_mode.usage_source=local_token_estimate`, the estimated input
and output counts, the cache-estimation switch, and
`cache_hit_source=key_policy`. They do not claim `metadataEvent.tokenUsage`.
