//! Native Kiro decision execution shared by policy adapters.
//!
//! The caller selects and admits an account and keeps its permit alive. This
//! client never routes recursively, applies a business policy, or persists a
//! new public request. Store `DecisionUsage` in the parent request before
//! awaiting `decide` so cancellation cannot discard a possibly billable
//! attempt.
use std::{borrow::Cow, time::Duration};

use futures_util::StreamExt;
use llm_access_core::store::{ProviderKiroRoute, ProviderRouteStore};
use llm_access_kiro::{
    token,
    wire::{Event, TokenUsage},
};
use serde::Serialize;
use serde_json::{json, Value};

use super::{kiro_dispatch::call_kiro_classifier_once, ProviderUsageMetadata};

pub(super) mod accounting;

pub(super) const MODEL: &str = "permission-classifier";
pub(super) const MAX_ATTEMPTS: usize = 3;
const CALL_TIMEOUT: Duration = Duration::from_secs(6);
const MAX_RESPONSE_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum DecisionError {
    Upstream,
    InvalidDecision,
    UnexpectedTool,
    Timeout,
    Truncated,
    Refused,
}

impl DecisionError {
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Truncated => "truncated",
            Self::Refused => "refused",
            Self::Upstream | Self::InvalidDecision | Self::UnexpectedTool => "error",
        }
    }
}

pub(super) trait DecisionPolicy {
    type Decision;
    fn instructions(&self) -> Cow<'_, str>;
    fn output_instruction(&self) -> &str;
    fn parse(&self, text: &str) -> Result<Self::Decision, DecisionError>;
    fn outcome(&self, decision: &Self::Decision) -> &'static str;
}

// Reuse every existing strict JSON review policy without duplicating its
// prompt, schema, or validation. Account admission remains the caller's job.
impl<P: super::structured_review::StructuredReviewPolicy> DecisionPolicy for P {
    type Decision = P::Decision;
    fn instructions(&self) -> Cow<'_, str> {
        Cow::Owned(super::structured_review::structured_instructions(self))
    }
    fn output_instruction(&self) -> &str {
        "Return only the required JSON object."
    }
    fn parse(&self, text: &str) -> Result<Self::Decision, DecisionError> {
        super::structured_review::parse_structured_decision(self, text)
            .map_err(|_| DecisionError::InvalidDecision)
    }
    fn outcome(&self, _: &Self::Decision) -> &'static str {
        "completed"
    }
}

#[derive(Debug, Default, Clone)]
pub(super) struct DecisionUsage {
    pub attempts: Vec<AttemptUsage>,
}
#[derive(Debug, Clone, Serialize)]
pub(super) struct AttemptUsage {
    pub attempt: usize,
    pub retry_after_ms: Option<u64>,
    pub model: &'static str,
    pub status_code: u16,
    pub latency_ms: u64,
    pub outcome: String,
    pub failure_kind: Option<DecisionError>,
    pub upstream_request_id: Option<String>,
    pub tokens: Option<TokenUsage>,
    pub credits: Option<f64>,
    pub token_source: &'static str,
    pub usage_complete: bool,
    pub upstream_called: Option<bool>,
}

/// Account-bound transport; request headers and physical activity attribution
/// are copied once, without copying any parent usage or routing diagnostics.
pub(super) struct DecisionClient<'a> {
    route: &'a ProviderKiroRoute,
    route_store: &'a dyn ProviderRouteStore,
    seed: ProviderUsageMetadata,
}

impl<'a> DecisionClient<'a> {
    pub(super) fn new(
        route: &'a ProviderKiroRoute,
        route_store: &'a dyn ProviderRouteStore,
        parent: &ProviderUsageMetadata,
    ) -> Self {
        let mut seed =
            ProviderUsageMetadata::synthetic_request("POST", "/generateAssistantResponse");
        seed.request_headers_json
            .clone_from(&parent.request_headers_json);
        seed.request_activity.clone_from(&parent.request_activity);
        seed.activity_key_id.clone_from(&parent.activity_key_id);
        Self {
            route,
            route_store,
            seed,
        }
    }

    pub(super) async fn decide<P: DecisionPolicy>(
        &self,
        policy: &P,
        input: &str,
        usage: &mut DecisionUsage,
    ) -> Result<P::Decision, DecisionError> {
        call(self, policy, input, usage).await
    }
}

struct Attempt<'a> {
    number: usize,
    invocation_id: &'a str,
    deadline: tokio::time::Instant,
}

// IDE PLs/dQ: three attempts for a new classifier conversation, all inside
// YLp's six-second stage deadline. Retry only transient pre-response failures;
// partial generation, refused/invalid decisions and auth errors are not
// replayed.
async fn call<P: DecisionPolicy>(
    client: &DecisionClient<'_>,
    policy: &P,
    input: &str,
    usage: &mut DecisionUsage,
) -> Result<P::Decision, DecisionError> {
    let deadline = tokio::time::Instant::now() + CALL_TIMEOUT;
    let invocation_id = uuid::Uuid::new_v4().to_string();
    for number in 1..=MAX_ATTEMPTS {
        let result = call_attempt(
            client,
            policy,
            input,
            Attempt {
                number,
                invocation_id: &invocation_id,
                deadline,
            },
            usage,
        )
        .await;
        let entry = usage.attempts.last().expect("attempt recorded");
        if number == MAX_ATTEMPTS
            || entry.failure_kind != Some(DecisionError::Upstream)
            || entry.upstream_called != Some(true)
            || !matches!(entry.status_code, 429 | 500 | 502 | 503 | 504)
        {
            return result;
        }
        let delay = entry
            .retry_after_ms
            .map(Duration::from_millis)
            .unwrap_or_else(|| {
                let base = if entry.status_code == 429 { 1000.0 } else { 250.0 };
                let ms =
                    base * 2.0f64.powi(number as i32 - 1) * (0.8 + rand::random::<f64>() * 0.4);
                Duration::from_millis(ms.round() as u64)
            });
        // Never shorten the upstream's requested delay to fit our deadline.
        if delay >= deadline.saturating_duration_since(tokio::time::Instant::now()) {
            return result;
        }
        tokio::time::sleep(delay).await;
    }
    unreachable!("bounded attempts return")
}

fn retry_after(headers: &reqwest::header::HeaderMap, body: &Value) -> Option<u64> {
    let number = |value: &str| {
        value
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|n| n.is_finite() && *n >= 0.0)
    };
    // KRS Kad: modeled milliseconds header precedes JSON field; Smithy
    // Retry-After seconds/date is the remaining source. Preserve the full hint.
    let modeled = match headers.get("x-amzn-kiro-ratelimit-retry-after") {
        Some(value) => value.to_str().ok().and_then(number),
        None => body["retryAfterMilliseconds"]
            .as_f64()
            .or_else(|| body["retryAfterMilliseconds"].as_str().and_then(number)),
    }
    .filter(|n| n.is_finite() && *n >= 0.0);
    if let Some(ms) = modeled {
        return Some(ms.ceil().min(u64::MAX as f64) as u64);
    }
    for name in ["retry-after", "x-amz-retry-after"] {
        let Some(value) = headers.get(name).and_then(|v| v.to_str().ok()) else {
            continue;
        };
        if let Some(seconds) = number(value) {
            return Some((seconds * 1000.0).ceil().min(u64::MAX as f64) as u64);
        }
        if let Ok(date) = httpdate::parse_http_date(value) {
            return Some(
                date.duration_since(std::time::SystemTime::now())
                    .unwrap_or_default()
                    .as_millis()
                    .min(u128::from(u64::MAX)) as u64,
            );
        }
    }
    None
}

async fn call_attempt<P: DecisionPolicy>(
    client: &DecisionClient<'_>,
    policy: &P,
    input: &str,
    attempt: Attempt<'_>,
    usage: &mut DecisionUsage,
) -> Result<P::Decision, DecisionError> {
    let instructions = policy.instructions();
    let output = policy.output_instruction();
    let conversation_id = attempt.invocation_id;
    let prompt = format!("{input}\n\n{output}");
    let mut body = json!({"conversationState":{
        "conversationId":conversation_id,"rootConversationId":conversation_id,
        "agentTaskType":"vibe","chatTriggerType":"MANUAL",
        "history":[{"userInputMessage":{"content":instructions,"modelId":MODEL,"origin":"AI_EDITOR"}},
                   {"assistantResponseMessage":{"content":"Understood."}}],
        "currentMessage":{"userInputMessage":{"content":prompt,"modelId":MODEL,"origin":"AI_EDITOR"}}
    }});
    if let Some(profile) = &client.route.profile_arn {
        body["profileArn"] = json!(profile);
    }
    // Same text counter used by count_all_tokens for the three actual messages.
    // This model has no calibrated cache coefficient; never invent cache hits.
    let estimated_input = token::count_tokens(&instructions)
        .saturating_add(token::count_tokens("Understood."))
        .saturating_add(token::count_tokens(&prompt));
    let bytes = serde_json::to_vec(&body).expect("JSON request");
    let mut call_meta = client.seed.clone();
    // Record an in-flight call before awaiting it. Cancellation retains unknown
    // usage instead of silently dropping a possibly billable request.
    let index = usage.attempts.len();
    usage.attempts.push(AttemptUsage {
        attempt: attempt.number,
        retry_after_ms: None,
        model: MODEL,
        status_code: 499,
        latency_ms: 0,
        outcome: "interrupted".into(),
        failure_kind: None,
        upstream_request_id: None,
        tokens: None,
        credits: None,
        token_source: "missing",
        usage_complete: false,
        upstream_called: None,
    });
    let started = std::time::Instant::now();
    let entry = &mut usage.attempts[index];
    let result = tokio::time::timeout_at(attempt.deadline, async {
        let response = call_kiro_classifier_once(
            client.route,
            client.route_store,
            &bytes,
            &mut call_meta,
            attempt.invocation_id,
            attempt.number,
        )
        .await
        .map_err(|failure| {
            entry.status_code = failure.status.as_u16();
            DecisionError::Upstream
        })?;
        entry.upstream_called = Some(true);
        entry.status_code = response.status().as_u16();
        entry.upstream_request_id = response
            .headers()
            .get("x-amzn-requestid")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        if !response.status().is_success() {
            let headers = response.headers().clone();
            // Error bodies can carry the modeled retry delay. Bound the read,
            // and never persist raw provider error bodies or request content.
            let mut chunks = response.bytes_stream();
            let mut bytes = Vec::new();
            while let Some(chunk) = chunks.next().await {
                let chunk = chunk.map_err(|_| DecisionError::Upstream)?;
                if bytes.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
                    break;
                }
                bytes.extend_from_slice(&chunk);
            }
            entry.retry_after_ms =
                retry_after(&headers, &serde_json::from_slice::<Value>(&bytes).unwrap_or_default());
            return Err(DecisionError::Upstream);
        }
        entry.token_source = "local_estimate";
        entry.tokens = Some(TokenUsage {
            uncached_input_tokens: estimated_input,
            ..TokenUsage::default()
        });
        let mut stream = response.bytes_stream();
        let mut decoder = llm_access_kiro::parser::decoder::EventStreamDecoder::new();
        let mut text = String::new();
        let mut count = 0usize;
        let mut terminal = false;
        let mut failure = None;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| DecisionError::Upstream)?;
            count = count.saturating_add(chunk.len());
            if count > MAX_RESPONSE_BYTES {
                return Err(DecisionError::Truncated);
            }
            decoder.feed(&chunk).map_err(|_| DecisionError::Upstream)?;
            for frame in decoder.decode_iter() {
                match Event::from_frame(frame.map_err(|_| DecisionError::Upstream)?)
                    .map_err(|_| DecisionError::Upstream)?
                {
                    Event::AssistantResponse(response) => {
                        text.push_str(&response.content);
                        if entry.token_source == "local_estimate" && !text.is_empty() {
                            entry.tokens.as_mut().expect("local estimate").output_tokens =
                                token::estimate_output_tokens(&[
                                    json!({"type":"text", "text":text}),
                                ]) as u64;
                        }
                    },
                    Event::Metadata(metadata) => {
                        if let Some(mut tokens) =
                            metadata.token_usage.filter(|usage| usage.observed())
                        {
                            if tokens.uncached_input_tokens == 0
                                && tokens.cache_read_input_tokens == 0
                                && tokens.cache_write_input_tokens == 0
                            {
                                tokens.uncached_input_tokens = tokens.total_input_tokens();
                            }
                            entry.token_source = "upstream";
                            entry.tokens = Some(tokens);
                        }
                        terminal |= metadata.stop_reason.is_some();
                        if metadata
                            .stop_details
                            .as_ref()
                            .and_then(|details| details.refusal.as_ref())
                            .is_some()
                        {
                            failure = Some(DecisionError::Refused);
                        }
                        if metadata
                            .stop_reason
                            .as_deref()
                            .is_some_and(|reason| !matches!(reason, "END_TURN" | "end_turn"))
                        {
                            failure.get_or_insert(DecisionError::Truncated);
                        }
                    },
                    Event::Metering(metering) => {
                        entry.credits = metering
                            .credit_usage()
                            .filter(|value| value.is_finite() && *value >= 0.0);
                        terminal = true;
                    },
                    Event::RuntimeError {
                        ..
                    }
                    | Event::Exception {
                        ..
                    }
                    | Event::Error {
                        ..
                    } => {
                        failure = Some(DecisionError::Upstream);
                    },
                    Event::ToolUse(_) | Event::ToolResult(_) => {
                        failure = Some(DecisionError::UnexpectedTool);
                    },
                    _ => {},
                }
            }
        }
        entry.usage_complete = terminal && decoder.pending_bytes() == 0;
        if let Some(reason) = failure {
            return Err(reason);
        }
        if !entry.usage_complete {
            return Err(DecisionError::Truncated);
        }
        policy.parse(&text)
    })
    .await
    .unwrap_or(Err(DecisionError::Timeout));
    let sent = call_meta.upstream_request.method.is_some();
    entry.upstream_called = Some(sent);
    if !sent {
        entry.tokens = Some(TokenUsage::default());
        entry.credits = Some(0.0);
        entry.token_source = "not_sent";
        entry.usage_complete = true;
    }
    entry.latency_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
    entry.failure_kind = result.as_ref().err().copied();
    if entry.status_code == 499 && entry.failure_kind == Some(DecisionError::Timeout) {
        entry.status_code = 504;
    }
    entry.outcome = match &result {
        Ok(decision) => policy.outcome(decision),
        Err(error) => error.reason(),
    }
    .to_owned();
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_hints_preserve_modeled_precedence_and_units() {
        let body = json!({"retryAfterMilliseconds": 750});
        let mut headers = reqwest::header::HeaderMap::new();
        assert_eq!(retry_after(&headers, &body), Some(750));
        headers.insert("retry-after", "2".parse().expect("valid test fixture"));
        assert_eq!(retry_after(&headers, &Value::Null), Some(2000));
        headers.insert(
            "x-amzn-kiro-ratelimit-retry-after",
            "25.2".parse().expect("valid test fixture"),
        );
        assert_eq!(retry_after(&headers, &body), Some(26));
        headers.insert(
            "x-amzn-kiro-ratelimit-retry-after",
            "invalid".parse().expect("valid test fixture"),
        );
        assert_eq!(retry_after(&headers, &body), Some(2000));
        headers.insert(
            "retry-after",
            "Thu, 01 Jan 1970 00:00:00 GMT"
                .parse()
                .expect("valid test fixture"),
        );
        assert_eq!(retry_after(&headers, &body), Some(0));
        headers.insert(
            "x-amzn-kiro-ratelimit-retry-after",
            "1e99".parse().expect("valid test fixture"),
        );
        assert_eq!(retry_after(&headers, &body), Some(u64::MAX));
    }
}
