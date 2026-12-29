//! Retry classification and provider-facing HTTP errors.

use std::time::Duration;

use axum::{
    body::{Body, Bytes},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use llm_access_core::store::ProviderKiroRoute;
use llm_access_kiro::{
    anthropic::converter::get_context_window_size, parser::decoder::EventStreamDecoder,
    request_limits::MAX_INPUT_CONTENT_CHARS, wire::Event,
};
use rand::Rng;
use serde_json::{json, Value};

const KIRO_MAX_RATE_LIMIT_COOLDOWN: Duration = Duration::from_secs(15 * 60);
const KIRO_RETRY_AFTER_HINT_MAX_DELAY: Duration = Duration::from_secs(5 * 60);
const SAME_ACCOUNT_RETRY_MAX_DELAY: Duration = KIRO_RETRY_AFTER_HINT_MAX_DELAY;
const KIRO_RETRY_AFTER_MILLISECONDS_HEADER: &str = "x-amzn-kiro-ratelimit-retry-after";
const AWS_RETRY_AFTER_MILLISECONDS_HEADER: &str = "x-amz-retry-after";
const TRANSPORT_RETRY_MIN_DELAY_MS: u64 = 200;
const TRANSPORT_RETRY_MAX_DELAY_MS: u64 = 2_000;
const EMPTY_STREAM_RETRY_MIN_DELAY_MS: u64 = 100;
const EMPTY_STREAM_RETRY_MAX_DELAY_MS: u64 = 1_000;
const AUTH_REFRESH_RETRY_MIN_DELAY_MS: u64 = 200;
const AUTH_REFRESH_RETRY_MAX_DELAY_MS: u64 = 2_000;
const RETRYABLE_STATUS_MIN_DELAY_MS: u64 = 500;
const RETRYABLE_STATUS_MAX_DELAY_MS: u64 = 3_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SameAccountRetryReason {
    Transport,
    UpstreamHeadersTimeout,
    AuthRefresh,
    RetryableStatus,
    RateLimited,
    EmptyStream,
    TruncatedResponse,
    StreamError,
    StreamTokenIdleTimeout,
    InvalidThinkingSignature,
    PolicyModelFallback,
}

impl SameAccountRetryReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Transport => "transport",
            Self::UpstreamHeadersTimeout => "upstream_headers_timeout",
            Self::AuthRefresh => "auth_refresh",
            Self::RetryableStatus => "retryable_status",
            Self::RateLimited => "rate_limited",
            Self::EmptyStream => "empty_stream",
            Self::TruncatedResponse => "truncated_response",
            Self::StreamError => "stream_error",
            Self::StreamTokenIdleTimeout => "stream_token_idle_timeout",
            Self::InvalidThinkingSignature => "invalid_thinking_signature",
            Self::PolicyModelFallback => "policy_model_fallback",
        }
    }
}

pub fn proxy_cooldown_key_for_route(route: &ProviderKiroRoute) -> Option<String> {
    route
        .proxy
        .as_ref()
        .map(|proxy| format!("url:{}", proxy.proxy_url))
}
pub fn daily_request_limit_cooldown(body: &str) -> Option<Duration> {
    if body.contains("5-minute credit limit exceeded") {
        return Some(Duration::from_secs(5 * 60));
    }
    if kiro_error_reason(body).as_deref() == Some("DAILY_REQUEST_COUNT") {
        return Some(Duration::from_secs(5 * 60));
    }
    None
}
pub fn kiro_rate_limit_cooldown(
    headers: &HeaderMap,
    body: &str,
    default_seconds: u64,
) -> Option<Duration> {
    kiro_retry_after_hint_duration(headers, body)
        .map(|duration| duration.min(KIRO_MAX_RATE_LIMIT_COOLDOWN))
        .or_else(|| daily_request_limit_cooldown(body))
        .or(Some(Duration::from_secs(default_seconds)))
}

/// Resolves the Kiro Runtime retry hint. The modeled Kiro header and response
/// field are milliseconds; standard HTTP `Retry-After` remains seconds. Kiro's
/// current Node client clamps either source to five minutes.
pub fn kiro_retry_after_hint_duration(headers: &HeaderMap, body: &str) -> Option<Duration> {
    kiro_retry_after_unclamped_duration(headers, body)
        .map(|duration| duration.min(KIRO_RETRY_AFTER_HINT_MAX_DELAY))
}

/// Retain the provider's full hint when deciding whether a same-account retry
/// can wait for it; never retry sooner just because a cooldown is capped.
pub(super) fn kiro_retry_after_unclamped_duration(
    headers: &HeaderMap,
    body: &str,
) -> Option<Duration> {
    let modeled_milliseconds = headers
        .get(KIRO_RETRY_AFTER_MILLISECONDS_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
        .or_else(|| {
            serde_json::from_str::<serde_json::Value>(body)
                .ok()?
                .get("retryAfterMilliseconds")?
                .as_u64()
        });
    modeled_milliseconds
        .map(Duration::from_millis)
        .or_else(|| retry_after_header_duration(headers))
}
pub fn retry_after_header_duration(headers: &HeaderMap) -> Option<Duration> {
    if let Some(value) = headers
        .get(header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
    {
        let value = value.trim();
        if let Ok(seconds) = value.parse::<u64>() {
            return Some(Duration::from_secs(seconds));
        }
        let retry_at = httpdate::parse_http_date(value).ok()?;
        return Some(
            retry_at
                .duration_since(std::time::SystemTime::now())
                .unwrap_or_default(),
        );
    }
    headers
        .get(AWS_RETRY_AFTER_MILLISECONDS_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(Duration::from_millis)
}
pub fn randomized_same_account_retry_delay(reason: SameAccountRetryReason) -> Duration {
    let (min_ms, max_ms) = match reason {
        SameAccountRetryReason::Transport | SameAccountRetryReason::UpstreamHeadersTimeout => {
            (TRANSPORT_RETRY_MIN_DELAY_MS, TRANSPORT_RETRY_MAX_DELAY_MS)
        },
        SameAccountRetryReason::AuthRefresh => {
            (AUTH_REFRESH_RETRY_MIN_DELAY_MS, AUTH_REFRESH_RETRY_MAX_DELAY_MS)
        },
        SameAccountRetryReason::RetryableStatus | SameAccountRetryReason::RateLimited => {
            (RETRYABLE_STATUS_MIN_DELAY_MS, RETRYABLE_STATUS_MAX_DELAY_MS)
        },
        SameAccountRetryReason::EmptyStream => {
            (EMPTY_STREAM_RETRY_MIN_DELAY_MS, EMPTY_STREAM_RETRY_MAX_DELAY_MS)
        },
        SameAccountRetryReason::PolicyModelFallback => (0, 0),
        SameAccountRetryReason::TruncatedResponse
        | SameAccountRetryReason::InvalidThinkingSignature => {
            (EMPTY_STREAM_RETRY_MIN_DELAY_MS, EMPTY_STREAM_RETRY_MAX_DELAY_MS)
        },
        SameAccountRetryReason::StreamError | SameAccountRetryReason::StreamTokenIdleTimeout => {
            (400, 600)
        },
    };
    Duration::from_millis(rand::rng().random_range(min_ms..=max_ms))
}

pub fn same_account_retry_delay(
    reason: SameAccountRetryReason,
    retry_after: Option<Duration>,
) -> Option<Duration> {
    match retry_after {
        Some(retry_after) if retry_after > SAME_ACCOUNT_RETRY_MAX_DELAY => None,
        Some(retry_after) => Some(retry_after),
        None => Some(randomized_same_account_retry_delay(reason)),
    }
}
pub fn transient_invalid_model_cooldown(body: &str) -> Option<Duration> {
    if !body.contains("Invalid model") {
        return None;
    }
    if kiro_error_reason(body).as_deref() == Some("INVALID_MODEL_ID") {
        return Some(super::kiro_capabilities::MODEL_COOLDOWN);
    }
    None
}
fn kiro_error_reason(body: &str) -> Option<String> {
    let value = serde_json::from_str::<serde_json::Value>(body).ok()?;
    value
        .get("reason")
        .and_then(|item| item.as_str())
        .or_else(|| {
            value
                .pointer("/error/reason")
                .and_then(|item| item.as_str())
        })
        .map(str::to_string)
}
pub fn anthropic_json_error_body(error_type: &str, message: &str) -> String {
    anthropic_json_error_body_with_code(error_type, message, None)
}
pub fn anthropic_json_error_body_with_code(
    error_type: &str,
    message: &str,
    code: Option<&str>,
) -> String {
    match code {
        Some(code) => serde_json::json!({
            "error": {
                "type": error_type,
                "message": message,
                "code": code,
            }
        }),
        None => serde_json::json!({
            "error": {
                "type": error_type,
                "message": message,
            }
        }),
    }
    .to_string()
}
pub fn anthropic_json_error(status: StatusCode, error_type: &str, message: &str) -> Response {
    anthropic_json_error_with_code(status, error_type, message, None)
}
pub fn anthropic_json_error_with_code(
    status: StatusCode,
    error_type: &str,
    message: &str,
    code: Option<&str>,
) -> Response {
    let body = anthropic_json_error_body_with_code(error_type, message, code);
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .unwrap_or_else(|_| {
            (StatusCode::INTERNAL_SERVER_ERROR, "failed to build error").into_response()
        })
}
pub fn openai_error_type_for_status(status: StatusCode) -> &'static str {
    if status.is_client_error() {
        "invalid_request_error"
    } else {
        "api_error"
    }
}
fn openai_json_error_body_with_code(
    status: StatusCode,
    message: &str,
    code: Option<&str>,
) -> String {
    json!({
        "error": {
            "message": message,
            "type": openai_error_type_for_status(status),
            "param": Value::Null,
            "code": code.map_or(Value::Null, Value::from),
        }
    })
    .to_string()
}
pub(crate) fn openai_json_error_with_code(
    status: StatusCode,
    message: &str,
    code: Option<&str>,
) -> Response {
    let body = openai_json_error_body_with_code(status, message, code);
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .unwrap_or_else(|_| {
            (StatusCode::INTERNAL_SERVER_ERROR, "failed to build error").into_response()
        })
}

pub fn openai_surface_error_response(
    endpoint: &str,
    status: StatusCode,
    message: &str,
) -> Response {
    let _ = endpoint;
    openai_json_error_with_code(status, message, None)
}
/// Legacy 503 mapper. The API replica is always attached and lazy-filled.
pub fn dispatch_cache_not_ready_response(path: &str) -> Response {
    const MESSAGE: &str = "dispatch cache is not ready";
    const CODE: &str = llm_access_store::postgres::DISPATCH_CACHE_NOT_READY;
    if path == "/v1/messages"
        || path.starts_with("/v1/messages?")
        || path.contains("/kiro-gateway/")
        || path == "/v1/models"
        || path.starts_with("/v1/models?")
    {
        anthropic_json_error_with_code(
            StatusCode::SERVICE_UNAVAILABLE,
            "api_error",
            MESSAGE,
            Some(CODE),
        )
    } else {
        openai_json_error_with_code(StatusCode::SERVICE_UNAVAILABLE, MESSAGE, Some(CODE))
    }
}

pub fn extract_error_message_from_json_value(value: &Value) -> Option<String> {
    if let Some(message) = value.get("error").and_then(Value::as_str) {
        return Some(message.to_string());
    }
    if let Some(error) = value.get("error").and_then(Value::as_object) {
        if let Some(message) = error.get("message").and_then(Value::as_str) {
            return Some(message.to_string());
        }
    }
    if let Some(message) = value
        .pointer("/response/error/message")
        .and_then(Value::as_str)
        .map(ToString::to_string)
    {
        return Some(message);
    }
    value
        .get("message")
        .and_then(Value::as_str)
        .map(ToString::to_string)
}
pub fn summarize_error_bytes(bytes: &Bytes) -> String {
    if let Ok(value) = serde_json::from_slice::<Value>(bytes.as_ref()) {
        if let Some(message) = extract_error_message_from_json_value(&value)
            .map(|message| message.trim().to_string())
            .filter(|message| !message.is_empty())
        {
            return message;
        }
    }
    let body = String::from_utf8_lossy(bytes.as_ref()).trim().to_string();
    if body.is_empty() {
        "Unknown upstream error".to_string()
    } else {
        body
    }
}
/// Formats the `Prompt is too long` message against an explicit limit. The
/// actual count is forced strictly above the limit so the client's `N > M`
/// overflow parser always fires.
fn kiro_too_long_message_with_limit(request_input_tokens: i32, limit_tokens: i32) -> String {
    let limit_tokens = limit_tokens.max(1);
    let actual_tokens = request_input_tokens.max(limit_tokens.saturating_add(1));
    format!(
        "Prompt is too long: {actual_tokens} tokens > {limit_tokens} tokens for the model context \
         window."
    )
}
pub fn kiro_prompt_too_long_message(model: &str, request_input_tokens: i32) -> String {
    kiro_too_long_message_with_limit(request_input_tokens, get_context_window_size(model))
}
/// Keep the same compaction markers as token-window errors. Claude Code's
/// general recognizer accepts `Prompt is too long`; its status-specific 413
/// adapter also recognizes `context window`.
/// A character limit is not a token limit, so do not fabricate a token gap.
pub fn kiro_input_content_too_long_message(input_content_chars: usize) -> String {
    format!(
        "Prompt is too long: input content length is at least {input_content_chars} characters, \
         exceeding the {MAX_INPUT_CONTENT_CHARS} character limit. Reduce the conversation to fit \
         the context window before retrying."
    )
}
/// The proactive-compaction `Prompt is too long` message for the configured
/// `trigger`. Exposed so the dispatch gate can record the same text into the
/// usage/error audit trail before returning the response.
pub fn kiro_proactive_compact_message(request_input_tokens: i32, trigger: i32) -> String {
    kiro_too_long_message_with_limit(request_input_tokens, trigger)
}
/// Builds the proactive `Prompt is too long` response that nudges the client
/// into reactive compaction at the configured `trigger`, before the request is
/// sent upstream. The reported limit is the trigger itself — an honest soft
/// ceiling that sits below the model's true window — so the client compacts
/// early, while the summary request it then issues still fits the real window.
pub fn kiro_proactive_compact_response(request_input_tokens: i32, trigger: i32) -> Response {
    let message = kiro_too_long_message_with_limit(request_input_tokens, trigger);
    anthropic_json_error(StatusCode::PAYLOAD_TOO_LARGE, "invalid_request_error", &message)
}
pub fn kiro_prompt_too_long_response_for_body(
    status: StatusCode,
    bytes: &Bytes,
    model: &str,
    request_input_tokens: i32,
) -> Option<Response> {
    if status != StatusCode::PAYLOAD_TOO_LARGE && !kiro_body_is_content_length_exceeded(bytes) {
        return None;
    }
    let message = kiro_prompt_too_long_message(model, request_input_tokens);
    Some(anthropic_json_error(StatusCode::PAYLOAD_TOO_LARGE, "invalid_request_error", &message))
}
fn kiro_body_is_content_length_exceeded(bytes: &Bytes) -> bool {
    kiro_text_is_content_length_exceeded(&String::from_utf8_lossy(bytes.as_ref()))
}
pub fn kiro_events_contain_content_length_exceeded(events: &[Event]) -> bool {
    events.iter().any(kiro_event_is_content_length_exceeded)
}
pub fn kiro_chunk_contains_content_length_exceeded(chunk: &Bytes) -> bool {
    let mut decoder = EventStreamDecoder::new();
    let _ = decoder.feed(chunk);
    decoder.decode_iter().any(|result| {
        let Ok(frame) = result else {
            return false;
        };
        Event::from_frame(frame)
            .ok()
            .as_ref()
            .is_some_and(kiro_event_is_content_length_exceeded)
    })
}
fn kiro_event_is_content_length_exceeded(event: &Event) -> bool {
    match event {
        Event::Error {
            error_code,
            error_message,
        } => {
            kiro_text_is_content_length_exceeded(error_code)
                || kiro_text_is_content_length_exceeded(error_message)
        },
        Event::Exception {
            exception_type,
            message,
        } => {
            kiro_text_is_content_length_exceeded(exception_type)
                || kiro_text_is_content_length_exceeded(message)
        },
        _ => false,
    }
}
pub fn kiro_text_is_content_length_exceeded(text: &str) -> bool {
    let normalized = text.to_ascii_lowercase();
    normalized.contains("content_length_exceeds_threshold")
        || normalized.contains("contentlengthexceededexception")
        || normalized.contains("input content length exceeds threshold")
        || normalized.contains("input is too long")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proactive_message_reports_trigger_as_limit_with_strict_overflow() {
        // real input above the trigger → reported verbatim, gap positive
        let message = kiro_too_long_message_with_limit(812_345, 780_000);
        assert!(message.contains("812345 tokens > 780000 tokens"), "got: {message}");
        assert!(message.starts_with("Prompt is too long:"), "got: {message}");
    }

    #[test]
    fn proactive_message_forces_actual_above_limit_at_boundary() {
        // real input == trigger → actual bumped to trigger+1 so N > M still holds
        let message = kiro_too_long_message_with_limit(780_000, 780_000);
        assert!(message.contains("780001 tokens > 780000 tokens"), "got: {message}");
    }

    #[test]
    fn proactive_response_is_413_invalid_request() {
        let response = kiro_proactive_compact_response(900_000, 780_000);
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[test]
    fn content_length_message_preserves_direct_client_compaction_markers() {
        let message = kiro_input_content_too_long_message(1_000_001);
        assert_eq!(
            message,
            "Prompt is too long: input content length is at least 1000001 characters, exceeding \
             the 1000000 character limit. Reduce the conversation to fit the context window \
             before retrying."
        );
        // Preserve both the status-specific 413 marker and the general
        // prompt-too-long marker used by the reactive-compaction loop.
        assert!(message.to_ascii_lowercase().contains("context window"));
        assert!(message.starts_with("Prompt is too long"));
        assert!(!message.contains("tokens"));
    }
}
