//! Codex upstream error-envelope classification.

use std::time::{Duration, Instant, SystemTime};

use axum::{
    body::Bytes,
    http::{header, HeaderMap, StatusCode},
};
use serde_json::Value;

use super::errors::extract_error_message_from_json_value;

const ACTIVE_LIMIT_HEADER: &str = "x-codex-active-limit";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CodexUpstreamErrorClass {
    ContextWindowExceeded,
    QuotaExceeded,
    UsageNotIncluded,
    CyberPolicy,
    MisalignmentPolicyViolation,
    PolicyViolation,
    InvalidRequest,
    InvalidPrompt,
    FlexUnavailable,
    RemoteContentTimeout,
    ServerOverloaded,
    Retryable,
    Stream,
    UnexpectedStatus,
}

impl CodexUpstreamErrorClass {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ContextWindowExceeded => "context_window_exceeded",
            Self::QuotaExceeded => "quota_exceeded",
            Self::UsageNotIncluded => "usage_not_included",
            Self::CyberPolicy => "cyber_policy",
            Self::MisalignmentPolicyViolation => "misalignment_policy_violation",
            Self::PolicyViolation => "policy_violation",
            Self::InvalidRequest => "invalid_request",
            Self::InvalidPrompt => "invalid_prompt",
            Self::FlexUnavailable => "flex_unavailable",
            Self::RemoteContentTimeout => "remote_content_timeout",
            Self::ServerOverloaded => "server_overloaded",
            Self::Retryable => "retryable",
            Self::Stream => "stream",
            Self::UnexpectedStatus => "unexpected_status",
        }
    }

    pub(crate) fn surface_error_code(self) -> Option<&'static str> {
        match self {
            Self::ServerOverloaded => Some("server_is_overloaded"),
            Self::CyberPolicy => Some("cyber_policy"),
            Self::MisalignmentPolicyViolation => Some("misalignment_policy_violation"),
            Self::InvalidPrompt => Some("invalid_prompt"),
            Self::FlexUnavailable => Some("flex_unavailable"),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CodexClassifiedUpstreamError {
    pub class: CodexUpstreamErrorClass,
    pub status: StatusCode,
    pub message: String,
    pub body: Bytes,
    pub machine_code: Option<String>,
    pub limit_id: Option<String>,
    pub limit_name: Option<String>,
    pub limit_window_minutes: Option<u16>,
    pub primary_used_percent: Option<f64>,
    pub primary_reset_at: Option<i64>,
    pub secondary_used_percent: Option<f64>,
    pub secondary_reset_at: Option<i64>,
    pub retry_after: Option<Duration>,
    pub retry_after_deadline: Option<Instant>,
}

impl CodexClassifiedUpstreamError {
    pub(crate) fn remaining_retry_after(&self) -> Option<Duration> {
        self.retry_after_deadline
            .map(|deadline| deadline.saturating_duration_since(Instant::now()))
            .or(self.retry_after)
    }

    pub(crate) fn surface_error_code(&self) -> Option<&str> {
        self.machine_code
            .as_deref()
            .or_else(|| self.class.surface_error_code())
    }
}

pub(crate) fn classify_codex_upstream_failure(
    status: StatusCode,
    headers: &HeaderMap,
    bytes: Bytes,
) -> CodexClassifiedUpstreamError {
    let value = serde_json::from_slice::<Value>(&bytes).ok();
    let message = value
        .as_ref()
        .and_then(extract_error_message_from_json_value)
        .map(|message| message.trim().to_string())
        .filter(|message| !message.is_empty())
        .unwrap_or_else(|| {
            let text = String::from_utf8_lossy(bytes.as_ref()).trim().to_string();
            if text.is_empty() {
                "Unknown upstream error".to_string()
            } else {
                text
            }
        });
    let class = value
        .as_ref()
        .map(|value| classify_codex_error_value(status, value, &message))
        .unwrap_or_else(|| classify_status_and_message(status, &message));
    let machine_code = value.as_ref().and_then(extract_upstream_machine_code);
    let explicitly_rate_limited = value.as_ref().is_some_and(|value| {
        any_error_code_matches(value, codex_code_is_rate_limit)
            || any_error_type_matches(value, codex_type_is_rate_limit)
    });
    let preserves_rate_limit_metadata = class == CodexUpstreamErrorClass::QuotaExceeded
        || (class == CodexUpstreamErrorClass::Retryable
            && (status == StatusCode::TOO_MANY_REQUESTS || explicitly_rate_limited));
    let rate_limit = preserves_rate_limit_metadata
        .then(|| parse_rate_limit_metadata(headers))
        .flatten();
    let (
        limit_id,
        limit_name,
        primary_used_percent,
        primary_reset_at,
        secondary_used_percent,
        secondary_reset_at,
    ) = match rate_limit {
        Some(metadata) => (
            Some(metadata.limit_id),
            metadata.limit_name,
            metadata.primary_used_percent,
            metadata.primary_reset_at,
            metadata.secondary_used_percent,
            metadata.secondary_reset_at,
        ),
        None => (None, None, None, None, None, None),
    };
    CodexClassifiedUpstreamError {
        class,
        status,
        message,
        body: bytes,
        machine_code,
        limit_id,
        limit_name,
        limit_window_minutes: value
            .as_ref()
            .and_then(|value| {
                value
                    .pointer("/error/limit_window_minutes")
                    .or_else(|| value.pointer("/response/error/limit_window_minutes"))
            })
            .and_then(Value::as_u64)
            .and_then(|value| u16::try_from(value).ok()),
        primary_used_percent,
        primary_reset_at,
        secondary_used_percent,
        secondary_reset_at,
        retry_after: retry_after(headers),
        retry_after_deadline: retry_after(headers)
            .and_then(|delay| Instant::now().checked_add(delay)),
    }
}

pub(crate) fn classify_codex_success_error_body(
    status: StatusCode,
    headers: &HeaderMap,
    bytes: &Bytes,
) -> Option<CodexClassifiedUpstreamError> {
    let value = serde_json::from_slice::<Value>(bytes).ok()?;
    if let Some(reason) = response_incomplete_reason(&value) {
        if incomplete_is_normal_terminal(reason) {
            return None;
        }
        return Some(incomplete_response_error(status, bytes.clone(), reason));
    }
    json_value_contains_error(&value)
        .then(|| classify_codex_upstream_failure(status, headers, bytes.clone()))
}

pub(crate) fn classify_codex_sse_event_failure(
    status: StatusCode,
    headers: &HeaderMap,
    event_type: Option<&str>,
    data: &str,
) -> Option<CodexClassifiedUpstreamError> {
    // Hot-path fast-out: `*.delta` events stream a single chunk of output text or
    // reasoning and never carry an error envelope. They dominate event volume on
    // a streaming turn (one per token), so skip the JSON parse for them entirely.
    // Real failures arrive as `error` / `response.error` / `response.failed` (or
    // an embedded `error` field) and still take the full path below.
    if event_type.is_some_and(|name| name.ends_with(".delta")) {
        return None;
    }
    if data.trim() == "[DONE]" {
        return None;
    }
    let mut value = serde_json::from_str::<Value>(data).ok()?;
    if let (Some(event_type), Some(object)) = (event_type, value.as_object_mut()) {
        object
            .entry("type")
            .or_insert_with(|| Value::String(event_type.to_string()));
    }
    let event_type = value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if event_type == "response.incomplete" {
        let reason = response_incomplete_reason(&value).unwrap_or("unknown");
        if incomplete_is_normal_terminal(reason) {
            return None;
        }
        return Some(incomplete_response_error(status, Bytes::from(value.to_string()), reason));
    }
    let is_failure_event = matches!(event_type, "error" | "response.error" | "response.failed")
        || has_non_null_pointer(&value, "/response/error")
        || has_non_null_field(&value, "error");
    if !is_failure_event {
        return None;
    }
    let bytes = Bytes::from(value.to_string());
    let mut error = classify_codex_upstream_failure(status, headers, bytes);
    // A successful stream's handshake advice is not a delay for an error
    // emitted later inside that stream. Preserve its quota metadata separately.
    let embedded_retry = ["/response/error/headers", "/error/headers", "/headers"]
        .into_iter()
        .filter_map(|pointer| value.pointer(pointer).and_then(Value::as_object))
        .find_map(|headers| {
            headers.iter().find_map(|(key, value)| {
                if key.eq_ignore_ascii_case("retry-after") {
                    value.as_str().and_then(parse_retry_after)
                } else {
                    None
                }
            })
        });
    error.retry_after = embedded_retry.or_else(|| {
        (!status.is_success())
            .then_some(error.retry_after)
            .flatten()
    });
    error.retry_after_deadline = error
        .retry_after
        .and_then(|delay| Instant::now().checked_add(delay));
    Some(error)
}

fn incomplete_is_normal_terminal(reason: &str) -> bool {
    matches!(reason, "max_output_tokens" | "max_tokens" | "length" | "interrupted")
}

fn response_incomplete_reason(value: &Value) -> Option<&str> {
    let incomplete = value.get("status").and_then(Value::as_str) == Some("incomplete")
        || value.pointer("/response/status").and_then(Value::as_str) == Some("incomplete");
    incomplete.then(|| {
        value
            .pointer("/incomplete_details/reason")
            .or_else(|| value.pointer("/response/incomplete_details/reason"))
            .and_then(Value::as_str)
            .unwrap_or("unknown")
    })
}

fn incomplete_response_error(
    status: StatusCode,
    body: Bytes,
    reason: &str,
) -> CodexClassifiedUpstreamError {
    let class = if codex_code_is_cyber_policy(reason) {
        CodexUpstreamErrorClass::CyberPolicy
    } else if codex_code_is_misalignment_policy_violation(reason) {
        CodexUpstreamErrorClass::MisalignmentPolicyViolation
    } else if codex_code_is_policy_violation(reason) {
        CodexUpstreamErrorClass::PolicyViolation
    } else {
        CodexUpstreamErrorClass::Stream
    };
    CodexClassifiedUpstreamError {
        class,
        status,
        message: format!("Incomplete response returned, reason: {reason}"),
        body,
        machine_code: Some(reason.to_string()),
        limit_id: None,
        limit_name: None,
        limit_window_minutes: None,
        primary_used_percent: None,
        primary_reset_at: None,
        secondary_used_percent: None,
        secondary_reset_at: None,
        retry_after: None,
        retry_after_deadline: None,
    }
}

fn classify_codex_error_value(
    status: StatusCode,
    value: &Value,
    message: &str,
) -> CodexUpstreamErrorClass {
    if any_error_code_matches(value, |code| code == "invalid_prompt") {
        return CodexUpstreamErrorClass::InvalidPrompt;
    }
    if any_error_code_matches(value, |code| code == "flex_unavailable") {
        return CodexUpstreamErrorClass::FlexUnavailable;
    }
    if any_error_code_matches(value, codex_code_is_context_window)
        || message_indicates_context_window(message)
    {
        return CodexUpstreamErrorClass::ContextWindowExceeded;
    }
    if any_error_code_matches(value, codex_code_is_usage_not_included)
        || any_error_type_matches(value, codex_type_is_usage_not_included)
    {
        return CodexUpstreamErrorClass::UsageNotIncluded;
    }
    if any_error_code_matches(value, codex_code_is_quota)
        || any_error_type_matches(value, codex_type_is_quota)
        || message_indicates_quota(message)
    {
        return CodexUpstreamErrorClass::QuotaExceeded;
    }
    if any_error_code_matches(value, codex_code_is_cyber_policy)
        || any_error_type_matches(value, codex_code_is_cyber_policy)
    {
        return CodexUpstreamErrorClass::CyberPolicy;
    }
    if any_error_code_matches(value, codex_code_is_misalignment_policy_violation)
        || any_error_type_matches(value, codex_code_is_misalignment_policy_violation)
    {
        return CodexUpstreamErrorClass::MisalignmentPolicyViolation;
    }
    if any_error_code_matches(value, codex_code_is_policy_violation)
        || any_error_type_matches(value, codex_code_is_policy_violation)
    {
        return CodexUpstreamErrorClass::PolicyViolation;
    }
    if any_error_code_matches(value, codex_code_is_server_overloaded)
        || message_indicates_capacity(message)
    {
        return CodexUpstreamErrorClass::ServerOverloaded;
    }
    // Remote-media download timeouts are transient upstream fetch failures,
    // even though the API wraps them as `invalid_request_error`. Retrying the
    // same request is safe and avoids making a temporary CDN/network stall a
    // deterministic client failure.
    if message_indicates_remote_content_timeout(message) {
        return CodexUpstreamErrorClass::RemoteContentTimeout;
    }
    if any_error_code_matches(value, codex_code_is_invalid_request)
        || any_error_type_matches(value, codex_type_is_invalid_request)
    {
        return CodexUpstreamErrorClass::InvalidRequest;
    }
    if any_error_code_matches(value, codex_code_is_retryable)
        || any_error_type_matches(value, codex_type_is_retryable)
    {
        return CodexUpstreamErrorClass::Retryable;
    }
    classify_status_and_message(status, message)
}

fn classify_status_and_message(status: StatusCode, message: &str) -> CodexUpstreamErrorClass {
    if message_indicates_context_window(message) {
        return CodexUpstreamErrorClass::ContextWindowExceeded;
    }
    if message_indicates_quota(message) {
        return CodexUpstreamErrorClass::QuotaExceeded;
    }
    if message_indicates_capacity(message) {
        return CodexUpstreamErrorClass::ServerOverloaded;
    }
    // Request-shape failures are deterministic client errors. Return them to the
    // caller instead of failing over, which would cool every healthy account for
    // a client-side bug. Mirrors codex-rs request-shape message detection so a
    // 400 carrying only a message (no machine `code`) is still recognized.
    if message_indicates_request_shape(message) {
        return CodexUpstreamErrorClass::InvalidRequest;
    }
    // A generic HTTP 400 is still a deterministic request failure even when
    // the upstream omits an OpenAI-style machine code/type. Stronger quota,
    // capacity, and policy classifiers above keep their existing behavior.
    // Never fail such a request over across accounts or cool healthy routes.
    if matches!(
        status,
        StatusCode::BAD_REQUEST | StatusCode::PAYLOAD_TOO_LARGE | StatusCode::UNPROCESSABLE_ENTITY
    ) {
        return CodexUpstreamErrorClass::InvalidRequest;
    }
    if matches!(status, StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS) {
        return CodexUpstreamErrorClass::Retryable;
    }
    if status.is_server_error() {
        return CodexUpstreamErrorClass::Retryable;
    }
    CodexUpstreamErrorClass::UnexpectedStatus
}

fn json_value_contains_error(value: &Value) -> bool {
    has_non_null_field(value, "error")
        || has_non_null_pointer(value, "/response/error")
        || matches!(
            value.get("type").and_then(Value::as_str),
            Some("error" | "response.error" | "response.failed")
        )
}

fn has_non_null_field(value: &Value, field: &str) -> bool {
    value.get(field).is_some_and(|value| !value.is_null())
}

fn has_non_null_pointer(value: &Value, pointer: &str) -> bool {
    value.pointer(pointer).is_some_and(|value| !value.is_null())
}

fn any_error_code_matches(value: &Value, predicate: fn(&str) -> bool) -> bool {
    string_at_any(value, &[
        "/error/code",
        "/code",
        "/response/error/code",
        "/response/incomplete_details/reason",
    ])
    .iter()
    .any(|code| predicate(code))
}

fn extract_upstream_machine_code(value: &Value) -> Option<String> {
    string_at_any(value, &["/error/code", "/code", "/response/error/code"])
        .into_iter()
        .find(|code| !code.starts_with('{') && !code.starts_with('['))
}

fn any_error_type_matches(value: &Value, predicate: fn(&str) -> bool) -> bool {
    string_at_any(value, &["/error/type", "/type", "/response/error/type"])
        .iter()
        .any(|value| predicate(value))
}

fn string_at_any(value: &Value, pointers: &[&str]) -> Vec<String> {
    pointers
        .iter()
        .filter_map(|pointer| value.pointer(pointer).and_then(Value::as_str))
        .flat_map(|raw| {
            let mut values = vec![raw.trim().to_string()];
            if let Ok(nested) = serde_json::from_str::<Value>(raw) {
                values.extend(string_at_any(&nested, pointers));
            }
            values
        })
        .filter(|value| !value.is_empty())
        .collect()
}

fn codex_code_is_context_window(code: &str) -> bool {
    matches!(
        normalized_code(code).as_str(),
        "context_length_exceeded"
            | "context_window_exceeded"
            | "input_too_long"
            | "max_context_length_exceeded"
    )
}

fn codex_code_is_quota(code: &str) -> bool {
    matches!(
        normalized_code(code).as_str(),
        "insufficient_quota"
            | "quota_exceeded"
            | "usage_limit_exceeded"
            | "credit_balance_exhausted"
            | "organization_spend_limit_exceeded"
            | "project_spend_limit_exceeded"
            | "organization_usage_limit_exceeded"
    )
}

fn codex_code_is_usage_not_included(code: &str) -> bool {
    normalized_code(code) == "usage_not_included"
}

fn codex_code_is_cyber_policy(code: &str) -> bool {
    normalized_code(code) == "cyber_policy"
}

fn codex_code_is_misalignment_policy_violation(code: &str) -> bool {
    normalized_code(code) == "misalignment_policy_violation"
}

fn codex_code_is_policy_violation(code: &str) -> bool {
    let code = normalized_code(code);
    matches!(
        code.as_str(),
        "bio_policy"
            | "policy_violation"
            | "content_policy_violation"
            | "content_filter"
            | "content_filter_error"
            | "safety_violation"
            | "moderation_blocked"
            | "guardrail_violation"
            | "blocked_by_policy"
    ) || code.contains("policy")
        || code.contains("moderation")
        || code.contains("guardrail")
        || code.contains("safety")
        || code.contains("content_filter")
}

fn codex_code_is_server_overloaded(code: &str) -> bool {
    matches!(normalized_code(code).as_str(), "server_is_overloaded" | "slow_down")
}

fn codex_code_is_invalid_request(code: &str) -> bool {
    matches!(
        normalized_code(code).as_str(),
        "invalid_request"
            | "invalid_value"
            | "unsupported_value"
            | "invalid_type"
            | "invalid_schema"
            | "invalid_json_schema"
            | "schema_validation_error"
            | "missing_required_parameter"
            | "unknown_parameter"
            | "unsupported_parameter"
            | "invalid_tool_choice"
            | "invalid_encrypted_content"
    )
}

fn codex_code_is_retryable(code: &str) -> bool {
    codex_code_is_rate_limit(code)
        || matches!(
            normalized_code(code).as_str(),
            "timeout" | "temporarily_unavailable" | "bad_gateway" | "internal_server_error"
        )
}

fn codex_code_is_rate_limit(code: &str) -> bool {
    normalized_code(code) == "rate_limit_exceeded"
}

fn codex_type_is_invalid_request(error_type: &str) -> bool {
    matches!(normalized_code(error_type).as_str(), "invalid_request_error")
}

fn codex_type_is_quota(error_type: &str) -> bool {
    matches!(normalized_code(error_type).as_str(), "usage_limit_reached" | "insufficient_quota")
}

fn codex_type_is_usage_not_included(error_type: &str) -> bool {
    normalized_code(error_type) == "usage_not_included"
}

fn codex_type_is_retryable(error_type: &str) -> bool {
    codex_type_is_rate_limit(error_type)
        || matches!(normalized_code(error_type).as_str(), "api_error" | "server_error")
}

fn codex_type_is_rate_limit(error_type: &str) -> bool {
    normalized_code(error_type) == "rate_limit_error"
}

fn normalized_code(value: &str) -> String {
    value.trim().to_ascii_lowercase()
}

fn message_indicates_context_window(message: &str) -> bool {
    let normalized = message.to_ascii_lowercase();
    normalized.contains("context_length_exceeded")
        || normalized.contains("context length")
        || normalized.contains("context window")
        || normalized.contains("maximum context")
        || normalized.contains("input is too long")
}

fn message_indicates_remote_content_timeout(message: &str) -> bool {
    let normalized = message.to_ascii_lowercase();
    normalized.contains("unable to download content from the provided url")
        && normalized.contains("timeout")
}

fn message_indicates_quota(message: &str) -> bool {
    let normalized = message.to_ascii_lowercase();
    normalized.contains("usage limit")
        || normalized.contains("insufficient_quota")
        || normalized.contains("quota_exceeded")
        || normalized.contains("quota exceeded")
}

fn message_indicates_capacity(message: &str) -> bool {
    let normalized = message.to_ascii_lowercase();
    // `contains("overloaded")` also covers the structured `server_is_overloaded`
    // code text and the user-facing "Our servers are currently overloaded. Please
    // try again later." message the upstream backend returns under load.
    normalized.contains("overloaded")
        || normalized.contains("slow_down")
        || normalized.contains("high capacity")
        || normalized.contains("at capacity")
        || normalized.contains("over capacity")
}

/// Detects deterministic request-shape failures that some upstreams report with
/// only a human message (no machine `code`/`type`). Mirrors codex-rs'
/// `codex_message_indicates_request_shape_failure` so such errors are returned
/// to the caller as `InvalidRequest` rather than failing over — failing over
/// would retry every account and cool them down for a client-side bug.
fn message_indicates_request_shape(message: &str) -> bool {
    let normalized = message.to_ascii_lowercase();
    (normalized.contains("invalid value") && normalized.contains("supported values"))
        || normalized.contains("invalid type")
        || normalized.contains("invalid schema")
        || normalized.contains("missing required parameter")
        || normalized.contains("unknown parameter")
        || normalized.contains("unsupported parameter")
        || (normalized.contains("responses lite")
            && (normalized.contains("additional_tools")
                || normalized.contains("developer input")
                || normalized.contains("instructions and tools")))
}

#[derive(Debug)]
struct CodexRateLimitMetadata {
    limit_id: String,
    limit_name: Option<String>,
    primary_used_percent: Option<f64>,
    primary_reset_at: Option<i64>,
    secondary_used_percent: Option<f64>,
    secondary_reset_at: Option<i64>,
}

#[derive(Debug)]
struct CodexRateLimitWindowMetadata {
    used_percent: f64,
    reset_at: Option<i64>,
}

fn parse_rate_limit_metadata(headers: &HeaderMap) -> Option<CodexRateLimitMetadata> {
    let normalized_limit = parse_header_str(headers, ACTIVE_LIMIT_HEADER)
        .map(str::trim)
        .filter(|name| !name.is_empty())?
        .to_ascii_lowercase()
        .replace('_', "-");
    let prefix = format!("x-{normalized_limit}");
    let primary = parse_rate_limit_window(
        headers,
        &format!("{prefix}-primary-used-percent"),
        &format!("{prefix}-primary-window-minutes"),
        &format!("{prefix}-primary-reset-at"),
    );
    let secondary = parse_rate_limit_window(
        headers,
        &format!("{prefix}-secondary-used-percent"),
        &format!("{prefix}-secondary-window-minutes"),
        &format!("{prefix}-secondary-reset-at"),
    );
    let limit_name = parse_header_str(headers, &format!("{prefix}-limit-name"))
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(ToString::to_string);

    Some(CodexRateLimitMetadata {
        limit_id: normalized_limit.replace('-', "_"),
        limit_name,
        primary_used_percent: primary.as_ref().map(|window| window.used_percent),
        primary_reset_at: primary.and_then(|window| window.reset_at),
        secondary_used_percent: secondary.as_ref().map(|window| window.used_percent),
        secondary_reset_at: secondary.and_then(|window| window.reset_at),
    })
}

fn parse_rate_limit_window(
    headers: &HeaderMap,
    used_percent_header: &str,
    window_minutes_header: &str,
    reset_at_header: &str,
) -> Option<CodexRateLimitWindowMetadata> {
    let used_percent = parse_header_str(headers, used_percent_header)?
        .parse::<f64>()
        .ok()
        .filter(|value| value.is_finite())?;
    let window_minutes = parse_header_i64(headers, window_minutes_header);
    let reset_at = parse_header_i64(headers, reset_at_header);
    let has_data = used_percent != 0.0
        || window_minutes.is_some_and(|minutes| minutes != 0)
        || reset_at.is_some();

    has_data.then_some(CodexRateLimitWindowMetadata {
        used_percent,
        reset_at,
    })
}

fn parse_header_i64(headers: &HeaderMap, name: &str) -> Option<i64> {
    parse_header_str(headers, name)?.parse::<i64>().ok()
}

fn parse_header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let value = headers
        .get(header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)?;
    parse_retry_after(value)
}

fn parse_retry_after(value: &str) -> Option<Duration> {
    let value = value.trim();
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let retry_at = httpdate::parse_http_date(value).ok()?;
    Some(
        retry_at
            .duration_since(SystemTime::now())
            .unwrap_or(Duration::ZERO),
    )
}
