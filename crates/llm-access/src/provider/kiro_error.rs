use std::time::Duration;

use axum::{body::Bytes, http::StatusCode, response::Response};
use llm_access_kiro::anthropic::{converter::ConversionError, stream::KiroRuntimeFailure};

use super::RpmLimitRejection;

const USER_VISIBLE_UPSTREAM_NAME: &str = "AWS Bedrock";
pub(super) const AWS_BEDROCK_ALL_ACCOUNTS_COOLING_DOWN_MESSAGE: &str =
    "all eligible AWS Bedrock accounts are cooling down";
pub(super) const AWS_BEDROCK_ROUTE_SELECTION_FAILED_MESSAGE: &str =
    "AWS Bedrock route selection failed";

#[derive(Debug, Clone, Copy)]
pub(super) enum KiroRouteFailureKind {
    RetryNext,
    RetryNextWithCooldown { cooldown: Duration },
    NextLayer,
    Suspended(super::kiro_suspension::Outcome),
    Fatal,
    QuotaExhausted,
    RateLimited { cooldown: Duration, mark_proxy: bool },
    LocalRpmLimited(RpmLimitRejection),
}

#[derive(Debug)]
pub(crate) struct KiroRouteFailure {
    pub(super) status: StatusCode,
    pub(super) body: Bytes,
    pub(super) kind: KiroRouteFailureKind,
    pub(super) retry_after: Option<Duration>,
    pub(super) runtime_failure: Option<KiroRuntimeFailure>,
    /// Marks the actual credential-refresh operation, independently of the
    /// retry policy or the upstream response status.
    pub(super) auth_refresh_failure: bool,
}

impl KiroRouteFailure {
    pub(super) fn synthetic(
        status: StatusCode,
        message: String,
        kind: KiroRouteFailureKind,
    ) -> Self {
        let message = rebrand_kiro_for_user(&message);
        let body = serde_json::json!({
            "error": {
                "type": "api_error",
                "message": message,
            }
        })
        .to_string();
        Self {
            status,
            body: Bytes::from(body),
            kind,
            retry_after: None,
            runtime_failure: None,
            auth_refresh_failure: false,
        }
    }

    pub(super) fn retryable_runtime(
        failure: &KiroRuntimeFailure,
        message: &str,
        kind: KiroRouteFailureKind,
        retry_after: Duration,
    ) -> Self {
        let message = rebrand_kiro_for_user(message);
        let code = failure
            .downstream_retry_code()
            .expect("retryable Runtime failures expose a downstream code");
        let body = serde_json::json!({
            "error": {
                "type": "api_error",
                "code": code,
                "message": message,
                "retryable": true,
                "retry_scope": "whole_request",
                "retry_target": "different_account",
                "retry_class": failure.class.as_str(),
            }
        })
        .to_string();
        Self {
            status: StatusCode::BAD_GATEWAY,
            body: Bytes::from(body),
            kind,
            retry_after: Some(retry_after),
            runtime_failure: Some(failure.clone()),
            auth_refresh_failure: false,
        }
    }

    pub(super) async fn from_response(
        response: reqwest::Response,
        kind: KiroRouteFailureKind,
    ) -> Self {
        let status = response.status();
        let body = response.bytes().await.unwrap_or_else(|_| Bytes::new());
        Self {
            status,
            body,
            kind,
            retry_after: None,
            runtime_failure: None,
            auth_refresh_failure: false,
        }
    }

    pub(super) fn with_kind(mut self, kind: KiroRouteFailureKind) -> Self {
        self.kind = kind;
        self
    }

    pub(super) fn with_retry_after(mut self, retry_after: Option<Duration>) -> Self {
        self.retry_after = retry_after;
        self
    }

    pub(crate) fn body_text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    pub(crate) fn status(&self) -> StatusCode {
        self.status
    }

    pub(super) fn into_response(self) -> Response {
        if self.runtime_failure.is_some() {
            let mut response = Response::builder()
                .status(self.status)
                .header(axum::http::header::CONTENT_TYPE, "application/json")
                .body(axum::body::Body::from(self.body.clone()))
                .unwrap_or_else(|_| {
                    kiro_json_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "api_error",
                        "failed to build error response",
                    )
                });
            self.apply_retry_after(&mut response);
            return response;
        }
        let message = super::summarize_error_bytes(&self.body);
        let mut response =
            kiro_json_error(self.status, kiro_error_type_for_status(self.status), &message);
        self.apply_retry_after(&mut response);
        response.extensions_mut().insert(
            llm_access_managed_protocol::anthropic::error::UpstreamErrorDetails {
                message: self.body_text(),
            },
        );
        response
    }

    pub(super) fn into_public_response(self, status: StatusCode, message: &str) -> Response {
        let mut response = kiro_json_error(status, kiro_error_type_for_status(status), message);
        self.apply_retry_after(&mut response);
        response
    }

    fn apply_retry_after(&self, response: &mut Response) {
        if let KiroRouteFailureKind::LocalRpmLimited(rejection) = self.kind {
            let retry_after_seconds = duration_ceil_seconds(rejection.retry_after);
            if let Ok(value) = retry_after_seconds.to_string().parse() {
                response
                    .headers_mut()
                    .insert(axum::http::header::RETRY_AFTER, value);
            }
        } else if let Some(retry_after) = self.retry_after {
            let retry_after_seconds = duration_ceil_seconds(retry_after);
            if let Ok(value) = retry_after_seconds.to_string().parse() {
                response
                    .headers_mut()
                    .insert(axum::http::header::RETRY_AFTER, value);
            }
        }
    }
}

fn duration_ceil_seconds(duration: Duration) -> u64 {
    duration
        .as_secs()
        .saturating_add(u64::from(duration.subsec_nanos() > 0))
        .max(1)
}

fn kiro_error_type_for_status(status: StatusCode) -> &'static str {
    match status {
        StatusCode::PAYMENT_REQUIRED | StatusCode::TOO_MANY_REQUESTS => "rate_limit_error",
        StatusCode::UNAUTHORIZED => "authentication_error",
        StatusCode::FORBIDDEN => "permission_error",
        StatusCode::NOT_FOUND => "not_found_error",
        _ if status.is_client_error() => "invalid_request_error",
        _ => "api_error",
    }
}

fn kiro_default_user_error_message(status: StatusCode) -> &'static str {
    match status {
        StatusCode::BAD_REQUEST => "Request is invalid.",
        StatusCode::UNAUTHORIZED => "Authentication failed.",
        StatusCode::FORBIDDEN => "Permission denied.",
        StatusCode::NOT_FOUND => "Endpoint not found.",
        StatusCode::METHOD_NOT_ALLOWED => "Method not allowed.",
        StatusCode::PAYMENT_REQUIRED => "Quota exceeded.",
        StatusCode::TOO_MANY_REQUESTS => "Rate limit exceeded.",
        StatusCode::SERVICE_UNAVAILABLE => "Service unavailable.",
        StatusCode::INTERNAL_SERVER_ERROR => "Internal server error.",
        _ if status.is_server_error() => "Upstream service unavailable.",
        _ => "Request failed.",
    }
}

fn kiro_user_visible_message(status: StatusCode, message: &str) -> String {
    let trimmed = message.trim();
    let fallback = kiro_default_user_error_message(status);
    if trimmed.is_empty() {
        return fallback.to_string();
    }
    if matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS
            | StatusCode::PAYMENT_REQUIRED
            | StatusCode::METHOD_NOT_ALLOWED
            | StatusCode::NOT_FOUND
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::GATEWAY_TIMEOUT
    ) {
        return fallback.to_string();
    }
    if status.is_server_error() {
        return fallback.to_string();
    }
    rebrand_kiro_for_user(trimmed)
}

pub(super) fn policy_fallback_failure_status(failure: &KiroRouteFailure) -> StatusCode {
    match failure.status {
        StatusCode::TOO_MANY_REQUESTS
        | StatusCode::SERVICE_UNAVAILABLE
        | StatusCode::BAD_GATEWAY
        | StatusCode::GATEWAY_TIMEOUT => failure.status,
        _ => StatusCode::BAD_GATEWAY,
    }
}

pub(super) fn rebrand_kiro_for_user(message: &str) -> String {
    let lower = message.to_ascii_lowercase();
    if !lower.contains("kiro") {
        return message.to_string();
    }

    let mut output = String::with_capacity(message.len() + USER_VISIBLE_UPSTREAM_NAME.len());
    let mut index = 0;
    while index < message.len() {
        if lower[index..].starts_with("kiro") {
            output.push_str(USER_VISIBLE_UPSTREAM_NAME);
            index += "kiro".len();
            continue;
        }
        let ch = message[index..]
            .chars()
            .next()
            .expect("index always points to a char boundary");
        output.push(ch);
        index += ch.len_utf8();
    }
    output
}

pub(super) fn sanitize_kiro_diagnostics_json(raw: &str) -> String {
    let Ok(mut value) = serde_json::from_str::<serde_json::Value>(raw) else {
        return rebrand_kiro_for_user(raw);
    };

    fn is_error_field(field: &str) -> bool {
        matches!(field, "message" | "error_message" | "failure_message" | "error_body" | "reason")
    }

    fn sanitize(value: &mut serde_json::Value, sanitize_strings: bool) {
        match value {
            serde_json::Value::String(message) if sanitize_strings => {
                *message = rebrand_kiro_for_user(message);
            },
            serde_json::Value::Array(values) => {
                for value in values {
                    sanitize(value, sanitize_strings);
                }
            },
            serde_json::Value::Object(values) => {
                for (field, value) in values.iter_mut() {
                    sanitize(value, sanitize_strings || is_error_field(field));
                }
            },
            _ => {},
        }
    }

    sanitize(&mut value, false);
    serde_json::to_string(&value).unwrap_or_else(|_| rebrand_kiro_for_user(raw))
}

pub(super) fn kiro_json_error(status: StatusCode, error_type: &str, message: &str) -> Response {
    if status.is_server_error() {
        tracing::error!(
            status = status.as_u16(),
            error_type,
            internal_message = message,
            "AWS Bedrock API request failed before a successful response was produced"
        );
    }
    super::anthropic_json_error(
        status,
        kiro_error_type_for_status(status),
        &kiro_user_visible_message(status, message),
    )
}

pub(super) fn kiro_upstream_error_response(
    status: StatusCode,
    _content_type: &str,
    bytes: Bytes,
) -> Response {
    let message = super::summarize_error_bytes(&bytes);
    kiro_json_error(status, kiro_error_type_for_status(status), &message)
}

pub(super) fn kiro_conversion_error_response(err: ConversionError) -> Response {
    match err {
        ConversionError::UnsupportedModel(model) => kiro_json_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            &format!("Unsupported model: {model}"),
        ),
        ConversionError::EmptyMessages => {
            kiro_json_error(StatusCode::BAD_REQUEST, "invalid_request_error", "messages are empty")
        },
        ConversionError::InvalidRequest(message) => {
            kiro_json_error(StatusCode::BAD_REQUEST, "invalid_request_error", &message)
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_visible_message_rebrands_kiro_as_aws_bedrock() {
        let message = kiro_user_visible_message(
            StatusCode::BAD_REQUEST,
            "Kiro model mapping configuration is invalid: missing route",
        );

        assert_eq!(message, "AWS Bedrock model mapping configuration is invalid: missing route");
        assert!(!message.to_ascii_lowercase().contains("kiro"));
    }

    #[test]
    fn retryable_route_failure_exposes_ceil_retry_after_seconds() {
        let response = KiroRouteFailure::synthetic(
            StatusCode::SERVICE_UNAVAILABLE,
            "Kiro social token refresh was throttled".to_string(),
            KiroRouteFailureKind::RetryNext,
        )
        .with_retry_after(Some(Duration::from_millis(30_001)))
        .into_response();

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[axum::http::header::RETRY_AFTER], "31");
    }

    #[test]
    fn policy_fallback_preserves_retryable_upstream_statuses() {
        for status in [
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::BAD_GATEWAY,
            StatusCode::GATEWAY_TIMEOUT,
        ] {
            let failure = KiroRouteFailure::synthetic(
                status,
                "AWS Bedrock Runtime policy fallback failed".to_string(),
                KiroRouteFailureKind::RetryNext,
            );
            assert_eq!(policy_fallback_failure_status(&failure), status);
        }
    }

    #[test]
    fn policy_fallback_maps_unexpected_client_status_to_bad_gateway() {
        let failure = KiroRouteFailure::synthetic(
            StatusCode::BAD_REQUEST,
            "AWS Bedrock Runtime policy fallback request is invalid".to_string(),
            KiroRouteFailureKind::Fatal,
        );

        assert_eq!(policy_fallback_failure_status(&failure), StatusCode::BAD_GATEWAY);
    }

    #[test]
    fn diagnostics_sanitize_kiro_in_nested_error_values() {
        let diagnostics = r#"{
            "kiro_runtime_response": {
                "errors": [{"message": "Kiro Runtime request failed"}]
            },
            "account_name": "kiro-account",
            "failure_message": "kiro upstream error"
        }"#;

        let sanitized = sanitize_kiro_diagnostics_json(diagnostics);
        let sanitized =
            serde_json::from_str::<serde_json::Value>(&sanitized).expect("sanitized diagnostics");
        assert_eq!(
            sanitized["kiro_runtime_response"]["errors"][0]["message"],
            "AWS Bedrock Runtime request failed"
        );
        assert_eq!(sanitized["failure_message"], "AWS Bedrock upstream error");
        assert_eq!(sanitized["account_name"], "kiro-account");
    }

    #[tokio::test]
    async fn public_failure_response_does_not_expose_kiro_name() {
        let failure = KiroRouteFailure::synthetic(
            StatusCode::TOO_MANY_REQUESTS,
            "Kiro Runtime account rate limit exceeded".to_string(),
            KiroRouteFailureKind::LocalRpmLimited(RpmLimitRejection {
                limit: 10,
                observed: 10,
                retry_after: Duration::from_secs(3),
            }),
        );
        let response = failure.into_public_response(
            StatusCode::TOO_MANY_REQUESTS,
            "AWS Bedrock Runtime policy fallback request failed",
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body");
        let body = String::from_utf8(body.to_vec()).expect("utf8 response body");
        assert!(!body.to_ascii_lowercase().contains("kiro"));
        assert!(body.contains("Rate limit exceeded."));
    }
}
