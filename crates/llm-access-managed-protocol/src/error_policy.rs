//! Provider-supplied error classification across protocol conversions.
/// A transport may recover a more precise status from its own error envelope.
#[derive(Clone, Copy, Debug)]
pub struct ErrorPolicy(pub fn(u16, &str) -> u16);
impl Default for ErrorPolicy {
    fn default() -> Self {
        Self(|status, _| status)
    }
}
impl ErrorPolicy {
    pub fn classify(self, status: u16, message: &str) -> u16 {
        (self.0)(status, message)
    }
    pub fn responses_code(self, kind: Option<&str>, message: &str) -> &'static str {
        let status = match kind {
            Some("rate_limit_error") => 429,
            Some("authentication_error") => 401,
            Some("permission_error") => 403,
            Some("invalid_request_error" | "not_found_error") => 400,
            _ => self.classify(502, message),
        };
        match status {
            429 => "rate_limit",
            401 => "invalid_api_key",
            400..=499 => "invalid_request",
            _ => "server_error",
        }
    }
}
pub fn anthropic_error_kind(status: u16) -> &'static str {
    match status {
        429 => "rate_limit_error",
        401 => "authentication_error",
        403 => "permission_error",
        404 => "not_found_error",
        400..=499 => "invalid_request_error",
        _ => "api_error",
    }
}

/// Credentials, balance and transient capacity can recover on another account.
/// Request/permission/conflict errors require another provider or model layer.
pub fn account_retryable_status(status: u16) -> bool {
    matches!(status, 401 | 402 | 408 | 429 | 500 | 502 | 503 | 504)
}
