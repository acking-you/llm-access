//! Retry policy for normalized Kiro Runtime failures.
//!
//! Wire parsing classifies failures in `llm-access-kiro`; this module decides
//! where a retry belongs. Keeping those concerns separate prevents individual
//! stream and non-stream paths from quietly choosing different accounts.

use std::time::Duration;

use llm_access_kiro::anthropic::stream::{
    KiroRuntimeFailure, KiroRuntimeFailureClass, StreamContext,
};

use super::{
    errors::{same_account_retry_delay, SameAccountRetryReason},
    kiro_error::rebrand_kiro_for_user,
    ProviderUsageMetadata,
};

const MODEL_CAPACITY_COOLDOWN: Duration = Duration::from_secs(30);
const MODEL_TRANSIENT_FALLBACK_COOLDOWN: Duration = Duration::from_secs(5);
const QUOTA_EXCEEDED_COOLDOWN: Duration = Duration::from_secs(5 * 60);
const SERVICE_UNAVAILABLE_FALLBACK_COOLDOWN: Duration = Duration::from_secs(30);
const INTERNAL_SERVER_FALLBACK_COOLDOWN: Duration = Duration::from_secs(5);
const MAX_RUNTIME_FAILURE_COOLDOWN: Duration = Duration::from_secs(15 * 60);

/// Gateway action for one normalized Runtime failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KiroErrorDisposition {
    /// The request is deterministic or unknown; surface it without replaying.
    ReturnToClient,
    /// Retry a short-lived service error on the selected account first, then
    /// fail over after that bounded retry budget is exhausted.
    RetrySameAccountThenFailover { cooldown: Duration },
    /// Do not spend same-account retry budget. Immediately select a different
    /// routing identity and cool the failed identity for subsequent requests.
    /// A missing duration uses the runtime-configured throttling cooldown.
    FailoverWithCooldown { cooldown: Option<Duration> },
}

impl KiroErrorDisposition {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::ReturnToClient => "return_to_client",
            Self::RetrySameAccountThenFailover {
                ..
            } => "same_account_then_failover",
            Self::FailoverWithCooldown {
                ..
            } => "failover_with_cooldown",
        }
    }

    pub(super) fn fallback_cooldown(self, rate_limit_default_seconds: u64) -> Option<Duration> {
        match self {
            Self::ReturnToClient => None,
            Self::RetrySameAccountThenFailover {
                cooldown,
            } => Some(cooldown),
            Self::FailoverWithCooldown {
                cooldown,
            } => Some(cooldown.unwrap_or(Duration::from_secs(rate_limit_default_seconds))),
        }
    }

    pub(super) fn permits_same_account_retry(self) -> bool {
        matches!(self, Self::RetrySameAccountThenFailover { .. })
    }

    pub(super) fn retryable(self) -> bool {
        !matches!(self, Self::ReturnToClient)
    }
}

/// Observable retry target after applying the disposition at the current
/// response boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KiroRetryAction {
    SameAccount,
    DifferentAccount,
    DownstreamWholeRequest,
    ReturnToClient,
}

impl KiroRetryAction {
    fn as_str(self) -> &'static str {
        match self {
            Self::SameAccount => "same_account",
            Self::DifferentAccount => "different_account",
            Self::DownstreamWholeRequest => "downstream_whole_request",
            Self::ReturnToClient => "return_to_client",
        }
    }
}

/// Translate a semantic Runtime failure class into an account-level policy.
pub(super) fn kiro_error_disposition(failure: &KiroRuntimeFailure) -> KiroErrorDisposition {
    let hinted_cooldown = failure
        .retry_after_milliseconds
        .filter(|milliseconds| *milliseconds > 0)
        .map(Duration::from_millis)
        .map(|duration| duration.min(MAX_RUNTIME_FAILURE_COOLDOWN));
    match failure.class {
        KiroRuntimeFailureClass::ModelCapacity => KiroErrorDisposition::FailoverWithCooldown {
            cooldown: Some(hinted_cooldown.unwrap_or(MODEL_CAPACITY_COOLDOWN)),
        },
        KiroRuntimeFailureClass::ModelStream
        | KiroRuntimeFailureClass::ModelTimeout
        | KiroRuntimeFailureClass::ModelNotReady => {
            KiroErrorDisposition::RetrySameAccountThenFailover {
                cooldown: hinted_cooldown.unwrap_or(MODEL_TRANSIENT_FALLBACK_COOLDOWN),
            }
        },
        KiroRuntimeFailureClass::QuotaExceeded => KiroErrorDisposition::FailoverWithCooldown {
            cooldown: Some(hinted_cooldown.unwrap_or(QUOTA_EXCEEDED_COOLDOWN)),
        },
        KiroRuntimeFailureClass::Throttling => KiroErrorDisposition::FailoverWithCooldown {
            cooldown: hinted_cooldown
                .or_else(|| super::errors::daily_request_limit_cooldown(&failure.message)),
        },
        KiroRuntimeFailureClass::ServiceUnavailable => {
            KiroErrorDisposition::RetrySameAccountThenFailover {
                cooldown: hinted_cooldown.unwrap_or(SERVICE_UNAVAILABLE_FALLBACK_COOLDOWN),
            }
        },
        KiroRuntimeFailureClass::InternalServer => {
            KiroErrorDisposition::RetrySameAccountThenFailover {
                cooldown: hinted_cooldown.unwrap_or(INTERNAL_SERVER_FALLBACK_COOLDOWN),
            }
        },
        KiroRuntimeFailureClass::Validation | KiroRuntimeFailureClass::Unknown => {
            KiroErrorDisposition::ReturnToClient
        },
    }
}

/// Generation retries transient capacity and throttling on the same account.
/// Keep the classifier's separate review deadline and policy unchanged.
pub(super) fn kiro_generation_error_disposition(
    failure: &KiroRuntimeFailure,
    rate_limit_default_seconds: u64,
) -> KiroErrorDisposition {
    let disposition = kiro_error_disposition(failure);
    if failure.class == KiroRuntimeFailureClass::ModelCapacity
        || (failure.class == KiroRuntimeFailureClass::Throttling
            && super::errors::daily_request_limit_cooldown(&failure.message).is_none())
    {
        KiroErrorDisposition::RetrySameAccountThenFailover {
            cooldown: disposition
                .fallback_cooldown(rate_limit_default_seconds)
                .expect("capacity and throttling failures have a fallback cooldown"),
        }
    } else {
        disposition
    }
}

pub(super) fn kiro_runtime_failure_retry_delay(failure: &KiroRuntimeFailure) -> Option<Duration> {
    let hint = failure
        .retry_after_milliseconds
        .filter(|milliseconds| *milliseconds > 0)
        .map(Duration::from_millis);
    same_account_retry_delay(SameAccountRetryReason::StreamError, hint)
}

pub(super) fn kiro_runtime_failure_message(code: &str, message: &str) -> String {
    let message = rebrand_kiro_for_user(message.trim());
    if message.is_empty() {
        format!("AWS Bedrock Runtime stream failed: {code}")
    } else {
        format!("AWS Bedrock Runtime stream failed ({code}): {message}")
    }
}

const KIRO_RUNTIME_DIAGNOSTIC_MESSAGE_MAX_CHARS: usize = 2_048;

fn kiro_runtime_response_diagnostics_mut(
    meta: &mut ProviderUsageMetadata,
) -> (serde_json::Map<String, serde_json::Value>, serde_json::Map<String, serde_json::Value>) {
    let mut diagnostics = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let runtime = diagnostics
        .remove("kiro_runtime_response")
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    (diagnostics, runtime)
}

fn store_kiro_runtime_response_diagnostics(
    meta: &mut ProviderUsageMetadata,
    mut diagnostics: serde_json::Map<String, serde_json::Value>,
    runtime: serde_json::Map<String, serde_json::Value>,
) {
    diagnostics.insert("kiro_runtime_response".to_string(), serde_json::Value::Object(runtime));
    meta.routing_diagnostics_json = Some(serde_json::Value::Object(diagnostics).to_string());
}

pub(super) struct KiroRuntimeErrorDiagnostic<'a> {
    pub attempt: usize,
    pub model: &'a str,
    pub source: &'a str,
    pub code: &'a str,
    pub message: &'a str,
    pub retryable: bool,
    pub retried: bool,
    pub retry_after_milliseconds: Option<u64>,
    pub timeout_ms: Option<u64>,
    pub received_output_tokens: Option<i32>,
    pub attempt_received_output_tokens: Option<i32>,
    pub retry_reason: Option<&'a str>,
    pub failure_class: Option<&'a str>,
    pub disposition: Option<&'a str>,
    pub retry_action: KiroRetryAction,
}

pub(super) fn capture_kiro_runtime_error_diagnostic(
    meta: &mut ProviderUsageMetadata,
    error: KiroRuntimeErrorDiagnostic<'_>,
) {
    let message = rebrand_kiro_for_user(error.message);
    let (diagnostics, mut runtime) = kiro_runtime_response_diagnostics_mut(meta);
    let mut errors = runtime
        .remove("errors")
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default();
    errors.push(serde_json::json!({
        "attempt": error.attempt,
        "model": error.model,
        "source": error.source,
        "code": error.code,
        "message": message
            .chars()
            .take(KIRO_RUNTIME_DIAGNOSTIC_MESSAGE_MAX_CHARS)
            .collect::<String>(),
        "retryable": error.retryable,
        "retried": error.retried,
        "retry_after_milliseconds": error.retry_after_milliseconds,
        "timeout_ms": error.timeout_ms,
        "received_output_tokens": error.received_output_tokens,
        "attempt_received_output_tokens": error.attempt_received_output_tokens,
        "retry_reason": error.retry_reason,
        "failure_class": error.failure_class,
        "disposition": error.disposition,
        "retry_action": error.retry_action.as_str(),
    }));
    runtime.insert("error_count".to_string(), serde_json::json!(errors.len()));
    runtime.insert(
        "retried_error_count".to_string(),
        serde_json::json!(errors
            .iter()
            .filter(|entry| entry.get("retried").and_then(serde_json::Value::as_bool) == Some(true))
            .count()),
    );
    runtime.insert("errors".to_string(), serde_json::Value::Array(errors));
    store_kiro_runtime_response_diagnostics(meta, diagnostics, runtime);
}

pub(super) fn capture_kiro_runtime_failure_diagnostic(
    meta: &mut ProviderUsageMetadata,
    attempt: usize,
    model: &str,
    failure: &KiroRuntimeFailure,
    retried: bool,
    retry_action: KiroRetryAction,
    disposition: KiroErrorDisposition,
) {
    capture_kiro_runtime_error_diagnostic(meta, KiroRuntimeErrorDiagnostic {
        attempt,
        model,
        source: failure.source.as_str(),
        code: &failure.code,
        message: &failure.message,
        retryable: disposition.retryable(),
        retried,
        retry_after_milliseconds: failure.retry_after_milliseconds,
        timeout_ms: None,
        received_output_tokens: None,
        attempt_received_output_tokens: None,
        retry_reason: failure.downstream_retry_code(),
        failure_class: Some(failure.class.as_str()),
        disposition: Some(disposition.as_str()),
        retry_action,
    });
}

pub(super) fn capture_kiro_runtime_response_diagnostics(
    meta: &mut ProviderUsageMetadata,
    stream_ctx: &StreamContext,
) {
    let code_reference_count = stream_ctx.code_reference_count();
    let terminal_metadata_observed = stream_ctx.upstream_stop_reason_observed();
    if code_reference_count == 0
        && !terminal_metadata_observed
        && stream_ctx.upstream_reasoning_event_count() == 0
    {
        return;
    }
    let (diagnostics, mut runtime) = kiro_runtime_response_diagnostics_mut(meta);
    runtime.insert(
        "terminal_metadata_observed".to_string(),
        serde_json::json!(terminal_metadata_observed),
    );
    runtime.insert("code_reference_count".to_string(), serde_json::json!(code_reference_count));
    runtime.insert(
        "estimated_native_reasoning_tokens".to_string(),
        serde_json::json!(stream_ctx.estimated_native_reasoning_tokens()),
    );
    runtime.insert("thinking_visible".to_string(), serde_json::json!(stream_ctx.thinking_enabled));
    store_kiro_runtime_response_diagnostics(meta, diagnostics, runtime);
}

#[cfg(test)]
mod tests {
    use llm_access_kiro::anthropic::stream::{
        KiroRuntimeFailure, KiroRuntimeFailureClass, KiroRuntimeFailureSource,
    };

    use super::*;

    fn failure(class: KiroRuntimeFailureClass) -> KiroRuntimeFailure {
        KiroRuntimeFailure {
            source: KiroRuntimeFailureSource::ModeledError,
            class,
            code: "test".to_string(),
            message: "test".to_string(),
            retry_after_milliseconds: None,
        }
    }

    #[test]
    fn capacity_and_throttling_skip_same_account() {
        for class in [
            KiroRuntimeFailureClass::ModelCapacity,
            KiroRuntimeFailureClass::QuotaExceeded,
            KiroRuntimeFailureClass::Throttling,
        ] {
            assert!(matches!(
                kiro_error_disposition(&failure(class)),
                KiroErrorDisposition::FailoverWithCooldown { .. }
            ));
        }
    }

    #[test]
    fn transient_service_failures_retry_then_fail_over() {
        for class in [
            KiroRuntimeFailureClass::ModelStream,
            KiroRuntimeFailureClass::ModelTimeout,
            KiroRuntimeFailureClass::ModelNotReady,
            KiroRuntimeFailureClass::ServiceUnavailable,
            KiroRuntimeFailureClass::InternalServer,
        ] {
            assert!(matches!(
                kiro_error_disposition(&failure(class)),
                KiroErrorDisposition::RetrySameAccountThenFailover { .. }
            ));
        }
    }

    #[test]
    fn deterministic_and_unknown_failures_are_not_retried() {
        for class in [KiroRuntimeFailureClass::Validation, KiroRuntimeFailureClass::Unknown] {
            assert_eq!(
                kiro_error_disposition(&failure(class)),
                KiroErrorDisposition::ReturnToClient
            );
        }
    }

    #[test]
    fn runtime_throttling_uses_configured_cooldown_without_changing_other_failures() {
        let failure = failure(KiroRuntimeFailureClass::Throttling);
        for seconds in [1, 30, 61, 900] {
            assert_eq!(
                kiro_error_disposition(&failure).fallback_cooldown(seconds),
                Some(Duration::from_secs(seconds))
            );
        }
        let mut quota = failure.clone();
        quota.class = KiroRuntimeFailureClass::QuotaExceeded;
        assert_eq!(
            kiro_error_disposition(&quota).fallback_cooldown(7),
            Some(QUOTA_EXCEEDED_COOLDOWN)
        );
        quota.class = KiroRuntimeFailureClass::Throttling;
        quota.message = "5-minute credit limit exceeded".into();
        assert_eq!(
            kiro_error_disposition(&quota).fallback_cooldown(7),
            Some(Duration::from_secs(300))
        );
        quota.retry_after_milliseconds = Some(2_500);
        assert_eq!(
            kiro_error_disposition(&quota).fallback_cooldown(7),
            Some(Duration::from_millis(2_500))
        );
    }

    #[test]
    fn provider_retry_hint_controls_bounded_failover_cooldown() {
        let mut failure = failure(KiroRuntimeFailureClass::Throttling);
        failure.retry_after_milliseconds = Some(1_250);
        assert_eq!(kiro_error_disposition(&failure), KiroErrorDisposition::FailoverWithCooldown {
            cooldown: Some(Duration::from_millis(1_250)),
        });

        failure.retry_after_milliseconds = Some(60 * 60 * 1_000);
        assert_eq!(kiro_error_disposition(&failure), KiroErrorDisposition::FailoverWithCooldown {
            cooldown: Some(MAX_RUNTIME_FAILURE_COOLDOWN),
        });
    }

    #[test]
    fn generation_retries_transient_capacity_and_throttling_but_not_quota() {
        for class in [KiroRuntimeFailureClass::ModelCapacity, KiroRuntimeFailureClass::Throttling] {
            let failure = failure(class);
            assert!(kiro_generation_error_disposition(&failure, 61).permits_same_account_retry());
            assert!(!kiro_error_disposition(&failure).permits_same_account_retry());
        }
        let mut quota = failure(KiroRuntimeFailureClass::Throttling);
        quota.message = "5-minute credit limit exceeded".into();
        assert!(!kiro_generation_error_disposition(&quota, 61).permits_same_account_retry());
        quota.class = KiroRuntimeFailureClass::QuotaExceeded;
        assert!(!kiro_generation_error_disposition(&quota, 61).permits_same_account_retry());
    }

    #[test]
    fn generation_honors_runtime_retry_hints_without_truncating_them() {
        let mut failure = failure(KiroRuntimeFailureClass::Throttling);
        failure.retry_after_milliseconds = Some(30_000);
        assert_eq!(kiro_runtime_failure_retry_delay(&failure), Some(Duration::from_secs(30)));
        failure.retry_after_milliseconds = Some(301_000);
        assert_eq!(kiro_runtime_failure_retry_delay(&failure), None);
    }
}
