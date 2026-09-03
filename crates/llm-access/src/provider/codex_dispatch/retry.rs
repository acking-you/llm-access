//! Per-account upstream retry policy.
//!
//! This is deliberately separate from account failover: a 503 is retried on
//! the same account first, while the outer dispatcher decides whether an
//! exhausted retry budget should cool down or fail over to another account.

use std::time::Instant;

use axum::http::StatusCode;
use serde_json::json;

use super::super::{
    errors::{codex_http_retry_delay, SameAccountRetryReason},
    usage_meta::{append_routing_diagnostic_event, send_upstream_request},
    ProviderUsageMetadata, RpmLimitRejection, RpmLimiter, RpmReservation,
};

const CODEX_HTTP_MAX_RETRIES: u64 = 4;

pub(in crate::provider) fn record_codex_overload_retry(
    meta: &mut ProviderUsageMetadata,
    attempt: u64,
    policy: &'static str,
) -> std::time::Duration {
    let delay = codex_http_retry_delay(attempt);
    meta.record_same_account_retry(SameAccountRetryReason::CodexServerOverloaded, delay);
    append_routing_diagnostic_event(
        meta,
        "codex_retry_events",
        json!({
            "reason": SameAccountRetryReason::CodexServerOverloaded.as_str(),
            "status": StatusCode::SERVICE_UNAVAILABLE.as_u16(),
            "attempt": attempt,
            "delay_ms": delay.as_millis().min(u128::from(u64::MAX)) as u64,
            "policy": policy,
        }),
    );
    delay
}

#[derive(Debug)]
pub(in crate::provider) enum CodexRequestSendError {
    Preparation(llm_access_codex::error::CodexGatewayError),
    Transport,
    Rpm(RpmLimitRejection),
}

pub(in crate::provider) struct CodexHttpRetryContext<'a> {
    pub(in crate::provider) meta: &'a mut ProviderUsageMetadata,
    pub(in crate::provider) rpm_limiter: &'a RpmLimiter,
    pub(in crate::provider) rpm_scope: &'a str,
    pub(in crate::provider) rpm_limit: u64,
}

/// Match codex-rs's transport policy for HTTP 503 overload responses.
///
/// The retry budget belongs to one account. Every retry re-reserves RPM and
/// emits a diagnostic event, so usage metrics can distinguish upstream 503s
/// from local account failover or cooldown decisions.
pub(in crate::provider) async fn send_codex_request_with_http_retries<F>(
    client: &reqwest::Client,
    initial_request: reqwest::RequestBuilder,
    mut retry_request: F,
    initial_reservation: RpmReservation,
    context: CodexHttpRetryContext<'_>,
) -> Result<reqwest::Response, CodexRequestSendError>
where
    F: FnMut() -> reqwest::RequestBuilder,
{
    let mut response =
        send_upstream_request(client, initial_request, context.meta, Some(initial_reservation))
            .await
            .map_err(|_| CodexRequestSendError::Transport)?;

    for attempt in 1..=CODEX_HTTP_MAX_RETRIES {
        if response.status() != StatusCode::SERVICE_UNAVAILABLE {
            return Ok(response);
        }

        // Drain the previous body before opening the next attempt so reqwest
        // can reuse the connection. Retry-After is intentionally ignored to
        // stay aligned with codex-rs's fixed overload retry policy.
        let _ = response.bytes().await;
        let delay = record_codex_overload_retry(context.meta, attempt, "codex_http_5xx");
        tokio::time::sleep(delay).await;
        let reservation = context
            .rpm_limiter
            .try_reserve(context.rpm_scope, context.rpm_limit, Instant::now())
            .map_err(CodexRequestSendError::Rpm)?;
        response = send_upstream_request(client, retry_request(), context.meta, Some(reservation))
            .await
            .map_err(|_| CodexRequestSendError::Transport)?;
    }

    Ok(response)
}
