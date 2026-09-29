//! Request-body retention policy applied before usage queuing and journaling.

use llm_access_core::usage::UsageEvent;
use llm_access_support::sse::SseDecoder;
use serde::Deserialize;
use serde_json::Value;

/// Account credentials and balance failures do not depend on the prompt. Drop
/// every request-body copy before charging the queue, even when full logging
/// was enabled. Rate-limit and unavailable failures also drop response/error
/// bodies. Keep status, error reason, routing, timings and billing intact.
pub(crate) fn apply_request_body_retention(event: &mut UsageEvent) {
    // Rate limiting and service unavailability need status, reason and routing
    // metadata, not payload captures. This also applies when full logging or
    // review auditing was requested, and when no request body was captured.
    if matches!(event.status_code, 429 | 503) {
        clear_request_content(event);
        event.error_body = None;
        event.response_body = None;
        return;
    }
    if event.client_request_body_json.is_none()
        && event.upstream_request_body_json.is_none()
        && event.full_request_json.is_none()
        && event.last_message_content.is_none()
    {
        return;
    }
    if !omit_request_bodies(event) {
        return;
    }
    clear_request_content(event);
}

fn clear_request_content(event: &mut UsageEvent) {
    event.client_request_body_json = None;
    event.upstream_request_body_json = None;
    event.full_request_json = None;
    event.last_message_content = None;
}

fn omit_request_bodies(event: &UsageEvent) -> bool {
    // A successful fallback can still carry an earlier attempt's error. Do not
    // let that stale error change successful-request logging or review audits.
    if event.status_code < 400 && event.stream.stream_completed_cleanly != Some(false) {
        return false;
    }
    if event.session_blocked {
        return false;
    }
    if matches!(event.status_code, 401 | 402)
        || event.error_class.as_deref().is_some_and(is_account_failure)
    {
        return true;
    }
    // A 403 can be moderation. Only explicit machine codes identify its
    // credential/quota variants. Never search the request, free-form error text
    // or arbitrary JSON fields.
    [event.error_body.as_deref(), event.error_message.as_deref(), event.response_body.as_deref()]
        .into_iter()
        .flatten()
        .any(error_payload_is_account_failure)
}

fn is_account_failure(code: &str) -> bool {
    matches!(
        code,
        "authentication_error"
            | "invalid_api_key"
            | "invalid_token"
            | "token_expired"
            | "token_revoked"
            | "quota_exceeded"
            | "upstream_quota_exceeded"
            | "quota_exhausted"
            | "insufficient_quota"
            | "insufficient_user_quota"
            | "insufficient_balance"
            | "usage_limit_reached"
            | "usage_limit_exceeded"
            | "credit_balance_exhausted"
            | "organization_spend_limit_exceeded"
            | "project_spend_limit_exceeded"
            | "organization_usage_limit_exceeded"
    )
}

fn error_payload_is_account_failure(payload: &str) -> bool {
    // Ignore output, message and other potentially large fields while parsing.
    // Only the protocol's machine-code fields are needed for retention.
    #[derive(Deserialize)]
    struct ErrorEnvelope {
        code: Option<Value>,
        #[serde(rename = "type")]
        kind: Option<Value>,
        error: Option<Box<ErrorEnvelope>>,
        response: Option<Box<ErrorEnvelope>>,
    }

    fn json_is_account_failure(payload: &str) -> bool {
        let Ok(value) = serde_json::from_str::<ErrorEnvelope>(payload) else {
            return false;
        };
        let matched = [
            Some(&value),
            value.error.as_deref(),
            value
                .response
                .as_ref()
                .and_then(|response| response.error.as_deref()),
        ]
        .into_iter()
        .flatten()
        .flat_map(|error| [error.code.as_ref(), error.kind.as_ref()])
        .flatten()
        .filter_map(Value::as_str)
        .any(is_account_failure);
        matched
    }

    if payload.trim_start().starts_with('{') {
        return json_is_account_failure(payload);
    }
    // Managed streams retain their terminal error in the response capture.
    let mut decoder = SseDecoder::new(payload.len());
    for chunk in payload.as_bytes().chunks(8192) {
        let Ok(events) = decoder.push(chunk) else {
            return false;
        };
        if events
            .iter()
            .any(|event| json_is_account_failure(&event.data))
        {
            return true;
        }
    }
    decoder
        .finish_event()
        .ok()
        .flatten()
        .is_some_and(|event| json_is_account_failure(&event.data))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(status_code: i64, class: Option<&str>, error: Option<&str>) -> UsageEvent {
        UsageEvent {
            status_code,
            error_class: class.map(str::to_owned),
            error_body: error.map(str::to_owned),
            client_request_body_json: Some("client request".into()),
            upstream_request_body_json: Some("upstream request".into()),
            full_request_json: Some("full request".into()),
            last_message_content: Some("last message".into()),
            request_body_bytes: Some(42),
            billable_tokens: 17,
            routing_diagnostics_json: Some(r#"{"route":"custom"}"#.into()),
            ..UsageEvent::default()
        }
    }

    #[test]
    fn credentials_and_quota_drop_only_request_content() {
        for (status, class, error) in [
            (401, None, None),
            (402, None, None),
            (502, Some("quota_exceeded"), None),
            (502, Some("upstream_quota_exceeded"), None),
            (403, None, Some(r#"{"error":{"code":"insufficient_user_quota"}}"#)),
            (403, None, Some(r#"{"error":{"type":"authentication_error"}}"#)),
            (403, None, Some(r#"{"error":{"code":"insufficient_quota"}}"#)),
            (502, None, Some(r#"{"response":{"error":{"code":"usage_limit_reached"}}}"#)),
        ] {
            let mut record = event(status, class, error);
            let before = record.clone();
            apply_request_body_retention(&mut record);
            assert!(record.client_request_body_json.is_none(), "{status} {class:?} {error:?}");
            assert!(record.upstream_request_body_json.is_none());
            assert!(record.full_request_json.is_none());
            assert!(record.last_message_content.is_none());
            record.client_request_body_json = before.client_request_body_json.clone();
            record.upstream_request_body_json = before.upstream_request_body_json.clone();
            record.full_request_json = before.full_request_json.clone();
            record.last_message_content = before.last_message_content.clone();
            assert_eq!(
                serde_json::to_value(record).expect("retained event"),
                serde_json::to_value(before).expect("original event")
            );
        }
    }

    #[test]
    fn request_errors_moderation_unknown_limits_and_success_keep_details() {
        for (status, class, error) in [
            (200, Some("quota_exceeded"), None),
            (200, None, Some(r#"{"error":{"code":"invalid_api_key"}}"#)),
            (400, Some("context_window_exceeded"), None),
            (400, Some("invalid_request"), None),
            (403, Some("policy_violation"), Some(r#"{"error":{"code":"cyber_policy"}}"#)),
            (502, None, Some(r#"{"error":{"code":"server_is_overloaded"}}"#)),
            (403, None, Some(r#"{"error":{"message":"user text mentions invalid_api_key"}}"#)),
            (502, None, Some("invalid_api_key is mentioned in free text")),
            (403, None, Some(r#"{"request":{"code":"insufficient_quota"}}"#)),
        ] {
            let mut record = event(status, class, error);
            let before = serde_json::to_value(&record).expect("original event");
            apply_request_body_retention(&mut record);
            assert_eq!(serde_json::to_value(record).expect("retained event"), before);
        }
    }

    #[test]
    fn failed_managed_streams_use_structured_terminal_error() {
        let mut record = event(200, None, None);
        record.stream.stream_completed_cleanly = Some(false);
        record.response_body = Some(
            concat!(
                "event: response.failed\r\n",
                "data: {\"response\":{\"error\":\r\n",
                "data: {\"code\":\"insufficient_quota\"}}}\r\n\r\n",
                "data: [DONE]\r\n\r\n"
            )
            .into(),
        );
        apply_request_body_retention(&mut record);
        assert!(record.full_request_json.is_none());
        assert!(record.response_body.is_some());
    }

    #[test]
    fn blocked_sessions_keep_audit_details() {
        let mut record = event(401, None, None);
        record.session_blocked = true;
        apply_request_body_retention(&mut record);
        assert!(record.full_request_json.is_some());
    }

    #[test]
    fn rate_limit_and_unavailable_events_never_retain_payloads() {
        for status in [429, 503] {
            for requests_captured in [true, false] {
                let mut record = event(status, Some("retryable"), Some("raw error body"));
                record.error_message = Some("upstream temporarily unavailable".into());
                record.response_body = Some("raw response body".into());
                record.session_blocked = true;
                if !requests_captured {
                    clear_request_content(&mut record);
                }
                apply_request_body_retention(&mut record);
                assert!(record.client_request_body_json.is_none());
                assert!(record.upstream_request_body_json.is_none());
                assert!(record.full_request_json.is_none());
                assert!(record.last_message_content.is_none());
                assert!(record.error_body.is_none());
                assert!(record.response_body.is_none());
                assert_eq!(
                    record.error_message.as_deref(),
                    Some("upstream temporarily unavailable")
                );
                assert_eq!(record.billable_tokens, 17);
                assert_eq!(record.request_body_bytes, Some(42));
                assert_eq!(
                    record.routing_diagnostics_json.as_deref(),
                    Some(r#"{"route":"custom"}"#)
                );
            }
        }
    }
}
