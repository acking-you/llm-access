//! Shared event relay for both inference protocols. Only HTTP errors from
//! CreateResponse need normalization before the existing retry classifier.

use axum::http::{header, Response, StatusCode};
use futures_util::{stream::BoxStream, StreamExt};
use llm_access_kiro::{canonical::Protocol, inference::Decoder, wire::Event};

pub(super) type EventStream = BoxStream<'static, anyhow::Result<Vec<Event>>>;

pub(super) enum BufferedTurn {
    Decoded(StatusCode, Vec<Event>),
    Pending(reqwest::Response),
}

impl BufferedTurn {
    pub(super) fn status(&self) -> StatusCode {
        match self {
            Self::Decoded(status, _) => *status,
            Self::Pending(response) => response.status(),
        }
    }
}

/// Keep partial frames in the decoder across the preflight timeout. Never
/// recreate an AWS frame, replay a prefix or fabricate completion at EOF.
pub(super) fn events(response: reqwest::Response, protocol: Protocol) -> EventStream {
    decode_events(response, protocol, None)
}

/// Bound wire bytes and the memory occupied by retained events together.
/// Large streaming responses are consumed incrementally and need no such cap.
pub(super) fn buffered_events(response: reqwest::Response, protocol: Protocol) -> EventStream {
    decode_events(response, protocol, Some(128 * 1024 * 1024))
}

fn charge(remaining: &mut Option<usize>, bytes: usize, events: &[Event]) -> anyhow::Result<()> {
    let Some(remaining) = remaining else { return Ok(()) };
    // SSE argument deltas inherit the id/name of an earlier event. These
    // strings can be much larger than the delta itself.
    let mut size = bytes.saturating_add(std::mem::size_of_val(events));
    for event in events {
        if let Event::ToolUse(call) = event {
            size = size
                .saturating_add(call.name.len())
                .saturating_add(call.tool_use_id.len());
        }
    }
    *remaining = remaining
        .checked_sub(size)
        .ok_or_else(|| anyhow::anyhow!("Kiro buffered response exceeds the memory budget"))?;
    Ok(())
}

fn decode_events(
    mut response: reqwest::Response,
    protocol: Protocol,
    mut remaining: Option<usize>,
) -> EventStream {
    let mut observer = response
        .extensions_mut()
        .remove::<super::upstream_protocol::ModelObserver>();
    let mut chunks = response.bytes_stream();
    async_stream::try_stream! {
        let mut decoder = Decoder::new(protocol);
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk?;
            charge(&mut remaining, chunk.len(), &[])?;
            let batch = decoder.push(&chunk)?;
            if let Some(observer) = &mut observer {
                observer.observe(&decoder, &batch);
            }
            charge(&mut remaining, 0, &batch)?;
            if !batch.is_empty() {
                yield batch;
            }
        }
        let tail = decoder.finish()?;
        if let Some(observer) = &mut observer {
            observer.observe(&decoder, &tail);
        }
        charge(&mut remaining, 0, &tail)?;
        if !tail.is_empty() {
            yield tail;
        }
    }
    .boxed()
}

pub(super) async fn normalize_error(
    response: reqwest::Response,
) -> anyhow::Result<reqwest::Response> {
    if response.status().is_success() {
        return Ok(response);
    }
    let status = response.status();
    let mut headers = response.headers().clone();
    headers.remove(header::CONTENT_LENGTH);
    headers.remove(header::CONTENT_ENCODING);
    headers.remove(header::TRANSFER_ENCODING);
    headers.insert(header::CONTENT_TYPE, header::HeaderValue::from_static("application/json"));
    let body = {
        let bytes = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let mut stream = response.bytes_stream();
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                let remaining = (1024 * 1024usize).saturating_sub(bytes.len());
                bytes.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
                if bytes.len() >= 1024 * 1024 {
                    break;
                }
            }
            Ok::<_, reqwest::Error>(bytes)
        })
        .await??;
        let mut original = serde_json::from_slice::<serde_json::Value>(&bytes)
            .unwrap_or_else(|_| serde_json::json!({"message":String::from_utf8_lossy(&bytes)}));
        let (_, mut normalized) =
            llm_access_kiro::responses::normalized_error(status.as_u16(), &original);
        // The wire decoder unwraps `error`. Preserve a sibling usage receipt
        // so an ambiguous failure cannot be retried as a pre-generation error.
        if original.get("error").is_some() && !original["usage"].is_null() {
            normalized["usage"] = original["usage"].take();
        }
        reqwest::Body::from(serde_json::to_vec(&normalized)?)
    };
    let mut adapted = Response::builder().status(status).body(body)?;
    *adapted.headers_mut() = headers;
    Ok(reqwest::Response::from(adapted))
}

/// A protocol-specific HTTP rejection before a turn or any client output.
/// A plain 400, a parameter error, policy decision or a failure inside an
/// accepted stream is not this condition. Do not infer a signature failure.
pub(super) fn sol_input_rejected(
    failure: &super::kiro_error::KiroRouteFailure,
    request: &llm_access_kiro::canonical::Compiled,
) -> bool {
    failure.status == StatusCode::BAD_REQUEST
        && matches!(failure.kind, super::kiro_error::KiroRouteFailureKind::Fatal)
        && failure.runtime_failure.is_none()
        && !failure.auth_refresh_failure
        && request.plan().conversation.model == super::review_pool::SOL_MODEL
        && match request.plan().protocol {
            Protocol::Responses => bedrock_input_rejected(&failure.body),
            Protocol::Generate => generate_input_rejected(&failure.body),
        }
}

/// Generate returns a bare pair, without a CreateResponse error code. Require
/// that exact object. A receipt, parameter, duplicate or unknown field makes
/// the result ambiguous, so it must not change billing or permit a retry.
fn generate_input_rejected(body: &[u8]) -> bool {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Rejection<'a> {
        reason: &'a str,
        message: &'a str,
    }

    body.len() <= 512
        && body.trim_ascii_start().starts_with(b"{")
        && matches!(
            serde_json::from_slice::<Rejection<'_>>(body),
            Ok(Rejection {
                reason: "REQUEST_BODY_INVALID",
                message: "Improperly formed request.",
            })
        )
}

fn bedrock_input_rejected(body: &[u8]) -> bool {
    if body.len() > 16 * 1024 {
        return false;
    }
    let Ok(root) = serde_json::from_slice::<serde_json::Value>(body) else { return false };
    let error = &root["createResponseError"];
    root["__type"] == "ValidationException"
        && matches!(
            root["reason"].as_str(),
            Some("REQUEST_BODY_INVALID" | "AWS Bedrock:request_body_invalid")
        )
        && error["type"] == "invalid_request"
        // Classification runs before kiro_usage rebrands the error for display.
        && matches!(
            error["code"].as_str(),
            Some("kiro:request_body_invalid" | "AWS Bedrock:request_body_invalid")
        )
        && error["param"].is_null()
        && error["message"] == "Improperly formed request."
        && error["usage"].is_null()
        && root["usage"].is_null()
}

/// Restrict the alternate-account trial to a paired client tool continuation.
/// The original validated IR, tool IDs and previous signatures stay intact.
pub(super) fn paired_continuation(turn: &llm_access_kiro::canonical::Conversation) -> bool {
    use llm_access_kiro::canonical::{AssistantPart, Turn, UserPart};
    let Some(Turn::Assistant(last)) = turn.history.last() else { return false };
    let mut calls = std::collections::HashSet::new();
    for part in &last.parts {
        if let AssistantPart::Call(call) = part {
            if call.tool_use_id.is_empty() || !calls.insert(call.tool_use_id.as_str()) {
                return false;
            }
        }
    }
    if calls.is_empty() {
        return false;
    }
    for part in &turn.current {
        if let UserPart::Output(reply) = part {
            if !calls.remove(reply.id.as_str()) {
                return false;
            }
        }
    }
    calls.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generate_rejection_is_exact_and_distinct_from_create_response() {
        let valid = br#" {"message":"Improperly formed request.","reason":"REQUEST_BODY_INVALID"}"#;
        assert!(generate_input_rejected(valid));
        assert!(!bedrock_input_rejected(valid));
        for field in ["usage", "error", "param", "createResponseError", "__type", "details"] {
            let mut body: serde_json::Value = serde_json::from_slice(valid).expect("fixture");
            body[field] = serde_json::json!({"input_tokens":32});
            assert!(!generate_input_rejected(body.to_string().as_bytes()));
        }
        for invalid in [
            "Improperly formed request.",
            r#"{"message":"Improperly formed request.","reason":"CONTENT_FILTER"}"#,
            r#"{"reason":"REQUEST_BODY_INVALID","message":"Invalid tools[0]"}"#,
            r#"{"reason":"LIMIT","message":"Improperly formed request.","reason":"REQUEST_BODY_INVALID"}"#,
            r#"["REQUEST_BODY_INVALID","Improperly formed request."]"#,
        ] {
            assert!(!generate_input_rejected(invalid.as_bytes()));
        }
        assert!(!generate_input_rejected(&[&[b' '; 512][..], valid].concat()));
    }

    #[test]
    fn sol_rejection_requires_the_specific_unparameterized_envelope() {
        let error = serde_json::json!({"error": {
            "code":"kiro:request_body_invalid", "type":"invalid_request",
            "param":null, "message":"Improperly formed request."
        }});
        let (_, mut body) = llm_access_kiro::responses::normalized_error(400, &error);
        assert_eq!(body["reason"], "REQUEST_BODY_INVALID");
        assert!(bedrock_input_rejected(body.to_string().as_bytes()));
        let displayed = super::super::kiro_error::rebrand_kiro_for_user(&body.to_string());
        assert!(displayed.contains("AWS Bedrock:request_body_invalid"));
        assert!(bedrock_input_rejected(displayed.as_bytes()));
        for (ptr, value) in [
            ("/createResponseError/code", "invalid_function_parameters"),
            ("/createResponseError/code", "other:request_body_invalid"),
            ("/createResponseError/message", "content policy"),
            ("/createResponseError/type", "server_error"),
            ("/createResponseError/param", "tools[0]"),
            ("/reason", "MODEL_REQUIRES_USER_OPT_IN"),
            ("/__type", "AccessDeniedException"),
        ] {
            let mut changed = body.clone();
            *changed.pointer_mut(ptr).expect("field") = serde_json::json!(value);
            assert!(!bedrock_input_rejected(changed.to_string().as_bytes()));
        }
        body["usage"] = serde_json::json!({"output_tokens":2});
        assert!(!bedrock_input_rejected(body.to_string().as_bytes()));
        assert!(!bedrock_input_rejected(b"Improperly formed request."));
    }

    #[tokio::test]
    async fn sol_error_adapter_preserves_usage_inside_and_outside_the_error() {
        for source in ["outer", "inner"] {
            let mut body = serde_json::json!({"error":{
                "type":"invalid_request","code":"kiro:request_body_invalid",
                "message":"Improperly formed request.","param":null
            }});
            let target = if source == "outer" { &mut body } else { &mut body["error"] };
            target["usage"] = serde_json::json!({"output_tokens":1});
            let response = Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(reqwest::Body::from(body.to_string()))
                .expect("fixture");
            let adapted = normalize_error(response.into())
                .await
                .expect("normalize error");
            let bytes = adapted.bytes().await.expect("read error");
            assert!(!bedrock_input_rejected(&bytes), "{source}");
        }
    }

    #[tokio::test]
    async fn buffered_limit_counts_events_and_eof_without_limiting_streaming() {
        let sse = r#"data: {"type":"response.completed","response":{}}"#;
        let response = || reqwest::Response::from(Response::new(reqwest::Body::from(sse)));
        for limit in [sse.len() - 1, sse.len()] {
            let mut limited = decode_events(response(), Protocol::Responses, Some(limit));
            let err = limited.next().await.expect("result").expect_err("budget");
            assert!(err.to_string().contains("memory budget"));
        }
        let mut stream = events(response(), Protocol::Responses);
        assert!(matches!(&stream.next().await.expect("result").expect("event")[..], [
            Event::Metadata(_)
        ]));
    }

    #[tokio::test]
    async fn adapter_preserves_request_id_usage_and_normalizes_http_errors() {
        let upstream = reqwest::Response::from(
            Response::builder()
                .header("x-amzn-requestid", "req-1")
                .body(reqwest::Body::from(format!("data: {}\n\ndata: {}\n\n",
                    serde_json::json!({"type":"response.output_text.delta","delta":"hi"}),
                    serde_json::json!({"type":"response.completed","response":{"usage":{"kiro:credits":{"value":0.5}}}}))))
                .expect("valid fixture"),
        );
        let response = normalize_error(upstream).await.expect("valid fixture");
        assert_eq!(response.headers()["x-amzn-requestid"], "req-1");
        let mut stream = events(response, Protocol::Responses);
        let batch = stream.next().await.expect("events").expect("valid fixture");
        assert!(batch
            .iter()
            .any(|event| matches!(event, Event::Metering(m) if m.usage == Some(0.5))));
        assert!(stream.next().await.is_none());
        let upstream = reqwest::Response::from(
            Response::builder()
                .status(429)
                .header("retry-after", "3")
                .body(reqwest::Body::from(
                    r#"{"error":{"code":"rate_limit_exceeded","message":"slow down"}}"#,
                ))
                .expect("valid fixture"),
        );
        let response = normalize_error(upstream).await.expect("valid fixture");
        assert_eq!(response.status().as_u16(), 429);
        assert_eq!(response.headers()["retry-after"], "3");
        let error: serde_json::Value = response.json().await.expect("valid fixture");
        assert_eq!(error["reason"], "USER_REQUEST_RATE_EXCEEDED");
        assert_eq!(error["message"], "slow down");
    }
}
