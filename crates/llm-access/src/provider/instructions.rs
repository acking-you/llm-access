//! JSON ingress before provider selection and before fallback captures its
//! body.
use axum::{
    body::{Body, Bytes},
    http::{header, Method, Request},
};
use futures_util::StreamExt;
use llm_access_core::client_instructions::{self, Normalization};

use super::{
    codex_auth::normalized_codex_gateway_path, kiro_protocol::normalized_kiro_messages_path,
};

pub(super) fn supports(request: &Request<Body>) -> bool {
    request.method() == Method::POST
        && (normalized_kiro_messages_path(request.uri().path()).is_some()
            || matches!(
                normalized_codex_gateway_path(request.uri().path()).as_deref(),
                Some(
                    "/v1/messages"
                        | "/v1/chat/completions"
                        | "/v1/responses"
                        | "/v1/responses/compact"
                        | "/v1/guardian"
                        | "/v1/guardian-classifier"
                )
            ))
}

/// Retain the original only for Usage. Every dispatch sees `body` after
/// cleanup.
pub(super) async fn prepare(
    request: Request<Body>,
    limit: usize,
) -> (Request<Body>, Option<(Bytes, Normalization)>) {
    // The existing dispatcher owns size/transport errors and their Usage
    // records. Do not read a declared oversize body or turn its 400 into a 413.
    if super::declared_http_content_length(request.headers())
        .is_some_and(|length| length > limit as u64)
    {
        return (request, None);
    }
    let (mut parts, body) = request.into_parts();
    let mut stream = body.into_data_stream();
    let mut chunks = Vec::new();
    let mut length = 0usize;
    while let Some(chunk) = stream.next().await {
        let failed = match &chunk {
            Ok(bytes) => {
                length = length.saturating_add(bytes.len());
                false
            },
            Err(_) => true,
        };
        chunks.push(chunk);
        if failed || length > limit {
            // Replay the bounded prefix and unread remainder to the original
            // validator, including any body error. Never normalize an oversize
            // payload into one that could bypass the original limit.
            let body = Body::from_stream(futures_util::stream::iter(chunks).chain(stream));
            return (Request::from_parts(parts, body), None);
        }
    }
    let original = if chunks.len() == 1 {
        chunks
            .pop()
            .expect("one chunk")
            .expect("checked body error")
    } else {
        let mut bytes = Vec::with_capacity(length);
        for chunk in chunks {
            bytes.extend_from_slice(&chunk.expect("checked body error"));
        }
        Bytes::from(bytes)
    };
    // Existing endpoint validators keep ownership of malformed-JSON errors.
    let mut value = serde_json::from_slice::<serde_json::Value>(&original).ok();
    let normalization = value
        .as_mut()
        .map(client_instructions::normalize)
        .unwrap_or_default();
    let body = if normalization.changed() {
        let body = Bytes::from(
            serde_json::to_vec(value.as_ref().expect("parsed JSON")).expect("JSON value"),
        );
        parts
            .headers
            .insert(header::CONTENT_LENGTH, body.len().into());
        body
    } else {
        original.clone()
    };
    (Request::from_parts(parts, Body::from(body)), Some((original, normalization)))
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn retry_and_fallback_replay_the_normalized_body_while_audit_keeps_original() {
        let input = json!({"model":"claude-opus-4-6","system":"x-anthropic-billing-header: cch=volatile;\nKeep.","messages":[{"role":"user","content":"Hello"}]});
        let raw = Bytes::from(serde_json::to_vec(&input).expect("valid ingress fixture"));
        for path in [
            "/cc/v1/messages",
            "/api/kiro-gateway/v1/messages",
            "/api/codex-gateway/v1/responses",
            "/v1/chat/completions",
        ] {
            let request = Request::builder()
                .method("POST")
                .uri(path)
                .header(header::CONTENT_LENGTH, raw.len())
                .body(Body::from(raw.clone()))
                .expect("valid ingress fixture");
            assert!(supports(&request), "{path}");
            let (request, audit) = prepare(request, 8192).await;
            let (audit, report) = audit.expect("valid ingress fixture");
            assert_eq!(audit, raw);
            assert_eq!(report.stripped_client_billing_metadata_lines, 1);
            let (parts, body) = request.into_parts();
            let body = to_bytes(body, 8192).await.expect("valid ingress fixture");
            assert_eq!(parts.headers[header::CONTENT_LENGTH], body.len().to_string());
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&body).expect("valid ingress fixture")
                    ["system"],
                "Keep."
            );
            for _ in 0..3 {
                let (replay, audit) =
                    prepare(Request::from_parts(parts.clone(), Body::from(body.clone())), 8192)
                        .await;
                assert!(!audit.expect("valid ingress fixture").1.changed());
                assert_eq!(
                    to_bytes(replay.into_body(), 8192)
                        .await
                        .expect("valid ingress fixture"),
                    body
                );
            }
        }
    }

    #[tokio::test]
    async fn unchanged_invalid_and_non_inference_bodies_keep_existing_contracts() {
        for raw in ["{ broken", "{ \"messages\": [] }", "null"] {
            let (request, audit) = prepare(Request::new(Body::from(raw)), 8192).await;
            assert!(!audit.expect("valid ingress fixture").1.changed());
            assert_eq!(
                to_bytes(request.into_body(), 8192)
                    .await
                    .expect("valid ingress fixture"),
                raw
            );
        }
        for path in ["/v1/files", "/v1/realtime/calls", "/v1/images/edits", "/admin/keys"] {
            assert!(!supports(
                &Request::builder()
                    .method("POST")
                    .uri(path)
                    .body(Body::empty())
                    .expect("valid ingress fixture")
            ));
        }
        let (request, audit) = prepare(Request::new(Body::from("12345")), 4).await;
        assert!(audit.is_none());
        assert!(to_bytes(request.into_body(), 4).await.is_err());
        let unread = Body::from_stream(futures_util::stream::once(async {
            panic!("declared oversize body must stay unread");
            #[allow(unreachable_code, reason = "type the body stream that must never be polled")]
            Ok::<Bytes, std::io::Error>(Bytes::new())
        }));
        let request = Request::builder()
            .header(header::CONTENT_LENGTH, "50")
            .body(unread)
            .expect("valid ingress fixture");
        let (_, audit) = prepare(request, 4).await;
        assert!(audit.is_none());
        let body = Body::from_stream(futures_util::stream::iter([
            Ok(Bytes::from_static(b"prefix")),
            Err(std::io::Error::other("fixture reset")),
        ]));
        let (request, audit) = prepare(Request::new(body), 1024).await;
        assert!(audit.is_none());
        assert!(to_bytes(request.into_body(), 1024).await.is_err());
    }
}
