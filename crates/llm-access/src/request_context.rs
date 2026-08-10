//! Request context and access logging middleware for standalone llm-access.

use std::{net::SocketAddr, time::Instant};

use axum::{
    extract::{connect_info::ConnectInfo, Request},
    http::{header::HeaderName, HeaderMap, HeaderValue},
    middleware::Next,
    response::Response,
};
use llm_access_support::request_ids::{read_or_generate_id, REQUEST_ID_HEADER, TRACE_ID_HEADER};
use tracing::Instrument;

const REQUEST_CONTEXT_ID_MAX_BYTES: usize = 256;

/// Bounded, non-secret request metadata available to audit-sensitive handlers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RequestAuditContext {
    pub(crate) request_id: String,
    pub(crate) trace_id: String,
    pub(crate) peer_addr: Option<SocketAddr>,
}

/// Attach stable request/trace ids and emit one access log line per request.
pub(crate) async fn request_context_middleware(mut request: Request, next: Next) -> Response {
    let request_id = bounded_request_id(
        request
            .headers()
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok()),
        "req",
    );
    let trace_id = bounded_request_id(
        request
            .headers()
            .get(TRACE_ID_HEADER)
            .and_then(|value| value.to_str().ok()),
        "trace",
    );
    let peer_addr = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|value| value.0);
    let remote_addr = peer_addr
        .map(|value| value.to_string())
        .unwrap_or_else(|| "-".to_string());
    request.extensions_mut().insert(RequestAuditContext {
        request_id: request_id.clone(),
        trace_id: trace_id.clone(),
        peer_addr,
    });

    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let started_at = Instant::now();

    let span = tracing::info_span!(
        "llm_access_http_request",
        request_id = %request_id,
        trace_id = %trace_id,
        method = %method,
        path = %path,
    );

    let mut response = next.run(request).instrument(span.clone()).await;

    set_response_header(
        response.headers_mut(),
        REQUEST_ID_HEADER,
        request_id.as_str(),
    );
    set_response_header(response.headers_mut(), TRACE_ID_HEADER, trace_id.as_str());

    tracing::info!(
        target: "staticflow_access",
        parent: &span,
        request_id = %request_id,
        trace_id = %trace_id,
        remote_addr = %remote_addr,
        method = %method,
        path = %path,
        status = response.status().as_u16(),
        elapsed_ms = started_at.elapsed().as_millis(),
        "llm-access access"
    );

    response
}

fn bounded_request_id(raw_value: Option<&str>, prefix: &str) -> String {
    let bounded = raw_value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .filter(|value| value.len() <= REQUEST_CONTEXT_ID_MAX_BYTES)
        .filter(|value| !value.chars().any(char::is_control));
    read_or_generate_id(bounded, prefix)
}

fn set_response_header(headers: &mut HeaderMap, header_name: &'static str, value: &str) {
    let Ok(header_value) = HeaderValue::from_str(value) else {
        return;
    };
    headers.insert(HeaderName::from_static(header_name), header_value);
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    use axum::{
        body::Body,
        extract::{connect_info::ConnectInfo, Extension},
        http::Request,
        middleware,
        routing::get,
        Router,
    };
    use tower::ServiceExt;

    use super::{bounded_request_id, request_context_middleware, RequestAuditContext};

    #[test]
    fn request_context_ids_are_bounded_and_reject_control_characters() {
        assert_eq!(bounded_request_id(Some(" request-1 "), "req"), "request-1");

        let overlong = "x".repeat(257);
        let generated = bounded_request_id(Some(&overlong), "req");
        assert!(generated.starts_with("req-"));
        assert!(generated.len() <= 256);

        let generated = bounded_request_id(Some("request\nsecret"), "req");
        assert!(generated.starts_with("req-"));
        assert!(!generated.contains("secret"));
    }

    #[tokio::test]
    async fn middleware_exposes_bounded_ids_and_socket_peer() {
        async fn capture(Extension(context): Extension<RequestAuditContext>) -> String {
            format!(
                "{}|{}|{}",
                context.request_id,
                context.trace_id,
                context.peer_addr.expect("peer")
            )
        }

        let app = Router::new()
            .route("/", get(capture))
            .layer(middleware::from_fn(request_context_middleware));
        let peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 32123);
        let mut request = Request::builder()
            .uri("/")
            .header("x-request-id", "req-explicit")
            .header("x-trace-id", "trace-explicit")
            .body(Body::empty())
            .expect("request");
        request.extensions_mut().insert(ConnectInfo(peer));

        let response = app.oneshot(request).await.expect("response");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        assert_eq!(
            String::from_utf8(body.to_vec()).expect("utf8"),
            format!("req-explicit|trace-explicit|{peer}")
        );
    }

    #[tokio::test]
    async fn middleware_uses_same_bounded_ids_for_audit_and_response() {
        async fn capture(Extension(context): Extension<RequestAuditContext>) -> String {
            format!("{}|{}", context.request_id, context.trace_id)
        }

        let app = Router::new()
            .route("/", get(capture))
            .layer(middleware::from_fn(request_context_middleware));
        let original_request_id = "x".repeat(257);
        let original_trace_id = "y".repeat(257);
        let request = Request::builder()
            .uri("/")
            .header("x-request-id", &original_request_id)
            .header("x-trace-id", &original_trace_id)
            .body(Body::empty())
            .expect("request");

        let response = app.oneshot(request).await.expect("response");
        let response_request_id = response
            .headers()
            .get("x-request-id")
            .and_then(|value| value.to_str().ok())
            .expect("response request id")
            .to_string();
        let response_trace_id = response
            .headers()
            .get("x-trace-id")
            .and_then(|value| value.to_str().ok())
            .expect("response trace id")
            .to_string();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let audit_ids = String::from_utf8(body.to_vec()).expect("utf8");
        let (audit_request_id, audit_trace_id) =
            audit_ids.split_once('|').expect("request and trace ids");

        assert_eq!(response_request_id, audit_request_id);
        assert_eq!(response_trace_id, audit_trace_id);
        assert!(audit_request_id.starts_with("req-"));
        assert!(audit_request_id.len() <= 256);
        assert!(audit_trace_id.starts_with("trace-"));
        assert!(audit_trace_id.len() <= 256);
    }
}
