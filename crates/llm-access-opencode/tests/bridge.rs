//! Bridge authentication, wire forwarding, and public-error tests.

use std::time::Duration;

use axum::{http::StatusCode, routing::post, Json, Router};
use llm_access_opencode::{
    direct::DirectClient,
    service::{self, Bridge},
};
use serde_json::{json, Value};

#[tokio::test]
async fn bridge_authenticates_before_parsing_and_hides_provider_errors() {
    let upstream = Router::new().route(
        "/inference/systemone/v1/systemone",
        post(|| async {
            (
                StatusCode::TOO_MANY_REQUESTS,
                [("retry-after", "3")],
                Json(json!({"error":"private upstream detail"})),
            )
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("upstream listener");
    let upstream_addr = listener.local_addr().expect("upstream address");
    let upstream_task =
        tokio::spawn(async move { axum::serve(listener, upstream).await.expect("upstream") });
    let client = DirectClient::new(
        &format!("http://{upstream_addr}"),
        "test-only".into(),
        Duration::from_secs(3),
    )
    .expect("client");
    let bridge = Bridge::direct(client, "bridge", "test-only").expect("bridge");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bridge listener");
    let address = listener.local_addr().expect("bridge address");
    let bridge_task = tokio::spawn(async move {
        axum::serve(listener, service::router(bridge))
            .await
            .expect("bridge")
    });
    let http = reqwest::Client::new();
    let url = format!("http://{address}/api/experimental/generate/decisions");
    let unauthorized = http
        .post(&url)
        .header("content-type", "application/json")
        .body("{")
        .send()
        .await
        .expect("response");
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    let malformed = http
        .post(&url)
        .basic_auth("bridge", Some("test-only"))
        .header("content-type", "application/json")
        .body("{")
        .send()
        .await
        .expect("response");
    assert_eq!(malformed.status(), StatusCode::BAD_REQUEST);
    let body: Value = malformed.json().await.expect("generic error");
    assert!(!body.to_string().contains("opencode"));
    let input = json!({"model":{"providerID":"opencode","id":"jev-test"},"input":[{"type":"text","text":"synthetic"}],"questions":[{"type":"choice","name":"kind","instructions":"Classify","choices":[{"value":"yes"}]}]});
    let limited = http
        .post(&url)
        .basic_auth("bridge", Some("test-only"))
        .json(&input)
        .send()
        .await
        .expect("response");
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        limited
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok()),
        Some("3")
    );
    let body: Value = limited.json().await.expect("generic error");
    assert!(!body.to_string().contains("private"));
    assert!(!body.to_string().contains("opencode"));
    bridge_task.abort();
    upstream_task.abort();
}
