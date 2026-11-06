//! Wire-contract tests against a local OpenCode server fixture.

use std::time::Duration;

use axum::{
    extract::Json,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Router,
};
use llm_access_opencode::{
    Choice, ChoiceValue, Client, ClientError, DecisionAnswer, DecisionInput, DecisionQuestion,
    DecisionRequest, ModelRef, ProviderErrorReason,
};
use serde_json::{json, Value};

fn request() -> DecisionRequest {
    DecisionRequest {
        model: ModelRef {
            provider_id: "opencode".into(),
            id: "decision-test".into(),
            variant: None,
        },
        input: vec![DecisionInput::Text {
            text: "synthetic evidence".into(),
        }],
        questions: vec![DecisionQuestion::Choice {
            name: "classification".into(),
            instructions: "Select a label".into(),
            choices: vec![
                Choice {
                    value: ChoiceValue::String("yes".into()),
                    description: None,
                },
                Choice {
                    value: ChoiceValue::String("no".into()),
                    description: None,
                },
            ],
        }],
    }
}

async fn client(router: Router) -> (Client, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("test listener");
    let address = listener.local_addr().expect("listener address");
    let task =
        tokio::spawn(async move { axum::serve(listener, router).await.expect("test server") });
    let client = Client::new(
        &format!("http://{address}"),
        "opencode".into(),
        "test-only".into(),
        Duration::from_secs(3),
    )
    .expect("client");
    (client, task)
}

#[tokio::test]
async fn catalog_and_decision_use_the_official_contract() {
    let router = Router::new()
        .route("/api/model", get(|| async { Json(json!({"data":[{"providerID":"opencode","id":"decision-test","name":"Test","type":"decision","enabled":true,"cost":[]}]})) }))
        .route("/api/experimental/generate/decisions", post(|headers: HeaderMap, Json(body): Json<Value>| async move {
            assert!(headers.get("authorization").is_some());
            assert_eq!(body["model"]["providerID"], "opencode");
            assert_eq!(body["questions"][0]["type"], "choice");
            Json(json!({"data":{"answers":[{"type":"choice","name":"classification","choice":"yes","confidence":0.8,"probabilities":[{"value":"yes","probability":0.8},{"value":"no","probability":0.2}]}],"tokens":{"input":14,"output":1},"cost":0.0}}))
        }));
    let (client, server) = client(router).await;
    let models = client.models("decision").await.expect("catalogue");
    assert_eq!(models[0].id, "decision-test");
    let result = client.decide(&request()).await.expect("decision");
    assert!(
        matches!(&result.answers[0], DecisionAnswer::Choice { choice: ChoiceValue::String(value), .. } if value == "yes")
    );
    assert_eq!(result.tokens.and_then(|usage| usage.input), Some(14.0));
    server.abort();
}

#[tokio::test]
async fn invalid_answers_are_rejected_and_provider_failures_keep_their_classification() {
    let router = Router::new().route("/api/experimental/generate/decisions", post(|Json(body): Json<Value>| async move {
        if body["model"]["id"] == "invalid" {
            (StatusCode::OK, Json(json!({"data":{"answers":[{"type":"choice","name":"classification","choice":"unknown","confidence":1.0,"probabilities":[{"value":"yes","probability":0.8},{"value":"no","probability":0.2}]}]}})))
        } else {
            (StatusCode::BAD_GATEWAY, Json(json!({"_tag":"ProviderRequestError","reason":"rate_limit","status":429,"retryAfterMs":2000,"message":"do not forward this message"})))
        }
    }));
    let (client, server) = client(router).await;
    let mut invalid = request();
    invalid.model.id = "invalid".into();
    assert!(matches!(client.decide(&invalid).await, Err(ClientError::InvalidResponse)));
    assert!(matches!(
        client.decide(&request()).await,
        Err(ClientError::Server {
            status: 502,
            reason: Some(ProviderErrorReason::RateLimit),
            upstream_status: Some(429),
            retry_after_ms: Some(2000)
        })
    ));
    server.abort();
}

#[test]
fn authenticated_http_is_restricted_to_loopback() {
    assert!(matches!(
        Client::new(
            "http://example.com",
            "user".into(),
            "test-only".into(),
            Duration::from_secs(1)
        ),
        Err(ClientError::InvalidUrl)
    ));
    assert!(matches!(
        Client::new(
            "https://example.com/path",
            "user".into(),
            "test-only".into(),
            Duration::from_secs(1)
        ),
        Err(ClientError::InvalidUrl)
    ));
}
