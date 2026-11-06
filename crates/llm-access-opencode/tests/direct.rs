//! Direct System One wire contract and invalid-response tests.

use std::time::Duration;

use axum::{
    extract::Json,
    http::{HeaderMap, StatusCode},
    routing::post,
    Router,
};
use llm_access_opencode::{
    direct::DirectClient, Choice, ChoiceValue, ClientError, DecisionAnswer, DecisionInput,
    DecisionQuestion, DecisionRequest, Level, ModelRef,
};
use serde_json::{json, Value};

fn request() -> DecisionRequest {
    DecisionRequest {
        model: ModelRef {
            provider_id: "opencode".into(),
            id: "jev-test".into(),
            variant: None,
        },
        input: vec![DecisionInput::Text {
            text: "synthetic evidence".into(),
        }],
        questions: vec![
            DecisionQuestion::Choice {
                name: "kind".into(),
                instructions: "Choose".into(),
                choices: vec![
                    Choice {
                        value: ChoiceValue::String("first".into()),
                        description: Some("First choice".into()),
                    },
                    Choice {
                        value: ChoiceValue::Boolean(true),
                        description: None,
                    },
                ],
            },
            DecisionQuestion::Predicate {
                name: "predicate".into(),
                instructions: "Is it true?".into(),
            },
            DecisionQuestion::Score {
                name: "score".into(),
                instructions: "Score it".into(),
                levels: vec![
                    Level {
                        label: "low".into(),
                        description: None,
                    },
                    Level {
                        label: "high".into(),
                        description: Some("High level".into()),
                    },
                ],
            },
        ],
    }
}

#[tokio::test]
async fn maps_official_system_one_contract_and_preserves_usage() {
    let app = Router::new().route("/inference/systemone/v1/systemone", post(|headers: HeaderMap, Json(body): Json<Value>| async move {
        assert!(headers.get("authorization").is_some());
        assert_eq!(body["model"], "jev-test");
        assert_eq!(body["questions"]["predicate"]["type"], "noul");
        assert_eq!(body["questions"]["kind"]["criteria"]["first"], "First choice");
        assert_eq!(body["questions"]["score"]["criteria"][1], "high: High level");
        Json(json!({"model":"jev-test","answers":{
            "score":{"type":"score","score":0.7,"probabilities":{"1":0.7,"0":0.3},"confidence":0.7},
            "kind":{"type":"choice","choice":"true","probabilities":{"true":0.8,"first":0.2},"confidence":0.8},
            "predicate":{"type":"noul","noul":0.6}
        },"usage":{"input_tokens":150,"output_tokens":4,"cost":0.0},"id":"synthetic-response"}))
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let address = listener.local_addr().expect("address");
    let server = tokio::spawn(async move { axum::serve(listener, app).await.expect("server") });
    let client =
        DirectClient::new(&format!("http://{address}"), "test-only".into(), Duration::from_secs(3))
            .expect("client");
    let result = client.decide(&request()).await.expect("decision");
    assert!(matches!(&result.answers[0], DecisionAnswer::Choice {
        choice: ChoiceValue::Boolean(true),
        ..
    }));
    assert!(
        matches!(&result.answers[1], DecisionAnswer::Predicate { probability, .. } if *probability == 0.6)
    );
    assert!(matches!(&result.answers[2], DecisionAnswer::Score { score, .. } if *score == 0.7));
    assert_eq!(result.tokens.and_then(|value| value.input), Some(150.0));
    assert_eq!(result.cost, Some(0.0));
    server.abort();
}

#[tokio::test]
async fn rejects_unknown_answers_and_preserves_rate_limit_metadata() {
    let app = Router::new().route(
        "/inference/systemone/v1/systemone",
        post(|Json(body): Json<Value>| async move {
            if body["model"] == "rate-limited" {
                (
                    StatusCode::TOO_MANY_REQUESTS,
                    [("retry-after", "3")],
                    Json(json!({"error":"private detail"})),
                )
            } else {
                (
                    StatusCode::OK,
                    [("retry-after", "0")],
                    Json(json!({"model":"jev-test","answers":{}})),
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let address = listener.local_addr().expect("address");
    let server = tokio::spawn(async move { axum::serve(listener, app).await.expect("server") });
    let client =
        DirectClient::new(&format!("http://{address}"), "test-only".into(), Duration::from_secs(3))
            .expect("client");
    assert!(matches!(client.decide(&request()).await, Err(ClientError::InvalidResponse)));
    let mut limited = request();
    limited.model.id = "rate-limited".into();
    assert!(matches!(
        client.decide(&limited).await,
        Err(ClientError::Server {
            status: 429,
            retry_after_ms: Some(3000),
            ..
        })
    ));
    let mut collision = request();
    if let DecisionQuestion::Choice {
        choices, ..
    } = &mut collision.questions[0]
    {
        choices.push(Choice {
            value: ChoiceValue::String("true".into()),
            description: None,
        });
    }
    assert!(matches!(client.decide(&collision).await, Err(ClientError::InvalidRequest)));
    server.abort();
}
