#[cfg(feature = "cursor-providers")]
mod grok;
mod kiro;

use llm_access_core::{
    store::{FallbackConfig, ModerationFallbackTarget},
    usage::MODERATION_FALLBACK_TRIGGER_HEADER,
};
use serde_json::Value;

use super::*;

#[derive(Clone, Default)]
struct TargetFixture {
    calls: Arc<Mutex<Vec<(HeaderMap, serde_json::Value)>>>,
    first_status: u16,
    first_error: Option<String>,
    second_status: u16,
    malformed_review: bool,
    first_stream_error: u16,
    unsupported_tools: bool,
}

async fn target(
    State(fixture): State<TargetFixture>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Response {
    fixture
        .calls
        .lock()
        .expect("valid key fallback fixture")
        .push((headers.clone(), body.clone()));
    let model = body["model"].as_str().expect("valid key fallback fixture");
    if fixture.unsupported_tools {
        return llm_access_managed_protocol::anthropic::error::request_conversion_error(
            llm_access_managed_protocol::openai::responses_to_messages(&body)
                .expect_err("unsupported tool"),
        );
    }
    let status = if model == "grok-4.7" { fixture.first_status } else { fixture.second_status };
    if status >= 400 {
        return (
            StatusCode::from_u16(status).expect("valid key fallback fixture"),
            Json(json!({"error":{"message":if model == "grok-4.7" { fixture.first_error.as_deref().unwrap_or("fixture pool exhausted") } else { "fixture pool exhausted" }}})),
        )
            .into_response();
    }
    let review = headers
        .get(MODERATION_FALLBACK_TRIGGER_HEADER)
        .is_some_and(|value| value == "key_route_review");
    let text = if review && !fixture.malformed_review {
        json!({"outcome":"allow", "risk_level":"low", "policy_relevant_action":false,
            "suspicious_operational_context":false,"self_declared_safe_context":false,"rationale":"passive test quotation"}).to_string()
    } else {
        "hello".into()
    };
    let response = if body.get("messages").is_some() {
        json!({"id":"msg_test","type":"message","role":"assistant","model":model,
            "content":[{"type":"text","text":text}],"stop_reason":"end_turn","usage":{"input_tokens":11,"output_tokens":5}})
    } else {
        json!({"id":"resp_test","object":"response","status":"completed","model":model,
            "output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":text}]}],
            "usage":{"input_tokens":11,"output_tokens":5,"input_tokens_details":{"cached_tokens":3}}})
    };
    if body["stream"] == true {
        let mut events = format!(
            "event: response.output_text.delta\ndata: {}\n\nevent: response.completed\ndata: \
             {}\n\n",
            json!({"type":"response.output_text.delta","delta":text,"output_index":0,"content_index":0}),
            json!({"type":"response.completed","response":response})
        );
        if body.get("messages").is_some() {
            events = format!(
                "event: message_start\ndata: {}\n\nevent: content_block_start\ndata: {}\n\nevent: \
                 content_block_delta\ndata: {}\n\nevent: content_block_stop\ndata: {}\n\nevent: \
                 message_delta\ndata: {}\n\nevent: message_stop\ndata: {}\n\n",
                json!({"type":"message_start","message":{"id":"msg_test","type":"message","role":"assistant","model":model,"content":[],"usage":{"input_tokens":11,"output_tokens":0}}}),
                json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
                json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
                json!({"type":"content_block_stop","index":0}),
                json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}),
                json!({"type":"message_stop"})
            );
        }
        if model == "grok-4.7" && fixture.first_stream_error > 0 {
            let split = if body.get("messages").is_some() {
                "event: content_block_stop"
            } else {
                "event: response.completed"
            };
            events.truncate(events.find(split).expect("terminal frame"));
            let code = match fixture.first_stream_error {
                429 => "rate_limit_error",
                503 => "overloaded_error",
                _ => "api_error",
            };
            events.push_str(&format!("event: error\ndata: {}\n\n", json!({"type":"error","error":{"type":code,"message":"fallback mid-stream failure"}})));
        }
        ([(header::CONTENT_TYPE, "text/event-stream")], events).into_response()
    } else {
        Json(response).into_response()
    }
}

async fn setup(
    fixture: TargetFixture,
) -> (super::super::ProviderState, Arc<RecordingControlStore>, tokio::task::JoinHandle<()>) {
    setup_with_reasoning_mode(fixture, llm_access_core::store::KeyReasoningMode::Default).await
}

async fn setup_with_reasoning_mode(
    fixture: TargetFixture,
    reasoning_mode: llm_access_core::store::KeyReasoningMode,
) -> (super::super::ProviderState, Arc<RecordingControlStore>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("valid key fallback fixture");
    let base = format!("http://{}", listener.local_addr().expect("valid key fallback fixture"));
    let app = Router::new()
        .route("/v1/responses", post(target))
        .route("/v1/messages", post(target))
        .with_state(fixture);
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("valid key fallback fixture");
    });
    let store = Arc::new(RecordingControlStore {
        reasoning_mode,
        ..Default::default()
    });
    store
        .fallback
        .lock()
        .expect("valid key fallback fixture")
        .enabled = true;
    store.fallback.lock().expect("test policy").targets.push(
        llm_access_core::store::FallbackTarget {
            provider_type: "cursor".into(),
            model: "grok-4.6".into(),
        },
    );
    let mut state = super::super::ProviderState::new_with_config_store(
        store.clone(),
        Arc::new(EmptyProviderRouteStore),
        Arc::new(StaticAdminConfigStore {
            config: AdminRuntimeConfig {
                moderation_fallback_base_url: base.clone(),
                moderation_fallback_api_key: "cursor-secret".into(),
                moderation_fallback_additional_targets: vec![ModerationFallbackTarget {
                    provider_type: "cursor".into(),
                    base_url: base,
                    api_key: "secondary-secret".into(),
                    model: "grok-4.6".into(),
                }],
                ..Default::default()
            },
        }),
    );
    // No account, group, or admin key lookup is available.
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("valid key fallback fixture");
    state.set_moderation_gate(gate);
    (state, store, server)
}
