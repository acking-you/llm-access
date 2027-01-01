//! Exercise both wire compilers, both client serializers and the final Usage
//! writer. No login or real tools are used by this peer.
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::*;
use crate::provider as gateway;

const ENDPOINTS: [&str; 3] = [
    "KIRO_UPSTREAM_BASE_URL",
    "KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL",
    "KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL",
];

struct LocalPeer {
    prior: [Option<std::ffi::OsString>; 3],
    server: tokio::task::JoinHandle<()>,
}

impl Drop for LocalPeer {
    fn drop(&mut self) {
        for (name, value) in ENDPOINTS.into_iter().zip(&self.prior) {
            if let Some(value) = value {
                std::env::set_var(name, value)
            } else {
                std::env::remove_var(name)
            }
        }
        self.server.abort();
        gateway::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    }
}

fn reply(responses: bool, invalid: bool) -> Response {
    let args = if invalid {
        json!({"path":"x","file_path":"other","text":"private-value"})
    } else {
        json!({"path":"file_path-example","text":"content \n🚲"})
    }
    .to_string();
    if responses {
        let item = json!({"type":"function_call","id":"fc_1","call_id":"toolu_1","name":"fs_write","arguments":args,"status":null});
        let frames = [
            json!({"type":"response.output_item.added","output_index":0,"item":{"id":"fc_1","call_id":"toolu_1","type":"function_call","name":"fs_write"}}),
            json!({"type":"response.function_call_arguments.delta","item_id":"fc_1","delta":&args[..3]}),
            json!({"type":"response.function_call_arguments.done","output_index":0,"arguments":args}),
            json!({"type":"response.output_item.done","item":item}),
            json!({"type":"response.completed","response":{"status":"completed","error":{},"output":[item],"usage":{"input_tokens":20,"output_tokens":15,"kiro:credits":{"value":0.1}}}}),
        ].map(|v|format!("data: {v}\n\n")).concat();
        ([(header::CONTENT_TYPE, "text/event-stream")], frames).into_response()
    } else {
        let frames = kiro_eventstream_body(vec![
            kiro_event_frame(
                "toolUseEvent",
                &json!({"toolUseId":"toolu_1","name":"fs_write","input":&args[..3],"stop":false}),
            ),
            kiro_event_frame(
                "toolUseEvent",
                &json!({"toolUseId":"toolu_1","name":"fs_write","input":&args[3..],"stop":true}),
            ),
            kiro_event_frame(
                "metadataEvent",
                &json!({"stopReason":"TOOL_USE","tokenUsage":{"uncachedInputTokens":20,"outputTokens":15}}),
            ),
            kiro_event_frame("meteringEvent", &json!({"usage":0.1})),
        ]);
        ([(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")], frames).into_response()
    }
}

async fn peer(responses: bool, seen: Arc<Mutex<Vec<Value>>>) -> LocalPeer {
    gateway::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let app = Router::new().fallback(move |request: Request<Body>| {
        let captured = Arc::clone(&seen);
        async move {
            let path = request.uri().path();
            if path == "/featureConfiguration" {
                let key = |name: &str| {
                    format!(
                        "{:x}",
                        Sha256::digest(format!("kiro-feature-config-key-salt-3e9b1d7a{name}"))
                    )
                };
                return Json(json!({"configuration":{
                    key("system_field_injection"):true,
                    key("create_response_api"):if responses {"create_response"}else{"disabled"}
                }}))
                .into_response();
            }
            if path == "/List-Available-Models" {
                return Json(json!({"models":[{"modelId":"claude-opus-5.5"}]})).into_response();
            }
            if path != if responses { "/v1/responses" } else { "/generateAssistantResponse" } {
                return StatusCode::NOT_FOUND.into_response();
            }
            let body: Value = serde_json::from_slice(
                &to_bytes(request.into_body(), 2 * 1024 * 1024)
                    .await
                    .expect("bytes"),
            )
            .expect("wire");
            let invalid = body.to_string().contains("reject-test");
            captured.lock().expect("captured").push(body);
            reply(responses, invalid)
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", listener.local_addr().expect("address"));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.expect("serve") });
    let prior = ENDPOINTS.map(std::env::var_os);
    for name in ENDPOINTS {
        std::env::set_var(name, &base);
    }
    LocalPeer {
        prior,
        server,
    }
}

fn tool(name: &str, keys: &[&str], responses: bool) -> Value {
    let props = keys
        .iter()
        .map(|s| ((*s).to_owned(), json!({"type":"string"})))
        .collect::<serde_json::Map<_, _>>();
    let schema =
        json!({"type":"object","properties":props,"required":keys,"additionalProperties":false});
    if responses {
        json!({"type":"function","name":name,"description":"Fixture","parameters":schema})
    } else {
        json!({"name":name,"description":"Fixture","input_schema":schema})
    }
}

async fn call(stream: bool, client: bool, invalid: bool) -> (StatusCode, String, Value) {
    let store = Arc::new(RecordingControlStore::default());
    let mut state = gateway::ProviderState::new(store.clone(), static_kiro_route_store());
    state.kiro_native_tools = true;
    state.block_unknown_with_system = true;
    state.set_kiro_model_registry(Arc::new(
        crate::kiro_models::KiroModelRegistry::new(vec![], vec![
            crate::kiro_models::KiroUpstreamModel {
                model_id: "claude-opus-5.5".into(),
                display_name: "claude-opus-5.5".into(),
                created: 1_800_000_000,
            },
        ])
        .expect("registry"),
    ));
    let prompt = if invalid { "reject-test" } else { "Produce a test file" };
    let tools = [
        tool("TaskCreate", &["subject", "description"], client),
        tool("Write", &["file_path", "content"], client),
        tool("Edit", &["file_path", "old_string", "new_string"], client),
    ];
    let sys = "You are Claude Code, Anthropic's official CLI for Claude.";
    let (path, body) = if client {
        (
            "/v1/responses",
            json!({"model":"claude-opus-5.5","instructions":sys,"tools":tools,"input":prompt,"store":false,"stream":stream,"max_output_tokens":256}),
        )
    } else {
        (
            "/api/kiro-gateway/v1/messages",
            json!({"model":"claude-opus-5.5","system":sys,"max_tokens":256,"tools":tools,"messages":[{"role":"user","content":prompt}],"stream":stream}),
        )
    };
    let response = gateway::provider_entry(
        state,
        Request::post(path)
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .expect("client"),
    )
    .await;
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024)
        .await
        .expect("body");
    wait_for_usage_event_count(&store, 1).await;
    let usage = store.usage_events.lock().expect("events");
    assert_eq!(usage.len(), 1);
    let diag = serde_json::from_str(
        usage[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("json");
    (status, String::from_utf8(bytes.to_vec()).expect("utf8"), diag)
}

#[tokio::test]
async fn kiro_native_tools_round_trip_in_both_protocols_without_changing_identity() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    for responses in [false, true] {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let _peer = peer(responses, captured.clone()).await;
        for client in [false, true] {
            for stream in [false, true] {
                for invalid in [false, true] {
                    let (status, body, diagnostics) = call(stream, client, invalid).await;
                    let harness = &diagnostics["harness"];
                    assert_eq!(harness["id"], "claude-code", "{status} {harness} {body}");
                    let receipt = &harness["kiro_tools"];
                    let sends = diagnostics["protocol_attempts"].as_array().expect("attempts");
                    assert_eq!(sends.len(), 1);
                    let end = &sends[0]["response_terminal"];
                    if responses {
                        // The decoder accepted the wire group. The client
                        // schema can still reject a colliding argument below.
                        assert_eq!(end["result"], "tools");
                        assert_eq!(end["error"], "empty");
                        assert_eq!(end["item_status"], "null");
                        assert_eq!(end["calls"], 1);
                    } else {
                        assert!(end.is_null());
                    }
                    assert_eq!(receipt["mapped"], 2, "{status} {harness} {body}");
                    assert_eq!(receipt["skipped"]["no_equivalent"], 1);
                    assert!(!receipt.to_string().contains("private-value"));
                    assert!(!body.contains("fs_write"), "{body}");
                    let wire = std::mem::take(&mut *captured.lock().expect("calls"));
                    assert_eq!(wire.len(), 1, "{status} {body}");
                    let wire = &wire[0];
                    assert!(!wire.to_string().contains("You are Claude Code"));
                    if !client {
                        assert!(wire.to_string().contains("use `str_replace` tool"));
                        assert!(wire.to_string().contains("`newStr` content"));
                    }
                    assert!(
                        wire.to_string()
                            .contains("Requested model: claude-opus-5.5"),
                        "{wire}"
                    );
                    let schema = if responses {
                        let t = &wire["tools"][1];
                        assert_eq!(t["name"], "fs_write", "{wire}");
                        &t["parameters"]
                    } else {
                        let t = &wire["conversationState"]["currentMessage"]["userInputMessage"]
                            ["userInputMessageContext"]["tools"][1]["toolSpecification"];
                        assert_eq!(t["name"], "fs_write", "{wire}");
                        &t["inputSchema"]["json"]
                    };
                    assert!(schema["properties"]["text"].is_object(), "{schema}");
                    assert!(schema["properties"]["file_path"].is_null());
                    if invalid {
                        assert_eq!(receipt["failure"], "argument_name", "{receipt} {body}");
                        assert_eq!(receipt["restored"], 0);
                        assert!(
                            !body.contains("private-value") && !body.contains("toolu_1"),
                            "{body}"
                        );
                        assert!(
                            status.is_server_error() || body.contains("error"),
                            "{status} {body}"
                        );
                    } else {
                        assert_eq!(status, StatusCode::OK, "{body}");
                        assert_eq!(receipt["restored"], 1, "{receipt} {body}");
                        assert_eq!(receipt["bindings"][0]["restored"], 1);
                        assert_eq!(receipt["bindings"][1]["restored"], 0);
                        assert!(receipt["failure"].is_null());
                        for part in ["Write", "file_path", "toolu_1", "🚲"] {
                            assert!(body.contains(part), "{part} {body}");
                        }
                    }
                }
            }
        }
    }
}
