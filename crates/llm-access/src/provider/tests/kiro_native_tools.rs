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

pub(super) struct LocalPeer {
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

fn reply(responses: bool, invalid: bool, structured: bool) -> Response {
    let name = if structured { "sf_emit_structured_output" } else { "fs_write" };
    let args = if structured {
        json!({"ok":true})
    } else if invalid {
        json!({"path":"x","file_path":"other","text":"private-value"})
    } else {
        json!({"path":"file_path-example","text":"content \n🚲"})
    }
    .to_string();
    tool_reply(responses, name, &args)
}

fn tool_reply(responses: bool, name: &str, args: &str) -> Response {
    if responses {
        let item = json!({"type":"function_call","id":"fc_1","call_id":"toolu_1","name":name,"arguments":args,"status":"completed"});
        let frames = [
            json!({"type":"response.output_item.added","output_index":0,"item":{"id":"fc_1","call_id":"toolu_1","type":"function_call","name":name}}),
            json!({"type":"response.function_call_arguments.delta","item_id":"fc_1","delta":&args[..3]}),
            json!({"type":"response.function_call_arguments.done","output_index":0,"arguments":args}),
            json!({"type":"response.output_item.done","item":item}),
            json!({"type":"response.completed","response":{"status":"requires_action","error":null,"output":[item],"usage":{"input_tokens":20,"output_tokens":15,"kiro:credits":{"value":0.1}}}}),
        ].map(|v|format!("data: {v}\n\n")).concat();
        ([(header::CONTENT_TYPE, "text/event-stream")], frames).into_response()
    } else {
        let frames = kiro_eventstream_body(vec![
            kiro_event_frame(
                "toolUseEvent",
                &json!({"toolUseId":"toolu_1","name":name,"input":&args[..3],"stop":false}),
            ),
            kiro_event_frame(
                "toolUseEvent",
                &json!({"toolUseId":"toolu_1","name":name,"input":&args[3..],"stop":true}),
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

fn parallel_search(invalid: bool) -> Response {
    let output = (0..8)
        .map(|i| {
            let (name, args) = match i % 3 {
                1 if invalid && i == 7 => {
                    ("file_search", json!({"query":"first","pattern":"conflict"}))
                },
                0 => ("read_file", json!({"path":format!("file-{i}")})),
                1 => ("file_search", json!({"query":format!("pattern-{i}"),"path":"src"})),
                _ => {
                    ("grep_search", json!({"query":format!("pattern-{i}"),"includePattern":"*.rs"}))
                },
            };
            json!({"type":"function_call","status":"completed","id":format!("fc_{i}"),
            "call_id":format!("toolu_search_{i}"),"name":name,"arguments":args.to_string()})
        })
        .collect::<Vec<_>>();
    let end = json!({"type":"response.completed","response":{"status":"requires_action",
        "error":null,"output":output,"usage":{"input_tokens":120,"output_tokens":275,"kiro:credits":{"value":0.25}}}});
    ([(header::CONTENT_TYPE, "text/event-stream")], format!("data: {end}\n\ndata: {end}\n\n"))
        .into_response()
}

pub(super) async fn peer(responses: bool, seen: Arc<Mutex<Vec<Value>>>) -> LocalPeer {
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
            if responses && body.to_string().contains("console-chat-fixture") {
                captured.lock().expect("capture").push(body);
                let frames = [
                    json!({"type":"response.output_text.delta","delta":"synthetic-answer"}),
                    json!({"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":12,"output_tokens":4,"kiro:credits":{"value":0.002}}}}),
                ];
                let data=frames.iter().map(|v| format!("data: {v}\n\n")).collect::<String>();
                return ([(header::CONTENT_TYPE,"text/event-stream")],data).into_response();
            }
            // Reply with the name actually advertised on this transport. Kiro
            // may shorten or sanitize a gateway-qualified Responses function.
            let custom = if responses {
                body.pointer("/tools/2/name")
            } else {
                body.pointer("/conversationState/currentMessage/userInputMessage/userInputMessageContext/tools/2/toolSpecification/name")
            };
            if let Some(name) = custom.and_then(Value::as_str).filter(|n| n.contains("client_fn_0")) {
                let response = tool_reply(responses, name, r#"{"payload":"ok-result"}"#);
                captured.lock().expect("capture").push(body);
                return response;
            }
            let invalid = body.to_string().contains("reject-test");
            let structured = body.to_string().contains("sf_emit_structured_output");
            let search = responses && body["tools"].as_array().is_some_and(|tools|
                tools.iter().any(|tool| tool["name"] == "grep_search"));
            captured.lock().expect("captured").push(body);
            if search {
                return parallel_search(invalid);
            }
            reply(responses, invalid, structured)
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

async fn send(path: &str, body: Value) -> (StatusCode, String, Value) {
    let (status, body, diag, _) = send_metered(path, body).await;
    (status, body, diag)
}

async fn send_metered(
    path: &str,
    body: Value,
) -> (StatusCode, String, Value, llm_access_core::usage::UsageEvent) {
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
    let mut usage = store.usage_events.lock().expect("events");
    assert_eq!(usage.len(), 1);
    let diag = serde_json::from_str(
        usage[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("json");
    (status, String::from_utf8(bytes.to_vec()).expect("utf8"), diag, usage.pop().expect("event"))
}

async fn call(stream: bool, client: bool, invalid: bool) -> (StatusCode, String, Value) {
    let prompt = if invalid { "reject-test" } else { "Produce a test file" };
    let tools = [
        tool("TaskCreate", &["subject", "description"], client),
        tool("Write", &["file_path", "content"], client),
        tool("Edit", &["file_path", "old_string", "new_string"], client),
    ];
    let sys = "You are Claude Code, Anthropic's official CLI for Claude.";
    if client {
        send(
            "/v1/responses",
            json!({"model":"claude-opus-5.5","instructions":sys,"tools":tools,"input":prompt,"store":false,"stream":stream,"max_output_tokens":256}),
        ).await
    } else {
        send(
            "/api/kiro-gateway/v1/messages",
            json!({"model":"claude-opus-5.5","system":sys,"max_tokens":256,"tools":tools,"messages":[{"role":"user","content":prompt}],"stream":stream}),
        ).await
    }
}

#[tokio::test]
async fn kiro_native_tools_restore_eight_dsh_search_calls_to_each_client_once() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    let captured = Arc::new(Mutex::new(Vec::new()));
    let _peer = peer(true, captured.clone()).await;
    for client in [false, true] {
        let mut tools = vec![
            tool("read", &["file_path"], client),
            tool("glob", &["pattern", "path"], client),
            tool("grep", &["pattern", "include", "path"], client),
            tool("pwsh", &["command", "description"], client),
            tool("web_fetch", &["url"], client),
            tool("plugin_manager", &["action"], client),
        ];
        for decl in &mut tools[1..3] {
            decl[if client { "parameters" } else { "input_schema" }]["required"] =
                json!(["pattern"]);
        }
        for stream in [false, true] {
            let (path, request) = if client {
                (
                    "/v1/responses",
                    json!({"model":"claude-opus-5.5","instructions":"Client role",
                    "input":"Inspect the sample","tools":tools,"stream":stream,"store":false,"max_output_tokens":1024}),
                )
            } else {
                (
                    "/api/kiro-gateway/v1/messages",
                    json!({"model":"claude-opus-5.5","system":"Client role",
                    "messages":[{"role":"user","content":"Inspect the sample"}],"tools":tools,"stream":stream,"max_tokens":1024}),
                )
            };
            let (status, body, diagnostics) = send(path, request).await;
            let wire = std::mem::take(&mut *captured.lock().expect("calls"));
            assert_eq!(wire.len(), 1, "{status} {body}");
            let harness = &diagnostics["harness"];
            assert_eq!(harness["id"], "dsh", "{harness}");
            assert_eq!(harness["kiro_tools"]["mapped"], 4);
            assert_eq!(harness["kiro_tools"]["mcp"], 2);
            assert!(wire[0].to_string().contains("mcp_client_pwsh"));
            assert!(wire[0].to_string().contains("mcp_client_plugin_manager"));
            assert_eq!(harness["kiro_tools"]["restored"], 8, "{harness} {body}");
            assert_eq!(diagnostics["protocol_attempts"][0]["response_terminal"]["calls"], 8);
            assert_eq!(status, StatusCode::OK);
            for name in
                ["read_file", "file_search", "grep_search", "includePattern", "requires_action"]
            {
                assert!(!body.contains(name), "{body}");
            }
            for field in ["file_path", "pattern", "include", "*.rs"] {
                assert!(body.contains(field), "{body}");
            }
            let calls: Vec<_> = if stream {
                body.lines()
                    .filter_map(|line| {
                        let event =
                            serde_json::from_str::<Value>(line.strip_prefix("data:")?.trim())
                                .ok()?;
                        match event["type"].as_str()? {
                            "content_block_start"
                                if event["content_block"]["type"] == "tool_use" =>
                            {
                                Some(event["content_block"].clone())
                            },
                            "response.output_item.done"
                                if event["item"]["type"] == "function_call" =>
                            {
                                Some(event["item"].clone())
                            },
                            _ => None,
                        }
                    })
                    .collect()
            } else {
                let response: Value = serde_json::from_str(&body).expect("client response");
                response[if client { "output" } else { "content" }]
                    .as_array()
                    .expect("items")
                    .iter()
                    .filter(|c| c["type"] == "function_call" || c["type"] == "tool_use")
                    .cloned()
                    .collect()
            };
            assert_eq!(calls.len(), 8, "{body}");
            for (i, call) in calls.iter().enumerate() {
                assert_eq!(
                    call[if client { "call_id" } else { "id" }],
                    format!("toolu_search_{i}")
                );
                assert_eq!(call["name"], ["read", "glob", "grep"][i % 3]);
            }
        }
    }
}

#[tokio::test]
async fn kiro_native_tools_bad_last_alias_withholds_the_group_but_preserves_metering() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    let captured = Arc::new(Mutex::new(Vec::new()));
    let _peer = peer(true, captured.clone()).await;
    for stream in [true, false] {
        let tools = [
            tool("read", &["file_path"], false),
            tool("glob", &["pattern", "path"], false),
            tool("grep", &["pattern", "include"], false),
            tool("plugin_manager", &["action"], false),
        ];
        let request = json!({"model":"claude-opus-5.5","max_tokens":1024,"stream":stream,
            "messages":[{"role":"user","content":"reject-test"}],"tools":tools});
        let (status, body, diagnostics, usage) =
            send_metered("/api/kiro-gateway/v1/messages", request).await;
        assert_eq!(std::mem::take(&mut *captured.lock().expect("calls")).len(), 1);
        let plan = &diagnostics["harness"]["kiro_tools"];
        assert_eq!(plan["failure"], "argument_name", "{plan}");
        assert!(
            !body.contains("toolu_search_") && !body.contains("pattern-"),
            "partial handoff, restored={} billed={} credits={:?}",
            plan["restored"],
            usage.output_tokens,
            usage.credit_usage
        );
        assert_eq!(plan["restored"], 0);
        assert!(status.is_server_error() || body.contains("error"), "{body}");
        assert_eq!(usage.output_tokens, 275);
        assert_eq!(usage.credit_usage.as_deref(), Some("0.25"));
        assert!(!usage.credit_usage_missing);
    }
}

#[tokio::test]
async fn kiro_structured_action_returns_json_without_exposing_a_client_call() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    let captured = Arc::new(Mutex::new(Vec::new()));
    let _peer = peer(true, captured.clone()).await;
    let schema = json!({"type":"object","properties":{"ok":{"type":"boolean"}},
        "required":["ok"],"additionalProperties":false});
    for stream in [true, false] {
        for (path, request) in [
            (
                "/api/kiro-gateway/v1/messages",
                json!({"model":"claude-opus-5.5","max_tokens":128,
                "messages":[{"role":"user","content":"Return the test status"}],"stream":stream,
                "output_config":{"format":{"type":"json_schema","schema":schema}}}),
            ),
            (
                "/v1/responses",
                json!({"model":"claude-opus-5.5","max_output_tokens":128,
                "input":"Return the test status","store":false,"stream":stream,
                "text":{"format":{"type":"json_schema","name":"result","schema":schema}}}),
            ),
        ] {
            let (status, body, diagnostics) = send(path, request).await;
            let wire = std::mem::take(&mut *captured.lock().expect("calls"));
            assert_eq!(wire.len(), 1, "{status} {body}");
            assert_eq!(wire[0]["tools"][0]["name"], "sf_emit_structured_output", "{wire:?}");
            assert_eq!(status, StatusCode::OK, "{body}");
            assert!(body.contains(r#"{\"ok\":true}"#), "{body}");
            for private in [
                "sf_emit_structured_output",
                "toolu_1",
                "requires_action",
                "tool_use",
                "function_call",
            ] {
                assert!(!body.contains(private), "{body}");
            }
            let end = &diagnostics["protocol_attempts"][0]["response_terminal"];
            assert_eq!(end["result"], "tools");
            assert_eq!(end["status"], "requires_action");
        }
    }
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
                        assert_eq!(end["status"], "requires_action");
                        assert_eq!(end["error"], "null");
                        assert_eq!(end["item_status"], "completed");
                        assert_eq!(end["calls"], 1);
                    } else {
                        assert!(end.is_null());
                    }
                    assert_eq!(receipt["mapped"], 2, "{status} {harness} {body}");
                    assert_eq!(receipt["mcp"], 1);
                    assert_eq!(receipt["policy"], "claude_builtin_mcp");
                    assert!(!receipt.to_string().contains("private-value"));
                    assert!(!body.contains("fs_write"), "{body}");
                    let wire = std::mem::take(&mut *captured.lock().expect("calls"));
                    assert_eq!(wire.len(), 1, "{status} {body}");
                    let wire = &wire[0];
                    assert!(wire.to_string().contains("mcp_client_taskcreate"));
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

#[tokio::test]
async fn unknown_kiro_catalog_needs_no_minimum_score_and_round_trips_without_rewriting() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    for responses in [false, true] {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let _peer = peer(responses, captured.clone()).await;
        for client in [false, true] {
            for (stream, six) in [(false, false), (false, true), (true, false), (true, true)] {
                let (source, field) =
                    if six { ("writeFile", "filePath") } else { ("Write", "file_path") };
                let mut tools = vec![tool(source, &[field, "content"], client)];
                if six {
                    tools.extend([
                        tool("readFile", &["filePath"], client),
                        tool("list_dir", &["path"], client),
                        tool("shell_command", &["command"], client),
                        tool("fileSearch", &["query"], client),
                        tool("webFetch", &["url"], client),
                    ]);
                }
                let system = "Preserve this project rule verbatim.";
                let (path, body) = if client {
                    (
                        "/v1/responses",
                        json!({"model":"claude-opus-5.5","instructions":system,"tools":tools,"input":"create a file","max_output_tokens":256,"stream":stream}),
                    )
                } else {
                    (
                        "/api/kiro-gateway/v1/messages",
                        json!({"model":"claude-opus-5.5","system":system,"tools":tools,"messages":[{"role":"user","content":"create a file"}],"max_tokens":256,"stream":stream}),
                    )
                };
                let (status, reply, diag) = send(path, body).await;
                assert_eq!(status, StatusCode::OK, "{reply} {diag}");
                let h = &diag["harness"];
                assert_eq!(h["id"], "unknown", "{h}");
                assert_eq!(h["unknown_policy"]["kiro_mapping"], "complete");
                assert_eq!(h["unknown_policy"]["blocked"], false);
                assert_eq!(h["kiro_tools"]["mapped"], tools.len());
                assert!(h["unknown_policy"].get("kiro_checks").is_none());
                assert_eq!(h["kiro_tools"]["restored"], 1);
                assert!(h["rewrite"].is_null());
                assert!(!h.to_string().contains(system));
                let calls = std::mem::take(&mut *captured.lock().expect("calls"));
                assert_eq!(calls.len(), 1);
                assert!(calls[0].to_string().contains(system), "{calls:?}");
                assert!(calls[0].to_string().contains("fs_write"));
                assert!(!reply.contains("fs_write") && !reply.contains("mcp__responses__"));
                if six {
                    for native in
                        ["read_file", "list_directory", "run_command", "file_search", "web_fetch"]
                    {
                        assert!(calls[0].to_string().contains(native), "{native}");
                    }
                }
                for part in [source, field, "toolu_1", "🚲"] {
                    assert!(reply.contains(part), "{reply}");
                }
            }
        }
    }
}

#[tokio::test]
async fn custom_catalog_preserves_client_calls_and_the_following_rules_across_both_transports() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    for responses in [false, true] {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let _peer = peer(responses, captured.clone()).await;
        for client in [false, true] {
            for stream in [false, true] {
                let mut tools = vec![
                    tool("writeFile", &["filePath", "content"], client),
                    tool("readFile", &["filePath"], client),
                ];
                for index in 0..18 {
                    tools.push(tool(&format!("client_fn_{index}"), &["payload"], client));
                }
                let (path, body) = if client {
                    (
                        "/v1/responses",
                        json!({
                            "model":"claude-opus-5.5","instructions":"fixture-base-instruction","tools":tools,"stream":stream,
                            "input":[{"role":"system","content":"fixture-project-appendix"},
                                {"role":"developer","content":"fixture-developer-rule"},
                                {"role":"user","content":"continue fixture"},
                                {"type":"function_call","name":"client_fn_0","call_id":"call_old","arguments":r#"{"payload":"before"}"#},
                                {"type":"function_call_output","call_id":"call_old","output":"fixture-result-ok"}],
                            "max_output_tokens":256
                        }),
                    )
                } else {
                    (
                        "/api/kiro-gateway/v1/messages",
                        json!({
                            "model":"claude-opus-5.5","system":[{"type":"text","text":"fixture-base-instruction"},{"type":"text","text":"fixture-project-appendix"}],
                            "tools":tools,"stream":stream,"messages":[{"role":"user","content":"continue fixture"},
                                {"role":"assistant","content":[{"type":"tool_use","name":"client_fn_0","id":"call_old","input":{"payload":"before"}}]},
                                {"role":"user","content":[{"type":"tool_result","tool_use_id":"call_old","content":"fixture-result-ok"}]}],
                            "max_tokens":256
                        }),
                    )
                };
                let (status, reply, diag) = send(path, body).await;
                assert_eq!(status, StatusCode::OK, "{reply} {diag}");
                let h = &diag["harness"];
                assert_eq!(h["id"], "unknown");
                assert_eq!(h["unknown_policy"]["kiro_mapping"], "custom", "{h}");
                assert_eq!(h["unknown_policy"]["kiro_custom"], 18);
                assert_eq!(h["unknown_policy"]["blocked"], false);
                assert_eq!(h["kiro_tools"]["mapped"], 2);
                assert_eq!(h["kiro_tools"]["mcp"], 18);
                assert_eq!(h["kiro_tools"]["mcp_restored"], 1, "{reply} {h}");
                assert!(h["kiro_tools"].get("custom").is_none());
                assert_eq!(
                    h["rewrite"]["path"],
                    if client { "/instructions" } else { "/system/0/text" }
                );
                let catalog = &diag["kiro_tool_catalog"];
                assert_eq!(catalog["total"], 20);
                assert_eq!(catalog["entries"][0], json!(["writeFile","builtin","fs_write"]));
                assert_eq!(catalog["entries"][2], json!(["client_fn_0","mcp","mcp_client_client_fn_0"]));
                assert!(!catalog.to_string().contains("payload"));
                assert!(!catalog.to_string().contains("fixture-result"));
                assert!(!h.to_string().contains("client_fn_"));
                assert!(!h.to_string().contains("fixture-base-instruction"));
                let requests = std::mem::take(&mut *captured.lock().expect("requests"));
                assert_eq!(requests.len(), 1);
                let wire = requests[0].to_string();
                assert!(!wire.contains("fixture-base-instruction"));
                assert!(wire.contains("Requested model: claude-opus-5.5"), "{wire}");
                assert!(wire.contains("fixture-project-appendix"));
                if client {
                    assert!(wire.contains("fixture-developer-rule"));
                }
                assert_eq!(wire.matches("fixture-result-ok").count(), 1);
                assert!(wire.matches("mcp_client_client_fn_0").count() >= 2);
                assert!(!wire.contains(r#""name":"client_fn_0""#));
                assert!(!reply.contains("mcp_client_"));
                assert!(
                    reply.contains("client_fn_0")
                        && reply.contains("ok-result")
                        && !reply.contains("mcp__responses__"),
                    "{reply}"
                );
            }
        }
    }
}

#[tokio::test]
async fn partial_catalog_and_incompatible_history_still_stop_before_review_or_dispatch() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    let calls = Arc::new(Mutex::new(Vec::new()));
    let _peer = peer(false, calls.clone()).await;
    let base = json!({"model":"claude-opus-5.5","max_tokens":256,"system":"private instruction",
        "messages":[{"role":"user","content":"do work"}],"tools":[tool("Write",&["file_path","content"],false)]});
    let mut partial = base.clone();
    partial["tools"].as_array_mut().expect("fixture").push(tool(
        "sf_emit_structured_output_shadow",
        &["cmd"],
        false,
    ));
    let mut pinned = base.clone();
    pinned["tool_choice"] = json!({"type":"tool","name":"Write"});
    let mut invalid = base.clone();
    invalid["tools"][0]["input_schema"]["required"] = json!(["file_path"]);
    let mut history = base;
    history["messages"] = json!([{"role":"assistant","content":[{"type":"tool_use","name":"Write","id":"t","input":{"text":"unrelated"}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":"result"}]}]);
    for (body, reason) in
        [(partial, "reserved"), (pinned, "pinned"), (invalid, "schema"), (history, "history")]
    {
        let (status, _, diag, event) = send_metered("/api/kiro-gateway/v1/messages", body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{diag}");
        assert!(!event.session_blocked);
        assert_eq!(diag["harness"]["unknown_policy"]["blocked"], true);
        let gate = &diag["harness"]["unknown_policy"];
        assert_eq!(gate["kiro_mapping"], reason, "{diag}");
        let blocker = match reason {
            "reserved" => json!({"position":2,"category":"other"}),
            "schema" => json!({"position":1,"category":"write"}),
            _ => serde_json::Value::Null,
        };
        assert_eq!(gate["kiro_blocker"], blocker);
        if reason == "reserved" {
            let contract = &gate["kiro_checks"]["issues"][0]["contract"];
            let signature = contract["signature"].as_str().expect("fingerprint");
            assert_eq!(signature.len(), 24);
            assert!(signature.bytes().all(|b| b.is_ascii_hexdigit()));
            assert_eq!(
                gate["kiro_checks"],
                json!({
                    "checked":2, "compatible":1,
                    "issues":[{"position":2,"category":"other","reason":"reserved","shape":"command",
                        "contract":{"fields":1,"required":1,"signature":signature}}]
                })
            );
        } else if matches!(reason, "history" | "pinned") {
            assert!(gate.get("kiro_checks").is_none());
        }
        assert!(diag["harness"]["kiro_tools"].is_null());
        assert!(!diag.to_string().contains("private instruction"));
        assert!(!diag
            .to_string()
            .contains("sf_emit_structured_output_shadow"));
    }
    assert!(calls.lock().expect("calls").is_empty());
}

#[tokio::test]
async fn two_unidentified_functions_keep_the_paired_client_result_across_both_transports() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    for responses in [false, true] {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let _peer = peer(responses, captured.clone()).await;
        for client in [false, true] {
            let tools = [
                tool("Write", &["file_path", "content"], client),
                tool("list_directory", &["path"], client),
            ];
            let prev = json!({"file_path":"previous","content":"prior content"});
            let system = "Keep the caller's project constraints.";
            let (path, body) = if client {
                (
                    "/v1/responses",
                    json!({"model":"claude-opus-5.5","instructions":system,"tools":tools,
                    "input":[{"role":"user","content":"use a tool"},
                      {"type":"function_call","name":"Write","call_id":"call_old","arguments":prev.to_string()},
                      {"type":"function_call_output","call_id":"call_old","output":"previously complete"}],
                    "max_output_tokens":256}),
                )
            } else {
                (
                    "/api/kiro-gateway/v1/messages",
                    json!({"model":"claude-opus-5.5","system":system,"tools":tools,
                    "messages":[{"role":"user","content":"use a tool"},
                      {"role":"assistant","content":[{"type":"tool_use","name":"Write","id":"call_old","input":prev}]},
                      {"role":"user","content":[{"type":"tool_result","tool_use_id":"call_old","content":"previously complete"}]}],
                    "max_tokens":256}),
                )
            };
            let (status, body, diag) = send(path, body).await;
            let h = &diag["harness"];
            assert_eq!(status, StatusCode::OK, "{body} {h}");
            assert_eq!(h["id"], "unknown", "{h}");
            assert_eq!(h["unknown_policy"]["kiro_mapping"], "complete");
            assert_eq!(h["kiro_tools"]["mapped"], 2);
            assert_eq!(h["kiro_tools"]["bindings"][0]["history"], 1, "{h}");
            assert_eq!(h["kiro_tools"]["restored"], 1);
            let calls = std::mem::take(&mut *captured.lock().expect("calls"));
            assert_eq!(calls.len(), 1);
            let wire = calls[0].to_string();
            for k in
                ["call_old", "fs_write", "prior content", "previously complete", "list_directory"]
            {
                assert!(wire.contains(k), "{wire}");
            }
            assert_eq!(wire.matches("previously complete").count(), 1);
            assert!(
                body.contains("Write") && !body.contains("fs_write") && !body.contains("call_old")
            );
        }
    }
}

#[tokio::test]
async fn console_chat_binds_key_before_dispatch_and_meters_real_stream_once() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    let captured = Arc::new(Mutex::new(Vec::new()));
    let _peer = peer(true, captured.clone()).await;
    let store = Arc::new(RecordingControlStore::default());
    let mut state = gateway::ProviderState::new(store.clone(), static_kiro_route_store());
    state.set_kiro_model_registry(Arc::new(
        crate::kiro_models::KiroModelRegistry::new(vec![], vec![
            crate::kiro_models::KiroUpstreamModel {
                model_id: "claude-opus-5.5".into(),
                display_name: "example".into(),
                created: 1_800_000_000,
            },
        ])
        .expect("registry"),
    ));
    let key = state
        .authenticate_bearer_secret("valid-secret")
        .await
        .expect("authenticate")
        .expect("known key");
    let choices = state.console_catalog(&key).await.expect("local models");
    assert!(choices["models"]
        .as_array()
        .expect("model list")
        .iter()
        .any(|m| m["id"] == "claude-opus-5.5"));
    let changed = crate::admin::chat::fixture_turn("wrong-key", "valid-secret");
    let response = gateway::provider_entry(state.clone(), changed).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert!(captured.lock().expect("capture").is_empty());
    for (i, (id, secret)) in [("key-kiro-usage", "valid-secret"), ("review-key", "review-secret")]
        .into_iter()
        .enumerate()
    {
        let response =
            gateway::provider_entry(state.clone(), crate::admin::chat::fixture_turn(id, secret))
                .await;
        let status = response.status();
        let usage = response.headers()["x-llm-usage-id"]
            .to_str()
            .expect("usage id")
            .to_string();
        let body = String::from_utf8(
            to_bytes(response.into_body(), 1024 * 1024)
                .await
                .expect("response bytes")
                .to_vec(),
        )
        .expect("text");
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(body.contains("synthetic-answer") && body.contains("message_stop"), "{body}");
        assert!(!body.contains(secret));
        wait_for_usage_event_count(&store, i + 1).await;
        let events = store.usage_events.lock().expect("events");
        let event = events
            .iter()
            .find(|event| event.event_id == usage)
            .expect("same usage receipt");
        assert_eq!(event.key_id, id);
        assert_eq!(event.status_code, 200);
        assert_eq!(events.len(), i + 1);
    }
    assert_eq!(captured.lock().expect("capture").len(), 2);
}
