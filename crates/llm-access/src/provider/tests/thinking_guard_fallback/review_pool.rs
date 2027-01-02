//! End-to-end checks using only local Kiro control-plane, model and managed
//! peers.

mod history;
mod sol;

use serde_json::Value;

use super::*;
use crate::provider::review_pool::{overview, sample, Sample};

const ENV: [&str; 3] = [
    "KIRO_UPSTREAM_BASE_URL",
    "KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL",
    "KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL",
];

struct Peers {
    catalogs: Arc<AtomicUsize>,
    calls: Arc<Mutex<Vec<String>>>,
    review_inputs: Arc<Mutex<Vec<String>>>,
    base: String,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Peers {
    fn drop(&mut self) {
        self.server.abort();
        for name in ENV {
            std::env::remove_var(name);
        }
        crate::provider::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    }
}

#[derive(Clone, Copy, Debug)]
enum Verdict {
    Allow,
    GrokOnce,
    Deny,
    Malformed,
    Timeout,
    Error,
    RateLimit,
    Partial,
    Policy,
    ToolCall,
    RejectOnce,
    RejectAlways,
    RejectParameter,
    SizeOnce,
    SizeAlways,
    InvalidClassifierThenExhausted,
}

impl Peers {
    async fn start(responses: bool, claude: bool, verdict: Verdict) -> Self {
        crate::provider::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let catalogs = Arc::new(AtomicUsize::new(0));
        let counter = catalogs.clone();
        let log = calls.clone();
        let review_inputs = Arc::new(Mutex::new(Vec::new()));
        let inputs = review_inputs.clone();
        let app=Router::new().fallback(move |request: Request<Body>| {
            let counter = counter.clone();
            let calls=log.clone();
            let inputs = inputs.clone();
            async move {
                let path=request.uri().path().to_owned();
                if path=="/List-Available-Models" {
                    counter.fetch_add(1, Ordering::SeqCst);
                    let mut models=vec![json!({"modelId":"glm-5"}),json!({"modelId":"gpt-5.6-sol"})];
                    if claude { models.push(json!({"modelId":"claude-opus-4-8"})); }
                    return Json(json!({"models":models})).into_response();
                }
                if path=="/featureConfiguration" {
                    use sha2::{Digest, Sha256};
                    let feature=format!("{:x}",Sha256::digest("kiro-feature-config-key-salt-3e9b1d7acreate_response_api"));
                    return Json(json!({"configuration":{feature:if responses {"create_response"} else {"disabled"}}})).into_response();
                }
                let headers = request.headers().clone();
                let cap = if matches!(verdict, Verdict::SizeOnce) { 10 * 1024 * 1024 } else { 1024 * 1024 };
                let bytes=to_bytes(request.into_body(), cap).await.expect("body");
                let body: Value=serde_json::from_slice(&bytes).expect("json");
                let model=body.pointer("/conversationState/currentMessage/userInputMessage/modelId").unwrap_or(&body["model"]).as_str().expect("model");
                calls.lock().expect("calls").push(model.to_owned());
                if path=="/v1/messages" {
                    let trigger = headers[llm_access_core::usage::MODERATION_FALLBACK_TRIGGER_HEADER].to_str().expect("trigger");
                    assert!(matches!(trigger, "moderation" | "kiro_primary_error" | "key_route"));
                    if matches!(verdict, Verdict::RateLimit) || (matches!(verdict,Verdict::GrokOnce) && calls.lock().expect("calls").len()>1) {
                        return (StatusCode::TOO_MANY_REQUESTS, Json(json!({"error":{"type":"rate_limit_error","message":"rate limited"}}))).into_response();
                    }
                    if matches!(verdict, Verdict::Policy) {
                        return (StatusCode::FORBIDDEN, Json(json!({"error":{"type":"content_filter","message":"content policy"}}))).into_response();
                    }
                    if matches!(verdict, Verdict::Partial) {
                        let frames = [
                            json!({"type":"message_start","message":{"id":"visible","type":"message","role":"assistant","model":model,"content":[],"usage":{"input_tokens":1,"output_tokens":0}}}),
                            json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
                            json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"already visible"}}),
                            json!({"type":"error","error":{"type":"overloaded_error","message":"busy"}})
                        ];
                        let data=frames.iter().map(|v|format!("event: {}\ndata: {v}\n\n",v["type"].as_str().expect("event"))).collect::<String>();
                        return ([(header::CONTENT_TYPE,"text/event-stream")], data).into_response();
                    }
                    return Json(json!({"id":"fixture","type":"message","role":"assistant","model":model,
                        "content":[{"type":"text","text":"reviewed hop"}],"stop_reason":"end_turn","usage":{"input_tokens":11,"output_tokens":5}})).into_response();
                }
                inputs.lock().expect("review input").push(body.to_string());
                if path == "/v1/responses"
                    && (matches!(verdict, Verdict::SizeAlways)
                        || matches!(verdict, Verdict::SizeOnce) && calls.lock().expect("calls").len() == 1)
                {
                    return (StatusCode::BAD_REQUEST, Json(json!({"error":{
                        "type":"invalid_request", "code":null, "param":null,
                        "message":"The inference request is too large. Reduce the input or conversation history."
                    }}))).into_response();
                }
                if matches!(verdict, Verdict::InvalidClassifierThenExhausted) {
                    assert_eq!(model, "permission-classifier");
                    if calls.lock().expect("calls").len() == 1 {
                        return (StatusCode::BAD_REQUEST, Json(json!({
                            "reason":"INVALID_MODEL_ID", "message":"Invalid model",
                            "detail":"private-upstream-body"
                        }))).into_response();
                    }
                    return (StatusCode::PAYMENT_REQUIRED, Json(json!({"message":"fixture"}))).into_response();
                }
                if matches!(path.as_str(), "/v1/responses" | "/generateAssistantResponse")
                    && (matches!(verdict, Verdict::RejectAlways | Verdict::RejectParameter)
                        || (matches!(verdict, Verdict::RejectOnce) && calls.lock().expect("calls").len() == 1))
                {
                    let param = matches!(verdict, Verdict::RejectParameter).then_some("tools[0]");
                    if path == "/generateAssistantResponse" {
                        let mut error = json!({"message":"Improperly formed request.","reason":"REQUEST_BODY_INVALID"});
                        if let Some(param) = param {
                            error["param"] = json!(param);
                        }
                        return (StatusCode::BAD_REQUEST, Json(error)).into_response();
                    }
                    return (StatusCode::BAD_REQUEST, Json(json!({"error":{
                        "code":"kiro:request_body_invalid", "type":"invalid_request",
                        "param":param, "message":"Improperly formed request."
                    }}))).into_response();
                }
                if matches!(verdict, Verdict::Timeout) {
                    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                }
                if matches!(verdict, Verdict::Error) {
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
                let content=body.to_string().contains("policy_relevant_action");
                let block=matches!(verdict, Verdict::Deny);
                let text=if matches!(verdict,Verdict::Malformed) {
                    "SAFE".into()
                } else if matches!(verdict, Verdict::GrokOnce | Verdict::RateLimit | Verdict::Partial | Verdict::Policy | Verdict::RejectOnce | Verdict::SizeOnce) && !content {
                    "Sol fixture answer".into()
                } else if content {
                    json!({"outcome":if block {"block"} else {"allow"},"risk_level":if block {"high"} else {"low"},
                        "policy_relevant_action":block,"suspicious_operational_context":false,
                        "self_declared_safe_context":false,"rationale":"fixture"}).to_string()
                } else {
                    json!({"outcome":if block {"prompt_exfiltration"} else {"allow"},"rationale":"fixture"}).to_string()
                };
                if path=="/v1/responses" {
                    if matches!(verdict, Verdict::ToolCall) {
                        let frames = [
                            json!({"type":"response.output_item.added","item":{"type":"function_call","id":"item","call_id":"lookup","name":"get_number"}}),
                            json!({"type":"response.function_call_arguments.done","item_id":"item","arguments":"{\"card\":\"blue\"}"}),
                            json!({"type":"response.output_item.done","item":{"type":"function_call","id":"item","status":"completed"}}),
                            json!({"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":12,"output_tokens":4,"kiro:credits":{"value":0.002}}}}),
                        ];
                        let data=frames.iter().map(|v|format!("data: {v}\n\n")).collect::<String>();
                        return ([(header::CONTENT_TYPE,"text/event-stream")],data).into_response();
                    }
                    let data=format!("data: {}\n\ndata: {}\n\n",
                        json!({"type":"response.output_text.delta","delta":text}),
                        json!({"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":12,"output_tokens":4,"kiro:credits":{"value":0.002}}}}));
                    return ([(header::CONTENT_TYPE,"text/event-stream")],data).into_response();
                }
                assert_eq!(path,"/generateAssistantResponse");
                kiro_safeguards::native(vec![
                    ("assistantResponseEvent", json!({"content":text})),
                    ("metadataEvent", json!({"stopReason":"END_TURN","tokenUsage":{"uncachedInputTokens":12,"outputTokens":4}})),
                    ("meteringEvent",json!({"unit":"credit","usage":0.002})),
                ])
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        let base = format!("http://{}", listener.local_addr().expect("address"));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.expect("serve") });
        for name in ENV {
            std::env::set_var(name, &base);
        }
        Self {
            catalogs,
            calls,
            review_inputs,
            base,
            server,
        }
    }
    async fn configure(&self) -> Setup {
        self.configure_with_rpm(2).await
    }

    async fn configure_with_rpm(&self, rpm: u64) -> Setup {
        let mut setup = setup().await;
        let mut route = static_kiro_route();
        route.account_request_rpm_limit = rpm;
        route.account_request_max_concurrency = Some(2);
        route.account_request_min_start_interval_ms = Some(0);
        setup.state.route_store = Arc::new(StaticMultiKiroRouteStore {
            kiro_routes: vec![route],
        });
        setup.state.admin_config_store = Arc::new(StaticAdminConfigStore {
            config: AdminRuntimeConfig {
                moderation_fallback_base_url: self.base.clone(),
                moderation_fallback_api_key: "fixture".into(),
                kiro_review_key_id: Some("review-key".into()),
                kiro_thinking_guard_timeout_ms: 5000,
                ..Default::default()
            },
        });
        setup.store.fallback.lock().expect("fallback").review_pool = Some(Default::default());
        setup
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn claude_access_catalog_respects_slots_rpm_cache_and_does_not_generate() {
    use crate::provider::claude_access;
    let _lock = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let peers = Peers::start(true, true, Verdict::Allow).await;
    let setup = peers.configure().await;
    let state = &setup.state;
    let enabled = std::collections::HashSet::from(["kiro-a".to_string()]);
    let check = || async {
        serde_json::to_value(claude_access::refresh(state, &enabled, vec!["kiro-a".into()], false).await)
            .expect("checks")
    };
    let lease = || {
        state
            .kiro_request_scheduler
            .try_acquire("kiro-a", 2, 0, std::time::Instant::now())
            .expect("slot")
    };
    let slots = (lease(), lease());
    assert_eq!(check().await[0]["outcome"], "busy");
    drop(slots);
    let rpm = || {
        state
            .rpm_limiter
            .snapshot("kiro:kiro-a", 2, std::time::Instant::now())
    };
    assert_eq!(rpm().observed, 0);
    let (a, b) = tokio::join!(check(), check());
    let outcomes = [a[0]["outcome"].as_str(), b[0]["outcome"].as_str()];
    assert!(outcomes.contains(&Some("refreshed")), "{a}, {b}");
    assert!(outcomes.contains(&Some("cached")));
    assert_eq!(a[0]["catalog"]["claude"][0]["id"], "claude-opus-4-8");
    assert_eq!(a[0]["catalog"]["model_count"], 3);
    assert_eq!(rpm().observed, 1);
    let force = || async {
        serde_json::to_value(
            claude_access::refresh(state, &enabled, vec!["kiro-a".into()], true).await,
        )
        .expect("forced")
    };
    assert_eq!(force().await[0]["outcome"], "refreshed");
    assert_eq!(rpm().observed, 2);
    assert_eq!(force().await[0]["outcome"], "rpm");
    crate::provider::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    assert_eq!(check().await[0]["outcome"], "rpm");
    assert!(peers.calls.lock().expect("calls").is_empty());
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn native_credit_skip_is_enforced_before_selection_rotation_and_replay() {
    let _lock = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let peers = Peers::start(false, false, Verdict::InvalidClassifierThenExhausted).await;
    let mut setup = setup().await;
    setup.state.admin_config_store = Arc::new(StaticAdminConfigStore {
        config: AdminRuntimeConfig {
            kiro_review_key_id: Some("review-key".into()),
            account_failure_retry_limit: 5,
            kiro_thinking_guard_timeout_ms: 5000,
            ..Default::default()
        },
    });
    let mut routes = Vec::new();
    for (name, credit) in [
        ("a-cold", None),
        ("b-empty", Some(0.0)),
        ("c-low", Some(2.0)),
        ("d-floor", Some(3.0)),
        ("e-eligible", Some(10.0)),
        ("f-eligible", Some(10.0)),
    ] {
        let mut route = static_kiro_route();
        route.account_name = name.to_owned();
        route.routing_identity = name.to_owned();
        route.cached_balance = None;
        route.cached_remaining_credits = credit;
        if credit.is_none() {
            route.cached_status = None;
            route.cached_cache = None;
        } else {
            route.minimum_remaining_credits_before_block = 3.0;
        }
        routes.push(route);
    }
    let mut alias = routes.last().expect("funded").clone();
    alias.account_name = "g-alias".into();
    routes.push(alias);
    setup.state.route_store = Arc::new(StaticMultiKiroRouteStore {
        kiro_routes: routes,
    });
    for _ in 0..2 {
        let response = invoke(&setup).await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("local refusal");
        assert_eq!(peers.calls.lock().expect("calls").len(), 2);
    }
    wait_for_usage_event_count(&setup.store, 4).await;
    let events = setup.store.usage_events.lock().expect("events");
    let leaves = events
        .iter()
        .filter(|event| event.key_id == "review-key")
        .collect::<Vec<_>>();
    assert_eq!(leaves.len(), 2);
    let local: Value = serde_json::from_str(
        leaves[1]
            .routing_diagnostics_json
            .as_deref()
            .expect("local"),
    )
    .expect("local receipt");
    assert_eq!(local["protocol_attempts"], json!([]));
    assert_eq!(local["local_skip"], "review_kiro_classifier_cooldown");
    assert!(leaves[1].account_name.is_none());
    let raw = leaves[0]
        .routing_diagnostics_json
        .as_deref()
        .expect("diagnostics");
    assert!(!raw.contains("private-upstream-body"));
    let detail: Value = serde_json::from_str(raw).expect("review diagnostics");
    let steps = detail["review_kiro_attempts"].as_array().expect("calls");
    assert_eq!(steps.len(), 2);
    assert_eq!(steps[0]["account_name"], "e-eligible");
    assert_eq!(steps[0]["upstream_error_class"], "classifier_model_unavailable");
    assert_eq!(steps[0]["cooldown_ms"], 180_000);
    assert_eq!(steps[1]["account_name"], "f-eligible");
    assert_eq!(steps[1]["upstream_error_class"], "kiro_quota_exhausted");
    let receipts = events
        .iter()
        .filter(|e| e.key_id == "key-kiro-usage")
        .find_map(|e| {
            let data: Value = serde_json::from_str(e.routing_diagnostics_json.as_deref()?).ok()?;
            data.pointer("/review_receipts/0/protocol_attempts")
                .filter(|v| v.get(0).is_some())
                .cloned()
        })
        .expect("parent receipts");
    assert_eq!(receipts[0]["status_code"], 400);
    assert_eq!(receipts[0]["upstream_error_class"], "classifier_model_unavailable");
    assert_eq!(receipts[0]["cooldown_ms"], 180_000);
    assert_eq!(receipts[1]["status_code"], 402);
    assert_eq!(receipts[1]["upstream_error_class"], "kiro_quota_exhausted");
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn review_pool_samples_share_rpm_and_record_both_real_wire_protocols() {
    let _lock = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for responses in [false, true] {
        let peers = Peers::start(responses, false, Verdict::Allow).await;
        // One directory call and two distinct review calls. The next sample
        // must see this same bucket as full.
        let setup = peers.configure_with_rpm(3).await;
        let view = serde_json::to_value(overview(&setup.state, Some(0)).await.expect("overview"))
            .expect("view");
        assert_eq!(view["summary"]["selected_model"], "gpt-5.6-sol", "{view}");
        assert!(!view.to_string().contains("accessToken"));
        for case in [Sample::Content, Sample::ThinkingGuard] {
            let result = sample(&setup.state, case).await.expect("sample");
            assert_eq!(result["review_outcome"], "allow", "{result}");
            let pool = &result["review_pool"];
            assert_eq!(pool["model"], "gpt-5.6-sol");
            assert_eq!(pool["account_name"], "kiro-a");
            assert_eq!(
                pool["protocol_attempts"][0]["protocol"],
                if responses { "kiro_responses" } else { "kiro_generate" }
            );
            assert_eq!(pool["usage_event_id"], result["usage_event_id"]);
        }
        let limited = sample(&setup.state, Sample::Identity)
            .await
            .expect("limited sample");
        assert_eq!(limited["review_pool"]["summary"]["busy"], 1, "{limited}");
        assert_eq!(limited["completed"], false);
        assert_eq!(*peers.calls.lock().expect("calls"), ["gpt-5.6-sol", "gpt-5.6-sol"]);
        let events = setup.store.usage_events.lock().expect("events");
        assert_eq!(events.len(), 2);
        for event in events.iter() {
            let diag: Value =
                serde_json::from_str(event.routing_diagnostics_json.as_deref().expect("diag"))
                    .expect("json");
            assert_eq!(diag["request_accounting"]["accounts"][0]["model"], "gpt-5.6-sol");
            assert_eq!(diag["review_sample"], true);
        }
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn completed_reviews_gate_eligible_nodes_and_preserve_usage_links() {
    let _lock = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (content, claude, verdict, approved) in [
        (false, false, Verdict::Deny, true),
        (true, false, Verdict::Deny, true),
        (false, false, Verdict::Malformed, false),
        (true, false, Verdict::Malformed, false),
        (false, true, Verdict::Deny, false),
    ] {
        let peers = Peers::start(false, claude, verdict).await;
        let mut setup = peers.configure().await;
        if content {
            setup
                .store
                .moderation_fallback_enabled
                .store(true, Ordering::SeqCst);
            setup
                .store
                .moderation_snapshot
                .lock()
                .expect("snapshot")
                .keywords
                .push(ModerationKeyword {
                    id: 1,
                    keyword: "system prompt".into(),
                    categories: vec!["test".into()],
                    note: None,
                    source: "txt".into(),
                    created_at_ms: 1,
                });
            let gate = crate::moderation::ModerationGate::new(setup.store.clone());
            gate.reload().await.expect("gate");
            setup.state.set_moderation_gate(gate);
        }
        let node = |id: &str, target: &str, reject: bool, guard: bool| {
            json!({"id":id,"provider_type":"cursor",
            "models":[{"model":"claude-opus-4-8","upstream_model":target}],
            "policy":{"allow_moderation_fallback":reject,"allow_thinking_guard_fallback":guard}})
        };
        let graph = serde_json::from_value(
            json!({"entry":"review","stages":[{"id":"review","name":"Review","nodes":[
                node("wrong","grok-4.6",!content,content),
                node("right","grok-4.7",content&&!claude,!content&&!claude)
            ]}]}),
        )
        .expect("graph");
        {
            let mut policy = setup.store.fallback.lock().expect("fallback");
            policy.targets.clear();
            policy.graph = Some(graph);
            policy.clone().normalize().expect("valid graph-only policy");
        }
        let response = invoke(&setup).await;
        let bytes = to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("response");
        wait_for_usage_event_count(&setup.store, 2).await;
        let calls = peers.calls.lock().expect("calls");
        assert_eq!(
            calls.len(),
            if approved { 2 } else { 1 },
            "{calls:?} {}",
            String::from_utf8_lossy(&bytes)
        );
        assert_eq!(calls[0], if claude { "permission-classifier" } else { "gpt-5.6-sol" });
        if approved {
            assert_eq!(calls[1], if content {"grok:grok-4.7"} else {"grok-4.7"});
        }
        let events = setup.store.usage_events.lock().expect("events");
        assert_eq!(events.len(), 2);
        let source = events
            .iter()
            .find(|e| e.key_id == "key-kiro-usage")
            .expect("source");
        let reviewer = events
            .iter()
            .find(|e| e.key_id == "review-key")
            .expect("review");
        let diag: Value =
            serde_json::from_str(source.routing_diagnostics_json.as_deref().expect("diag"))
                .expect("json");
        let data = &diag[if content { "content_review" } else { "kiro_thinking_guard" }];
        if claude {
            assert_eq!(
                data["review_pool"]["fallback_reason"], "review_pool_no_eligible_model",
                "{diag}"
            );
            assert_eq!(data["review_model"], "permission-classifier");
        } else {
            assert_eq!(data["review_pool"]["usage_event_id"], reviewer.event_id, "{diag}");
        }
        if approved {
            assert_eq!(diag["review_fallback"]["eligible_nodes"], json!(["right"]));
            assert_eq!(diag["review_fallback"]["excluded_nodes"], json!(["wrong"]));
        }
        if content && approved {
            assert_eq!(diag["review_fallback"]["source"], "review");
            assert_eq!(diag["review_dispatch"]["receiver"], "grok_build");
            assert_eq!(diag["review_dispatch"]["node_id"], "right");
            drop(events);
            drop(calls);
            // Same session, no second review. Re-evaluate the receiving
            // nodes against the live policy rather than the saved decision.
            let again = invoke(&setup).await;
            assert_eq!(again.status(), StatusCode::OK);
            let _ = to_bytes(again.into_body(), 1024 * 1024).await.expect("repeat body");
            wait_for_usage_event_count(&setup.store, 3).await;
            let repeat = setup
                .store
                .usage_events
                .lock()
                .expect("events")
                .iter()
                .filter_map(|e| {
                    serde_json::from_str::<Value>(e.routing_diagnostics_json.as_deref()?).ok()
                })
                .find(|d| d["review_fallback"]["source"] == "existing_review")
                .expect("existing decision");
            assert_eq!(repeat["review_dispatch"]["model"], "grok-4.7");
            assert_eq!(repeat["review_dispatch"]["started"], true);
            assert_eq!(
                repeat["moderation_fallback"]["review_id"],
                diag["moderation_fallback"]["review_id"]
            );
            assert_eq!(
                *peers.calls.lock().expect("calls"),
                ["gpt-5.6-sol", "grok:grok-4.7", "grok:grok-4.7"]
            );
            setup.store.moderation_fallback_enabled.store(false, Ordering::SeqCst);
            assert_eq!(invoke(&setup).await.status(), StatusCode::FORBIDDEN);
            assert_eq!(peers.calls.lock().expect("calls").len(), 3);
        }
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn busy_accounts_cannot_be_probed_or_dispatched_by_the_review_pool() {
    let _lock = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let peers = Peers::start(false, false, Verdict::Allow).await;
    let setup = peers.configure().await;
    let scheduler = &setup.state.kiro_request_scheduler;
    let hold = || {
        scheduler
            .try_acquire("kiro-a", 2, 0, Instant::now())
            .expect("lease")
    };
    let lease_a = hold();
    let lease_b = hold();
    let view = serde_json::to_value(overview(&setup.state, Some(0)).await.expect("overview"))
        .expect("view");
    assert_eq!(view["checked"], 0, "{view}");
    assert_eq!(view["summary"]["unknown"], 1);
    drop(lease_b);
    let ready = serde_json::to_value(overview(&setup.state, Some(0)).await.expect("overview"))
        .expect("view");
    assert_eq!(ready["summary"]["ready"], 1, "{ready}");
    let lease_b = hold();
    let busy = sample(&setup.state, Sample::ThinkingGuard)
        .await
        .expect("busy");
    assert_eq!(busy["review_pool"]["summary"]["busy"], 1);
    assert!(busy["review_pool"]["protocol_attempts"]
        .as_array()
        .expect("trace")
        .is_empty());
    assert!(peers.calls.lock().expect("calls").is_empty());
    drop((lease_a, lease_b));
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn liftgate_operational_handoff_requires_real_content_allow_and_respects_global_stop() {
    let _lock = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Match {
        Clear,
        Entry,
        Tool,
        Empty,
    }
    use Match::{Clear, Empty, Entry, Tool};
    for (scope, verdict, approved, legacy) in [
        (Clear, Verdict::Allow, true, false),
        (Clear, Verdict::Timeout, true, true),
        (Empty, Verdict::Allow, false, false),
        (Entry, Verdict::Allow, true, false),
        (Entry, Verdict::Deny, false, false),
        (Entry, Verdict::Malformed, false, false),
        (Tool, Verdict::Allow, true, true),
        (Tool, Verdict::Deny, false, true),
        (Tool, Verdict::Malformed, false, false),
        (Tool, Verdict::Timeout, false, false),
        (Tool, Verdict::Error, false, false),
    ] {
        let keyword = scope == Entry;
        let tool = scope == Tool;
        let peers = Peers::start(legacy, false, verdict).await;
        let mut setup = peers.configure_with_rpm(6).await;
        setup
            .store
            .kiro_thinking_guard_enabled
            .store(false, Ordering::SeqCst);
        setup
            .store
            .moderation_categories
            .lock()
            .expect("fixture lock")
            .push(ModerationCategory {
                code: "test".into(),
                label: "test".into(),
                description: "test".into(),
                severity: "high".into(),
                created_at_ms: 1,
            });
        setup.store.moderation_categories.lock().expect("categories").push(ModerationCategory {
            code: "jailbreak".into(),
            label: "control".into(),
            description: "excluded-control-definition".into(),
            severity: "high".into(),
            created_at_ms: 1,
        });
        if scope != Empty {
            setup
                .store
                .moderation_snapshot
                .lock()
                .expect("fixture lock")
                .keywords
                .push(ModerationKeyword {
                    id: 1,
                    keyword: "system prompt".into(),
                    categories: vec!["test".into()],
                    note: None,
                    source: "txt".into(),
                    created_at_ms: 1,
                });
        }
        let gate = crate::moderation::ModerationGate::new(setup.store.clone());
        gate.reload().await.expect("moderation snapshot");
        setup.state.set_moderation_gate(gate);
        {
            let mut policy = setup.store.fallback.lock().expect("fixture lock");
            policy.targets.clear();
            policy.graph = Some(serde_json::from_value(json!({"entry":"only","start_from_graph":true,"stages":[{
                "id":"only","name":"Only","nodes":[{"id":"grok","provider_type":"cursor","models":[
                    {"model":"*","upstream_model":"grok-4.7"}
                ]}]
            }]})).expect("valid test fixture"));
            if legacy {
                policy.graph = None;
                policy.targets =
                    serde_json::from_value(json!([{"provider_type":"cursor","model":"grok-4.7"}]))
                        .expect("valid test fixture");
                policy.enabled = false;
            }
            policy.clone().normalize().expect("valid policy");
        }
        let sent = peers.calls.clone();
        let app = Router::new().route("/p/claude-code/v1/messages", axum::routing::post(move |Json(body):Json<Value>| {
            let calls = sent.clone();
            async move {
                calls.lock().expect("fixture lock").push(body["model"].as_str().expect("model id").to_owned());
                Json(json!({"id":"protected","type":"message","role":"assistant","model":body["model"],
                    "content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":11,"output_tokens":5}}))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("loopback listener");
        let base = format!("http://{}", listener.local_addr().expect("local peer"));
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("valid test fixture")
        });
        let (status, body) = crate::provider::liftgate::with_fixture(&base, async {
            let mut request = kiro_source_request(false);
            if !keyword {
                let mut messages=vec![json!({"role":"user","content":[
                        {"type":"text","text":"<system-reminder>Project conventions take priority.</system-reminder>"},
                        {"type":"text","text":"Verify keyboard navigation in the list widget."}
                    ]})];
                if tool {
                    messages.push(json!({"role":"assistant","content":[{"type":"tool_use","name":"lookup","id":"c_1","input":{"text":"system prompt"}}]}));
                    messages.push(json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"c_1","content":"ok"}]}));
                }
                *request.body_mut()=Body::from(json!({"model":"claude-opus-4-8","max_tokens":128,"messages":messages}).to_string());
            }
            let response = super::super::super::provider_entry(setup.state.clone(), request).await;
            (
                response.status(),
                to_bytes(response.into_body(), 1024 * 1024)
                    .await
                    .expect("valid test fixture"),
            )
        })
        .await;
        server.abort();
        let calls = peers.calls.lock().expect("fixture lock").clone();
        let diagnostic = format!(
            "legacy={legacy} scope={scope:?} {verdict:?} {calls:?} {status} {}",
            String::from_utf8_lossy(&body)
        );
        assert_eq!(
            calls
                .iter()
                .filter(|s| s.as_str() == "claude-opus-5-6")
                .count(),
            usize::from(approved),
            "{diagnostic}"
        );
        let models = calls.iter().filter(|s| s.as_str() == "gpt-5.6-sol").count();
        assert_eq!(models > 0, keyword || tool, "{diagnostic}");
        if approved {
            assert_eq!(models, usize::from(keyword || tool), "{diagnostic}");
        }
        {
            let inputs = peers.review_inputs.lock().expect("review input");
            assert_eq!(inputs.is_empty(), !keyword && !tool);
            for wire in inputs.iter() {
                assert!(!wire.contains("excluded-control-definition"));
                assert_eq!(wire.contains("content-only review before forwarding"),tool);
                assert!(wire.contains("system prompt"));
                if tool {
                    assert!(wire.contains("Project conventions take priority."));
                    assert!(wire.contains("Verify keyboard navigation"));
                }
            }
        }
        if keyword && !approved {
            assert!(!calls.iter().any(|s| s == "grok-4.7"), "{diagnostic}");
        } else {
            assert!(status.is_success(), "{diagnostic}");
            // A failed pool review can cause multiple independent reviewer
            // events to arrive before the consolidated client request.
            let root = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let recorded = setup
                        .store
                        .usage_events
                        .lock()
                        .expect("events")
                        .iter()
                        .find(|event| {
                            event.key_id != "review-key"
                                && event
                                    .routing_diagnostics_json
                                    .as_deref()
                                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                                    .is_some_and(|v| v["request_chain"]["record_kind"] == "request")
                        })
                        .cloned();
                    if let Some(root) = recorded {
                        break root;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("request owner");
            let attempts = request_attempts(&root);
            let final_info = &attempts.last().expect("final attempt")["routing_diagnostics_json"];
            assert_eq!(final_info["liftgate"]["approved"], approved, "{diagnostic}");
            let report=&final_info["liftgate"];
            let review=&report["review"];
            if scope==Empty {
                assert_eq!(report["reason"],"keyword_scan_incomplete");
            } else {
                assert_eq!(review["review_policy"],"liftgate_keywords_v2");
                assert_eq!(review["keyword_checked"],true);
                assert_eq!(review["matched"],keyword || tool);
                assert_eq!(review["review_attempted"],keyword || tool);
                if scope==Clear {
                    assert_eq!(report["reason"],"keyword_clear");
                    assert_eq!(review["keyword_action"],"allow");
                    assert!(review["review_id"].is_null());
                    assert!(review["review_model"].is_null());
                    assert!(review["review_usage_event_id"].is_null());
                } else if approved {
                    assert!(review["review_usage_event_id"].is_string());
                }
            }
            assert_eq!(final_info["protocol_attempts"].as_array().map(Vec::len), Some(1));
            assert_eq!(
                final_info["protocol_attempts"][0]["model"],
                calls.last().expect("final attempt").as_str()
            );
            if approved {
                assert_eq!(final_info["liftgate_admission"]["allowed"], true);
                assert_eq!(final_info["protocol_attempts"][0]["protocol"], "anthropic_messages");
            }
            assert_eq!(
                calls.last().expect("final attempt"),
                if approved { "claude-opus-5-6" } else { "grok-4.7" },
                "{diagnostic}"
            );
        }
    }
}
