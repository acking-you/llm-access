//! End-to-end checks using only local Kiro control-plane, model and managed
//! peers.

use serde_json::Value;

use super::*;
use crate::provider::review_pool::{overview, sample, Sample};

const ENV: [&str; 3] = [
    "KIRO_UPSTREAM_BASE_URL",
    "KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL",
    "KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL",
];

struct Peers {
    calls: Arc<Mutex<Vec<String>>>,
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

#[derive(Clone, Copy)]
enum Verdict {
    Allow,
    Deny,
    Malformed,
}

impl Peers {
    async fn start(responses: bool, claude: bool, verdict: Verdict) -> Self {
        crate::provider::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let log = calls.clone();
        let app=Router::new().fallback(move |request: Request<Body>| {
            let calls=log.clone();
            async move {
                let path=request.uri().path().to_owned();
                if path=="/List-Available-Models" {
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
                let bytes=to_bytes(request.into_body(), 1024*1024).await.expect("body");
                let body: Value=serde_json::from_slice(&bytes).expect("json");
                let model=body.pointer("/conversationState/currentMessage/userInputMessage/modelId").unwrap_or(&body["model"]).as_str().expect("model");
                calls.lock().expect("calls").push(model.to_owned());
                if path=="/v1/messages" {
                    assert_eq!(headers[llm_access_core::usage::MODERATION_FALLBACK_TRIGGER_HEADER],"moderation");
                    return Json(json!({"id":"fixture","type":"message","role":"assistant","model":model,
                        "content":[{"type":"text","text":"reviewed hop"}],"stop_reason":"end_turn","usage":{"input_tokens":11,"output_tokens":5}})).into_response();
                }
                let content=body.to_string().contains("policy_relevant_action");
                let block=matches!(verdict, Verdict::Deny);
                let text=if matches!(verdict,Verdict::Malformed) {
                    "SAFE".into()
                } else if content {
                    json!({"outcome":if block {"block"} else {"allow"},"risk_level":if block {"high"} else {"low"},
                        "policy_relevant_action":block,"suspicious_operational_context":false,
                        "self_declared_safe_context":false,"rationale":"fixture"}).to_string()
                } else {
                    json!({"outcome":if block {"prompt_exfiltration"} else {"allow"},"rationale":"fixture"}).to_string()
                };
                if path=="/v1/responses" {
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
            calls,
            base,
            server,
        }
    }
    async fn configure(&self) -> Setup {
        let mut setup = setup().await;
        let mut route = static_kiro_route();
        route.account_request_rpm_limit = 2;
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
        serde_json::to_value(claude_access::refresh(state, &enabled, vec!["kiro-a".into()]).await)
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
    crate::provider::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    state
        .rpm_limiter
        .try_reserve("kiro:kiro-a", 2, std::time::Instant::now())
        .expect("second start")
        .commit();
    assert_eq!(check().await[0]["outcome"], "rpm");
    assert!(peers.calls.lock().expect("calls").is_empty());
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn review_pool_samples_share_rpm_and_record_both_real_wire_protocols() {
    let _lock = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for responses in [false, true] {
        let peers = Peers::start(responses, false, Verdict::Allow).await;
        let setup = peers.configure().await;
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
            assert_eq!(calls[1], "grok-4.7");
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
