use serde_json::Value;

use super::*;
use crate::provider::{
    kiro_cache_routing::{CacheRouteInput, CacheRouter},
    kiro_session_affinity::KiroSessionAffinity,
};

#[tokio::test]
async fn cache_first_skips_upstream_cooldown_without_waiting_for_its_expiry() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let affinity = KiroSessionAffinity::from_env();
    let key = KiroSessionAffinity::binding_key("key", "cooldown-root", "opus");
    affinity.bind(&key, None, "beta").await.expect("binding");
    let routes = vec![
        kiro_route_for_selection("alpha", "alpha", 90.0, None),
        kiro_route_for_selection("beta", "beta", 10.0, None),
    ];
    scheduler.mark_account_cooldown("beta", Duration::from_secs(1), "429");
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let mut meta = usage_meta_for_retry_test();
    let (route, _permit) = tokio::time::timeout(
        Duration::from_millis(500),
        CacheRouter {
            affinity: &affinity,
            scheduler: &scheduler,
            ranker: &ranker,
            simulator: None,
            rpm: None,
        }
        .select_with_budget(
            CacheRouteInput {
                low_load: true,
                key_id: "key",
                root: "cooldown-root",
                model: "opus",
                routes: &routes,
                failed: &HashSet::new(),
                groups: None,
                conversion: None,
                auxiliary: false,
            },
            &mut meta,
            Duration::from_secs(2),
        ),
    )
    .await
    .expect("healthy alternative must not wait for upstream cooldown")
    .expect("eligible alternative");
    assert_eq!(route.account_name, "alpha");
    assert!(scheduler.cooldown_for_account("beta").is_some(), "keep upstream cooldown");
    let diagnostics: Value = serde_json::from_str(
        meta.routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("JSON");
    assert_eq!(diagnostics["kiro_cache_routing"]["fallback_reason"], "account_cooldown");
}

#[tokio::test]
async fn cache_first_waits_for_bound_account_even_inside_model_group() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let affinity = KiroSessionAffinity::from_env();
    let key = KiroSessionAffinity::binding_key("key", "root", "opus");
    affinity
        .bind(&key, None, "beta")
        .await
        .expect("valid test fixture");
    let routes = vec![
        kiro_route_for_selection("alpha", "alpha", 90.0, None),
        kiro_route_for_selection("beta", "beta", 10.0, None),
    ];
    let held = scheduler
        .try_acquire("beta", 1, 0, Instant::now())
        .expect("valid test fixture");
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(15)).await;
        drop(held);
    });
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let groups = HashSet::from(["alpha".to_string(), "beta".to_string()]);
    let mut meta = usage_meta_for_retry_test();
    let (route, _permit) = CacheRouter {
        affinity: &affinity,
        scheduler: &scheduler,
        ranker: &ranker,
        simulator: None,
        rpm: None,
    }
    .select_with_budget(
        CacheRouteInput {
            low_load: true,
            key_id: "key",
            root: "root",
            model: "opus",
            routes: &routes,
            failed: &HashSet::new(),
            groups: Some(&groups),
            conversion: None,
            auxiliary: false,
        },
        &mut meta,
        Duration::from_secs(1),
    )
    .await
    .expect("valid test fixture");
    release.await.expect("valid test fixture");
    assert_eq!(route.account_name, "beta");
    let diagnostics: Value = serde_json::from_str(
        meta.routing_diagnostics_json
            .as_deref()
            .expect("valid test fixture"),
    )
    .expect("valid test fixture");
    assert_eq!(diagnostics["kiro_cache_routing"]["affinity_hit"], true);
    assert!(
        diagnostics["kiro_cache_routing"]["wait_ms"]
            .as_u64()
            .expect("valid test fixture")
            >= 10
    );
}

#[tokio::test]
async fn cache_first_rotates_after_bounded_wait_and_records_cause() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let affinity = KiroSessionAffinity::from_env();
    let key = KiroSessionAffinity::binding_key("key", "root", "opus");
    let old = affinity
        .bind(&key, None, "beta")
        .await
        .expect("valid test fixture");
    let routes = vec![
        kiro_route_for_selection("alpha", "alpha", 90.0, None),
        kiro_route_for_selection("beta", "beta", 10.0, None),
    ];
    let _held = scheduler
        .try_acquire("beta", 1, 0, Instant::now())
        .expect("valid test fixture");
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let mut meta = usage_meta_for_retry_test();
    let (route, _permit) = CacheRouter {
        affinity: &affinity,
        scheduler: &scheduler,
        ranker: &ranker,
        simulator: None,
        rpm: None,
    }
    .select_with_budget(
        CacheRouteInput {
            low_load: true,
            key_id: "key",
            root: "root",
            model: "opus",
            routes: &routes,
            failed: &HashSet::new(),
            groups: None,
            conversion: None,
            auxiliary: false,
        },
        &mut meta,
        Duration::from_millis(10),
    )
    .await
    .expect("valid test fixture");
    assert_eq!(route.account_name, "alpha");
    let diagnostics: Value = serde_json::from_str(
        meta.routing_diagnostics_json
            .as_deref()
            .expect("valid test fixture"),
    )
    .expect("valid test fixture");
    assert_eq!(diagnostics["kiro_cache_routing"]["fallback_reason"], "affinity_busy_timeout");
    assert_eq!(
        affinity
            .bind(&key, Some(&old), "beta")
            .await
            .expect("valid test fixture")
            .account,
        "alpha",
        "late completion must not replace owner"
    );
}

#[tokio::test]
async fn cache_first_caps_preferred_wait_before_selecting_a_ready_account() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let affinity = KiroSessionAffinity::from_env();
    let key = KiroSessionAffinity::binding_key("key", "busy-root", "opus");
    affinity.bind(&key, None, "beta").await.expect("binding");
    let routes = vec![
        kiro_route_for_selection("alpha", "alpha", 90.0, None),
        kiro_route_for_selection("beta", "beta", 10.0, None),
    ];
    let _held = scheduler
        .try_acquire("beta", 1, 0, Instant::now())
        .expect("held lease");
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let mut meta = usage_meta_for_retry_test();
    let (route, _permit) = tokio::time::timeout(
        Duration::from_secs(4),
        CacheRouter {
            affinity: &affinity,
            scheduler: &scheduler,
            ranker: &ranker,
            simulator: None,
            rpm: None,
        }
        .select_with_budget(
            CacheRouteInput {
                low_load: true,
                key_id: "key",
                root: "busy-root",
                model: "opus",
                routes: &routes,
                failed: &HashSet::new(),
                groups: None,
                conversion: None,
                auxiliary: false,
            },
            &mut meta,
            Duration::from_secs(30),
        ),
    )
    .await
    .expect("preferred wait must fit the latency limit")
    .expect("ready alternate account");
    assert_eq!(route.account_name, "alpha");
}

#[tokio::test]
async fn cache_first_prefers_warm_account_and_mcp_never_overwrites_main_binding() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let affinity = KiroSessionAffinity::from_env();
    let simulator = llm_access_kiro::cache_sim::KiroCacheSimulator::default();
    let payload: llm_access_kiro::anthropic::types::MessagesRequest = serde_json::from_value(serde_json::json!({"model":"claude-sonnet-4-6", "max_tokens":128,
        "messages":[{"role":"user", "content":"repeated context ".repeat(800)}, {"role":"assistant", "content":"ready"}, {"role":"user", "content":"next"}]})).expect("valid test fixture");
    let conversion =
        llm_access_kiro::anthropic::converter::lower_kiro_request(
            llm_access_kiro::anthropic::converter::normalize_request(&payload)
                .expect("valid test fixture"),
            false,
            llm_access_kiro::anthropic::converter::resolve_conversation_id_from_metadata(
                payload.metadata.as_ref(),
            ),
            None,
        )
        .expect("valid test fixture");
    let hints =
        crate::provider::kiro_cache_routing::CacheHints::from_canonical(&conversion.canonical);
    let routes = vec![
        kiro_route_for_selection("alpha", "alpha", 90.0, None),
        kiro_route_for_selection("beta", "beta", 10.0, None),
    ];
    let context = crate::provider::kiro_model::build_kiro_cache_context(
        &routes[1],
        &llm_access_kiro::canonical::generate::project(&conversion.canonical, false, None),
        &simulator,
        None,
    )
    .expect("valid test fixture");
    simulator.record_success_from_runtime_projection(
        &context.projection,
        &llm_access_kiro::wire::AssistantMessage::new("done"),
        "prior",
        None,
        true,
        context.simulation_config,
        Instant::now(),
    );
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let mut meta = usage_meta_for_retry_test();
    let router = CacheRouter {
        affinity: &affinity,
        scheduler: &scheduler,
        ranker: &ranker,
        simulator: Some(&simulator),
        rpm: None,
    };
    let (route, _held) = router
        .select_with_budget(
            CacheRouteInput {
                low_load: true,
                key_id: "key",
                root: "root",
                model: "claude-sonnet-4-6",
                routes: &routes,
                failed: &HashSet::new(),
                groups: None,
                conversion: Some(&hints),
                auxiliary: false,
            },
            &mut meta,
            Duration::from_millis(10),
        )
        .await
        .expect("valid test fixture");
    assert_eq!(route.account_name, "beta", "warm prefix should outrank balance");
    let (search, _permit) = router
        .select_with_budget(
            CacheRouteInput {
                low_load: true,
                key_id: "key",
                root: "root",
                model: "claude-sonnet-4-6",
                routes: &routes,
                failed: &HashSet::new(),
                groups: None,
                conversion: None,
                auxiliary: true,
            },
            &mut meta,
            Duration::from_millis(10),
        )
        .await
        .expect("valid test fixture");
    assert_eq!(search.account_name, "alpha");
    assert_eq!(
        affinity
            .binding(&KiroSessionAffinity::binding_key("key", "root", "claude-sonnet-4.6"))
            .await
            .expect("valid test fixture")
            .expect("valid test fixture")
            .account,
        "beta"
    );
    let diagnostics: Value = serde_json::from_str(
        meta.routing_diagnostics_json
            .as_deref()
            .expect("valid test fixture"),
    )
    .expect("valid test fixture");
    assert_eq!(
        diagnostics["kiro_cache_routing"]["attempts"]
            .as_array()
            .expect("valid test fixture")
            .len(),
        2
    );
}

#[tokio::test]
async fn external_envelopes_preserve_ide_identity_through_real_gateway_and_usage() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("valid test fixture");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream);
    let store = Arc::new(RecordingControlStore::default());
    let state = crate::provider::ProviderState::new(store.clone(), static_kiro_route_store());
    for (hint, header, leaf, root, stream) in [
        (
            serde_json::json!({"metadata":{"kiro:conversation_id":"sess_ide-child","kiro:root_conversation_id":"sess_ide-root"}}),
            None,
            "sess_ide-child",
            "sess_ide-root",
            false,
        ),
        (
            serde_json::json!({"conversation":{"id":"external-branch"},"parent_session_id":"sess_ide-child"}),
            None,
            "external-branch",
            "sess_ide-root",
            true,
        ),
        (
            serde_json::json!({}),
            Some(("x-opencode-session", "ses_opencode")),
            "ses_opencode",
            "ses_opencode",
            false,
        ),
    ] {
        let mut body = serde_json::json!({"model":"claude-sonnet-4-6","max_tokens":128,"messages":[{"role":"user","content":"hello"}],"stream":stream});
        body.as_object_mut()
            .expect("valid test fixture")
            .extend(hint.as_object().expect("valid test fixture").clone());
        let mut request = Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json");
        if let Some((name, value)) = header {
            request = request.header(name, value);
        }
        let response = crate::provider::provider_entry(
            state.clone(),
            request
                .body(Body::from(body.to_string()))
                .expect("valid test fixture"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("valid test fixture");
        let requests = captured.requests.lock().expect("valid test fixture");
        let sent = requests
            .iter()
            .rev()
            .find(|request| request.body.get("conversationState").is_some())
            .expect("valid test fixture");
        assert_eq!(sent.body["conversationState"]["conversationId"], leaf);
        assert_eq!(sent.body["conversationState"]["rootConversationId"], root);
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    let events = store.usage_events.lock().expect("valid test fixture");
    assert_eq!(events.len(), 3);
    for event in events.iter() {
        let diagnostics: Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("valid test fixture"),
        )
        .expect("valid test fixture");
        assert!(diagnostics["kiro_session"]["conversation_hash"].is_string());
        assert_eq!(diagnostics["kiro_cache_routing"]["policy"], "cache_first");
        assert_eq!(diagnostics["kiro_session_history"]["recorded"], true);
    }
}

#[tokio::test]
async fn cache_identity_without_client_id_recovers_only_exact_completed_history() {
    use llm_access_kiro::{
        anthropic::{converter::*, types::MessagesRequest},
        cache_sim::RuntimePromptProjection,
        wire::AssistantMessage,
    };

    use crate::provider::kiro_session_affinity::{identity, HistoryIdentity};
    let affinity = KiroSessionAffinity::from_env();
    let first: MessagesRequest = serde_json::from_value(serde_json::json!({"model":"claude-sonnet-4-6", "max_tokens":128,"messages":[{"role":"user","content":"hello"}]})).expect("valid test fixture");
    let mut meta = usage_meta_for_retry_test();
    let resolved =
        identity::resolve(&affinity, "key", &HeaderMap::new(), &first, None, &mut meta).await;
    let conversion = convert_normalized_request_with_resolved_session(
        normalize_request(&first).expect("valid test fixture"),
        false,
        resolved.clone(),
    )
    .expect("valid test fixture");
    let projection =
        RuntimePromptProjection::from_conversation_state(&conversion.conversation_state);
    identity::record_completed(
        &affinity,
        "key",
        &HistoryIdentity {
            conversation_id: resolved.conversation_id.clone(),
            root_conversation_id: resolved.root_conversation_id.clone(),
        },
        &projection,
        &AssistantMessage::new("hello back"),
        &mut meta,
    )
    .await;
    let second: MessagesRequest = serde_json::from_value(serde_json::json!({"model":"claude-sonnet-4-6", "max_tokens":128,"messages":[{"role":"user","content":"hello"},{"role":"assistant","content":"hello back"},{"role":"user","content":"continue"}]})).expect("valid test fixture");
    let recovered =
        identity::resolve(&affinity, "key", &HeaderMap::new(), &second, None, &mut meta).await;
    assert_eq!(recovered.conversation_id, resolved.conversation_id);
    assert!(matches!(recovered.session_tracking.source, SessionIdSource::RecoveredAnchor(_)));
    let other_key =
        identity::resolve(&affinity, "other-key", &HeaderMap::new(), &second, None, &mut meta)
            .await;
    assert_ne!(other_key.conversation_id, resolved.conversation_id);
    let fresh =
        identity::resolve(&affinity, "key", &HeaderMap::new(), &first, None, &mut meta).await;
    assert_ne!(
        fresh.conversation_id, resolved.conversation_id,
        "same initial prompt is not sufficient identity evidence"
    );
}

#[test]
fn cache_scopes_isolate_accounts_models_and_system_prompts() {
    use llm_access_kiro::{
        cache_sim::{KiroCacheSimulationMode, KiroCacheSimulator, RuntimePromptProjection},
        wire::*,
    };
    let state = ConversationState::new("session").with_history(vec![
        Message::User(HistoryUserMessage::new("long warm history ".repeat(800), "model")),
        Message::Assistant(HistoryAssistantMessage::new("done")),
    ]);
    let projection = RuntimePromptProjection::from_request(&state, Some("system-a"))
        .with_cache_scope("account-a", "opus");
    let simulator = KiroCacheSimulator::default();
    let context = crate::provider::kiro_model::build_kiro_cache_context(
        &static_kiro_route(),
        &state,
        &simulator,
        None,
    )
    .expect("valid test fixture");
    let mut config = context.simulation_config;
    config.mode = KiroCacheSimulationMode::PrefixTree;
    simulator.record_success_from_runtime_projection(
        &projection,
        &AssistantMessage::new("next"),
        "session",
        None,
        true,
        config,
        Instant::now(),
    );
    assert!(
        simulator
            .match_prefix_from_runtime_projection(&projection, config, Instant::now())
            .matched_tokens
            > 0
    );
    for (account, model, prompt) in [
        ("account-b", "opus", "system-a"),
        ("account-a", "sonnet", "system-a"),
        ("account-a", "opus", "system-b"),
    ] {
        assert_eq!(
            simulator
                .match_prefix_from_runtime_projection(
                    &RuntimePromptProjection::from_request(&state, Some(prompt))
                        .with_cache_scope(account, model),
                    config,
                    Instant::now()
                )
                .matched_tokens,
            0
        );
    }
    let shared = "stable system instructions ".repeat(800);
    let first = RuntimePromptProjection::from_request(&state, Some(&format!("{shared}first tail")))
        .with_cache_scope("account-a", "opus");
    let second =
        RuntimePromptProjection::from_request(&state, Some(&format!("{shared}second tail")))
            .with_cache_scope("account-a", "opus");
    simulator.record_success_from_runtime_projection(
        &first,
        &AssistantMessage::new("next"),
        "session",
        None,
        true,
        config,
        Instant::now(),
    );
    assert!(
        simulator
            .match_prefix_from_runtime_projection(&second, config, Instant::now())
            .matched_tokens
            > 0,
        "changing a system prompt tail must preserve its cached prefix"
    );
}

#[test]
fn responses_translation_retains_session_metadata_for_kiro() {
    use crate::provider::kiro_model::{apply_kiro_session_envelope, resolve_kiro_request_session};
    let responses = serde_json::json!({"model":"claude-sonnet-4-6","input":[{"role":"user","content":"hello"}],"session_id":"external-chat","root_conversation_id":"root-chat","metadata":{"custom":"kept"}});
    let messages =
        llm_access_managed_protocol::openai::responses_to_messages(&responses)
            .expect("valid test fixture");
    let mut raw = serde_json::to_value(messages).expect("valid test fixture");
    raw["max_tokens"] = serde_json::json!(128);
    let bytes = serde_json::to_vec(&raw).expect("valid test fixture");
    let mut payload = serde_json::from_slice(&bytes).expect("valid test fixture");
    apply_kiro_session_envelope(&mut payload, &bytes);
    let identity = resolve_kiro_request_session(&HeaderMap::new(), payload.metadata.as_ref());
    assert_eq!(identity.conversation_id, "external-chat");
    assert_eq!(identity.root_conversation_id, "root-chat");
    assert_eq!(raw["metadata"]["custom"], "kept");
    for (hints, expected) in [
        (serde_json::json!({"session_id":"","conversation_id":42}), "42"),
        (
            serde_json::json!({"session_id":"top","metadata":{"conversation_id":"metadata"}}),
            "metadata",
        ),
        (
            serde_json::json!({"conversation":{"id":"nested"},"metadata":{"session_id":""}}),
            "nested",
        ),
    ] {
        let mut request = serde_json::json!({"model":"claude-sonnet-4-6","max_tokens":128,"messages":[{"role":"user","content":"hello"}]});
        request
            .as_object_mut()
            .expect("valid test fixture")
            .extend(hints.as_object().expect("valid test fixture").clone());
        let bytes = serde_json::to_vec(&request).expect("valid test fixture");
        let mut payload = serde_json::from_slice(&bytes).expect("valid test fixture");
        apply_kiro_session_envelope(&mut payload, &bytes);
        assert_eq!(
            resolve_kiro_request_session(&HeaderMap::new(), payload.metadata.as_ref())
                .conversation_id,
            expected
        );
    }
    let direct = serde_json::json!({"model":"claude-sonnet-4-6","input":"hello","conversation":{"id":"conv-response"},"metadata":{"kiro:root_conversation_id":"sess_root"}});
    let mut raw = serde_json::to_value(
        llm_access_managed_protocol::openai::responses_to_messages(&direct)
            .expect("valid test fixture"),
    )
    .expect("valid test fixture");
    raw["max_tokens"] = serde_json::json!(128);
    let bytes = serde_json::to_vec(&raw).expect("valid test fixture");
    let mut payload = serde_json::from_slice(&bytes).expect("valid test fixture");
    apply_kiro_session_envelope(&mut payload, &bytes);
    let identity = resolve_kiro_request_session(&HeaderMap::new(), payload.metadata.as_ref());
    assert_eq!(identity.conversation_id, "conv-response");
    assert_eq!(identity.root_conversation_id, "sess_root");
}

#[tokio::test]
async fn hot_session_is_key_scoped_and_rotates_without_waiting_when_full() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::with_sessions(1, 60);
    let affinity = KiroSessionAffinity::from_env();
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let routes = vec![
        kiro_route_for_selection("alpha", "alpha", 90.0, None),
        kiro_route_for_selection("beta", "beta", 10.0, None),
    ];
    let router = CacheRouter {
        affinity: &affinity,
        scheduler: &scheduler,
        ranker: &ranker,
        simulator: None,
        rpm: None,
    };
    let mut meta = usage_meta_for_retry_test();
    let failed = HashSet::new();
    let make = |key_id: &'static str, auxiliary| CacheRouteInput {
        low_load: true,
        key_id,
        root: "root",
        model: "opus",
        routes: &routes,
        failed: &failed,
        groups: None,
        conversion: None,
        auxiliary,
    };
    let (first, mut permit) = router
        .select(make("key", false), &mut meta)
        .await
        .expect("first slot");
    permit.establish_session();
    drop(permit);
    let (again, held) = router
        .select(make("key", false), &mut meta)
        .await
        .expect("hit");
    assert_eq!(again.account_name, first.account_name);
    assert!(held.session().expect("reused").1);
    drop(held);
    let old = KiroSessionAffinity::binding_key("other", "root", "opus");
    affinity
        .bind(&old, None, &first.account_name)
        .await
        .expect("old affinity");
    let (other, mut lease) = router
        .select(make("other", false), &mut meta)
        .await
        .expect("different account");
    assert_ne!(other.account_name, first.account_name);
    let report: Value =
        serde_json::from_str(meta.routing_diagnostics_json.as_deref().expect("usage"))
            .expect("valid");
    assert_eq!(report["kiro_cache_routing"]["session_pool"]["skipped_full"], 1);
    assert_eq!(report["kiro_cache_routing"]["fallback_reason"], "session_pool_full");
    lease.establish_session();
    drop(lease);
    let err = tokio::time::timeout(
        Duration::from_millis(500),
        router.select(make("third", false), &mut meta),
    )
    .await
    .expect("immediate")
    .expect_err("both occupied");
    assert_eq!(err.status(), StatusCode::TOO_MANY_REQUESTS);
    let report: Value =
        serde_json::from_str(meta.routing_diagnostics_json.as_deref().expect("usage"))
            .expect("valid");
    assert_eq!(report["kiro_cache_routing"]["session_pool_full"], 2);
    let (_, aux) = router
        .select(make("third", true), &mut meta)
        .await
        .expect("auxiliary needs request capacity only");
    assert!(aux.session().is_none());
}
