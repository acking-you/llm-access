use llm_access_codex::request::{CodexIdentityCache, CodexIdentityCacheConfig};

use super::*;

#[tokio::test]
async fn explicit_aliases_survive_cold_caches_concurrent_allocation_and_disabled_retention() {
    let store = RecordingControlStore::default();
    let first = CodexIdentityCache::default();
    let second = CodexIdentityCache::default();
    let mut a = first.scope();
    let mut b = second.scope();
    let original = a.account_node("account", "key", "turn").expect("proposal");
    assert_ne!(
        b.account_node("account", "key", "turn")
            .expect("other proposal"),
        original
    );
    assert!(!a.persist(&store).await.expect("first commit"));
    assert!(b.persist(&store).await.expect("existing alias wins"));
    assert_eq!(b.account_node("account", "key", "turn").expect("canonical"), original);
    for max_entries in [0, 1] {
        let cold = CodexIdentityCache::new(CodexIdentityCacheConfig {
            max_entries,
            session_ttl: Duration::ZERO,
            ..Default::default()
        });
        let mut scope = cold.scope();
        scope
            .account_node("account", "key", "turn")
            .expect("cold proposal");
        assert!(scope.persist(&store).await.expect("cold resolve"));
        assert_eq!(
            scope
                .account_node("account", "key", "turn")
                .expect("same alias"),
            original
        );
        assert_eq!(cold.diagnostics()["entries"], 0);
    }
}

fn body(thread: &str, turn: &str) -> serde_json::Value {
    json!({"model":"gpt-5.5","stream":false,"prompt_cache_key":thread,
        "input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}],
            "internal_chat_message_metadata_passthrough":{"turn_id":turn}}],
        "client_metadata":{"session_id":thread,"thread_id":thread,"turn_id":turn,
            "x-codex-turn-metadata":json!({"session_id":thread,"thread_id":thread,"turn_id":turn,
                "root_turn_id":turn,"window_id":format!("{thread}:0"),"window_number":0,
                "context_window_id":"client-window"}).to_string()}})
}

#[tokio::test]
async fn upgrade_imports_legacy_cache_aliases_even_after_their_hot_cache_ttl() {
    use llm_access_core::store::{CodexSessionSnapshot, CodexSessionSnapshotKind};
    let store = RecordingControlStore::default();
    let cache = CodexIdentityCache::default();
    let original = cache
        .scope()
        .account_node("account", "key", "old-turn")
        .expect("old alias");
    store
        .save_codex_session_snapshots(&[CodexSessionSnapshot {
            kind: CodexSessionSnapshotKind::IdentityCache,
            account_identity: String::new(),
            updated_at_ms: 0,
            state: serde_json::to_value(cache.snapshot(Instant::now(), 0))
                .expect("legacy snapshot"),
        }])
        .await
        .expect("persist old version");
    let sessions = super::super::codex_capacity::CodexSessionCapacity::default();
    sessions.restore(&store).await.expect("upgrade");
    assert_eq!(
        sessions.identities.diagnostics()["entries"],
        0,
        "expired hot row is not resurrected"
    );
    let mut scope = sessions.identities.scope();
    scope
        .account_node("account", "key", "old-turn")
        .expect("cold proposal");
    scope.persist(&store).await.expect("ledger lookup");
    assert_eq!(
        scope
            .account_node("account", "key", "old-turn")
            .expect("canonical alias"),
        original
    );
}

fn request(value: &serde_json::Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/responses")
        .header(header::AUTHORIZATION, "Bearer codex-secret")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(value.to_string()))
        .expect("request")
}

#[tokio::test]
async fn real_dispatch_preserves_identity_after_eviction_and_restart_and_fails_before_upstream() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream env lock");
    type Captures = Arc<Mutex<Vec<serde_json::Value>>>;
    let captures = Captures::default();
    let upstream = Router::new().route("/v1/responses", post(
        |State(captures): State<Captures>, headers: HeaderMap, request: Request<Body>| async move {
            let bytes = read_codex_upstream_request_body(&headers, request).await;
            let body: serde_json::Value = serde_json::from_slice(&bytes).expect("body");
            captures.lock().expect("captures").push(body.clone());
            ([(header::CONTENT_TYPE,"text/event-stream")], format!("event: response.completed\ndata: {}\n\n",
                json!({"type":"response.completed","response":{"id":"resp-owned","status":"completed",
                    "model":body["model"],"output":[],"client_metadata":body["client_metadata"],
                    "usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}})))
        }
    )).with_state(captures.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    std::env::set_var(
        "CODEX_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("address")),
    );
    let server = tokio::spawn(async move {
        axum::serve(listener, upstream).await.expect("server");
    });
    let store = Arc::new(RecordingControlStore::default());
    let state = || {
        let mut route = codex_route_for_account("identity-account", "identity-token");
        route.session_capacity.max_root_sessions = 0;
        super::super::ProviderState::new(
            store.clone(),
            Arc::new(StaticMultiCodexRouteStore {
                codex_routes: vec![route],
                kiro_route: static_kiro_route(),
            }),
        )
    };
    let first = state();
    let original = body("root", "turn");
    for n in 0..2 {
        let input = original.clone();
        if n == 1 {
            first
                .codex_session_capacity
                .identities
                .configure(CodexIdentityCacheConfig {
                    max_entries: 0,
                    ..Default::default()
                });
        }
        let response = super::super::provider_entry(first.clone(), request(&input)).await;
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response");
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&bytes));
        let echoed: serde_json::Value = serde_json::from_slice(&bytes).expect("JSON");
        assert_eq!(echoed["client_metadata"]["turn_id"], "turn");
    }
    // A fresh process has neither hot aliases nor live bindings/snapshots.
    // The ledger alone preserves explicit IDs on full-history resume.
    let restarted = state();
    let response = super::super::provider_entry(restarted.clone(), request(&original)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("resumed response");
    {
        let captures = captures.lock().expect("captures");
        assert_eq!(captures.len(), 3);
        for actual in &captures[1..] {
            assert_eq!(actual["client_metadata"], captures[0]["client_metadata"]);
            assert_eq!(actual["prompt_cache_key"], captures[0]["prompt_cache_key"]);
        }
    }
    store.fail_identity_ledger.store(true, Ordering::SeqCst);
    let rejected =
        super::super::provider_entry(restarted.clone(), request(&body("root", "next-turn"))).await;
    assert_eq!(rejected.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let _ = to_bytes(rejected.into_body(), usize::MAX)
        .await
        .expect("rejected response");
    assert_eq!(
        captures.lock().expect("captures").len(),
        3,
        "failed identity persistence never reaches upstream"
    );
    store.fail_identity_ledger.store(false, Ordering::SeqCst);
    let retried =
        super::super::provider_entry(restarted, request(&body("root", "next-turn"))).await;
    assert_eq!(retried.status(), StatusCode::OK);
    let _ = to_bytes(retried.into_body(), usize::MAX)
        .await
        .expect("retried response");
    assert_eq!(captures.lock().expect("captures").len(), 4);
    std::env::remove_var("CODEX_UPSTREAM_BASE_URL");
    server.abort();
}
