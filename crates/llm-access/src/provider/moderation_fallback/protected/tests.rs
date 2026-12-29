//! In-process HTTP peers only. The protected client uses its production
//! auth, URL builder, quota, body preparation and response handling.
use std::sync::Mutex;

use axum::{http::Uri, Json, Router};
use llm_access_core::store::EmptyProviderRouteStore;

use super::{
    super::tests::{test_key, RecordingStore},
    *,
};
use crate::provider::{content_review::fixture_approval, ProviderDispatchDeps, ProviderState};

struct Peer {
    url: String,
    server: tokio::task::JoinHandle<()>,
}

type Seen = Arc<Mutex<Vec<(String, String)>>>;

impl Peer {
    async fn start(protected: bool, status: StatusCode, seen: Seen) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("loopback listener");
        let url = format!("http://{}", listener.local_addr().expect("local peer"));
        let inventory = seen.clone();
        let router = Router::new().fallback(move |uri: Uri, headers: HeaderMap, Json(body): Json<Value>| {
            let seen = seen.clone();
            async move {
                let model = body["model"].as_str().expect("model id");
                let path = uri.path();
                seen.lock().expect("fixture lock").push((path.to_owned(), model.to_owned()));
                if protected {
                    assert!(matches!(model, "claude-sonnet-5-6" | "claude-opus-5-10" | "claude-haiku-5-5"));
                    assert_eq!(headers[header::AUTHORIZATION], "Bearer fixture-service-token");
                    assert!(!headers.contains_key("x-api-key"));
                    assert!(!headers.contains_key("anthropic-beta"));
                    assert!(!headers.contains_key(MODERATION_FALLBACK_HOP_HEADER));
                    assert!(uri.query().is_none());
                    assert!(matches!(path, "/p/claude-code/v1/messages" | "/p/claude-code/v1/responses"));
                } else {
                    assert_ne!(model, liftgate::MODEL);
                    assert_eq!(headers[header::AUTHORIZATION], "Bearer fake-grok");
                }
                if protected && body["input"] == "busy-fixture" {
                    return (StatusCode::BAD_GATEWAY, Json(json!({"error":{"code":"upstream_unavailable","message":BUSY}}))).into_response();
                }
                if protected && body["messages"][0]["content"] == "missing-turn-fixture" {
                    return (StatusCode::BAD_REQUEST, Json(json!({"type":"error","error":{"type":"invalid_request_error","message":NO_TOOL_TURN}}))).into_response();
                }
                if body["input"].as_str().is_some_and(|tag| tag.starts_with("stream-")) && body["stream"] == true {
                    let (kind, value) = if protected {
                        let message = match body["input"].as_str() {
                            Some("stream-busy") => BUSY,
                            Some("stream-missing" | "stream-committed") => NO_TOOL_TURN,
                            _ => "fixture fault",
                        };
                        ("response.failed", json!({"type":"response.failed","response":{
                            "error":{"code":"server_error","message":message}}}))
                    } else {
                        ("response.completed", json!({"type":"response.completed","response":{"model":model,
                            "id":"resp_fake","object":"response","status":"completed","output":[],
                            "usage":{"input_tokens":1,"output_tokens":2}}}))
                    };
                    let prefix = if protected && body["input"] == "stream-committed" {
                        "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"committed\"}\n\n"
                    } else { "" };
                    return ([(header::CONTENT_TYPE,"text/event-stream")],format!("{prefix}event: {kind}\ndata: {value}\n\n")).into_response();
                }
                let status = if model == "earlier" { StatusCode::BAD_GATEWAY } else { status };
                if !status.is_success() {
                    return (status, Json(json!({"error":{"type":"unavailable","message":"synthetic error"}}))).into_response()
                }
                if path.ends_with("messages") {
                    Json(json!({"id":"msg_fake","type":"message","role":"assistant","model":model,"stop_reason":"end_turn",
                        "content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":1,"output_tokens":1}})).into_response()
                } else {
                    Json(json!({"id":"resp_fake","object":"response","status":"completed","model":model,
                        "output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],
                        "usage":{"input_tokens":1,"output_tokens":1}})).into_response()
                }
            }
        });
        let router = router.route(
            "/p/claude-code/v1/models",
            axum::routing::get(move |headers: HeaderMap| async move {
                assert!(protected);
                assert_eq!(headers[header::AUTHORIZATION], "Bearer fixture-service-token");
                inventory
                    .lock()
                    .expect("catalog calls")
                    .push(("catalog".into(), "inventory".into()));
                Json(json!({"data":[{"id":"claude-opus-5-10"},{"id":"claude-opus-5-9"},{"id":"claude-haiku-5-5"}]}))
            }),
        );
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .await
                .expect("valid test fixture")
        });
        Self {
            url,
            server,
        }
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.server.abort();
    }
}

struct Harness {
    local: Peer,
    grok: Peer,
    sent: Seen,
    store: Arc<RecordingStore>,
    deps: ProviderDispatchDeps,
}

impl Harness {
    async fn new(status: StatusCode) -> Self {
        let sent = Seen::default();
        let store = Arc::new(RecordingStore::default());
        let deps =
            ProviderState::new(store.clone(), Arc::new(EmptyProviderRouteStore)).dispatch_deps();
        Self {
            local: Peer::start(true, status, sent.clone()).await,
            grok: Peer::start(false, StatusCode::OK, sent.clone()).await,
            sent,
            store,
            deps,
        }
    }

    fn models(&self) -> Vec<String> {
        self.sent
            .lock()
            .expect("fixture lock")
            .iter()
            .map(|(_, model)| model.clone())
            .collect()
    }

    fn input(&self, turn: &liftgate::Turn, n: usize) -> ModerationFallbackInput {
        let mut key = test_key();
        key.key_id = format!("key-{n}");
        let permit = self
            .deps
            .request_limiter
            .try_acquire(key.key_id.clone(), None, None)
            .expect("available permit");
        let (endpoint, payload) = if n.is_multiple_of(2) {
            (
                "/v1/messages",
                json!({"model":"original","max_tokens":64,"messages":[{"role":"user","content":"hello"}]}),
            )
        } else {
            ("/v1/responses", json!({"model":"original","input":"hello"}))
        };
        let body = Bytes::from(payload.to_string());
        let mut request_headers = HeaderMap::new();
        request_headers.insert("anthropic-beta", "untrusted".parse().expect("test header"));
        let config = AdminRuntimeConfig {
            moderation_fallback_base_url: self.grok.url.clone(),
            moderation_fallback_api_key: "fake-grok".into(),
            moderation_fallback_model: "grok-4.7".into(),
            ..Default::default()
        };
        ModerationFallbackInput {
            liftgate: turn.route(&self.deps, &[]),
            key,
            provider_type: ProviderType::Kiro,
            endpoint: endpoint.into(),
            query: None,
            original_model: Some("original".into()),
            request_headers,
            client_body: body.clone(),
            body: body.clone(),
            config: ModerationFallbackConfig::from(&config),
            capture_success_details: true,
            permit: Arc::new(permit),
            usage_meta: ProviderUsageMetadata::synthetic_request("POST", endpoint)
                .with_request_body(&body, 1),
            control_store: self.store.clone(),
            review_id: String::new(),
            review_diagnostics: None,
        }
    }

    async fn events(&self, n: usize) -> Vec<Value> {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if self.store.events.lock().expect("fixture lock").len() >= n {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("valid test fixture");
        let events = self.store.events.lock().expect("fixture lock");
        assert_eq!(events.len(), n);
        assert!(!format!("{events:?}").contains("fixture-service-token"));
        events
            .iter()
            .map(|event| {
                serde_json::from_str(
                    event
                        .routing_diagnostics_json
                        .as_deref()
                        .expect("valid test fixture"),
                )
                .expect("valid test fixture")
            })
            .collect()
    }
}

fn allowed() -> liftgate::Turn {
    let turn = liftgate::Turn::default();
    turn.screened(
        true,
        Some(fixture_approval()),
        Some(&json!({"content_review":{"review_action":"allow","review_completed":true}})),
    );
    turn
}

async fn send(input: ModerationFallbackInput) -> StatusCode {
    let original = input.original_model.clone().expect("public model");
    let response = dispatch_moderation_fallback(input).await;
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 65536)
        .await
        .expect("valid test fixture");
    if status.is_success() {
        let body: Value = serde_json::from_slice(&bytes).expect("valid test fixture");
        assert_eq!(body["model"], original);
    }
    status
}

#[tokio::test]
async fn liftgate_runs_only_immediately_before_grok_and_retries_in_place() {
    let h = Harness::new(StatusCode::BAD_GATEWAY).await;
    liftgate::with_fixture(&h.local.url, async {
        let mut input = h.input(&allowed(), 0);
        input.config.model = "earlier".into();
        input
            .config
            .additional_targets
            .push(ModerationFallbackTarget {
                provider_type: "cursor".into(),
                base_url: h.grok.url.clone(),
                api_key: "fake-grok".into(),
                model: "grok-4.7".into(),
            });
        assert_eq!(send(input).await, StatusCode::OK);
        assert_eq!(h.models(), ["earlier", liftgate::MODEL, liftgate::MODEL, "grok-4.7"]);
        let events = h.events(4).await;
        assert_eq!(
            events
                .iter()
                .filter(|e| e["liftgate_admission"]["allowed"] == true)
                .count(),
            2
        );
    })
    .await;
}

#[tokio::test]
async fn liftgate_quota_counts_retries_and_preserves_grok_on_limit() {
    let h = Harness::new(StatusCode::SERVICE_UNAVAILABLE).await;
    liftgate::with_fixture(&h.local.url, async {
        for _ in 0..19 {
            h.deps
                .global_request_limiter
                .admit_liftgate()
                .await
                .expect("available slot");
        }
        assert_eq!(send(h.input(&allowed(), 1)).await, StatusCode::OK);
        assert_eq!(h.models(), [liftgate::MODEL, "grok-4.7"]);
        let events = h.events(3).await;
        let denied = events
            .iter()
            .find(|e| e["liftgate_admission"]["reason"] == "liftgate_rpm_exceeded")
            .expect("valid test fixture");
        assert_eq!(denied["liftgate_admission"]["allowed"], false);
        assert!(denied["protocol_attempts"]
            .as_array()
            .is_none_or(Vec::is_empty));
    })
    .await;
}

#[tokio::test]
async fn liftgate_catalog_requires_approval_and_shares_the_budget_with_both_protocols() {
    use llm_access_core::store::{FamilyMapping, ModelFamily};
    let h = Harness::new(StatusCode::OK).await;
    liftgate::with_catalog_fixture(&h.local.url, false, async {
        assert_eq!(send(h.input(&liftgate::Turn::default(), 0)).await, StatusCode::OK);
        assert_eq!(h.models(), ["grok-4.7"]);
        let calls = (0..24).map(|n| {
            let mut input = h.input(&allowed(), n);
            let original = if n % 2 == 0 { "claude-fable-5.2" } else { "gpt-6.1-sol" };
            input.original_model = Some(original.into());
            input.liftgate = allowed().route(&h.deps, &[FamilyMapping {
                destination: liftgate::PROVIDER.into(),
                family: ModelFamily::GptSol,
                target: "claude-haiku-5-5".into(),
            }]);
            let mut body: Value = serde_json::from_slice(&input.body).expect("fixture body");
            body["model"] = json!(original);
            input.body = Bytes::from(body.to_string());
            input.client_body = input.body.clone();
            send(input)
        });
        for status in futures_util::future::join_all(calls).await {
            assert_eq!(status, StatusCode::OK);
        }
        let models = h.models();
        assert_eq!(models.iter().filter(|m| *m == "inventory").count(), 1);
        assert_eq!(models.iter().filter(|m| *m == "grok-4.7").count(), 6);
        assert_eq!(models.iter().filter(|m| m.starts_with("claude-")).count(), 19);
        let events = h.events(30).await;
        let reads = events
            .iter()
            .filter_map(|e| e["liftgate"].get("catalog_refresh"))
            .collect::<Vec<_>>();
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0]["status_code"], 200);
        assert_eq!(reads[0]["updated"], true);
        assert!(reads[0]["started_at_ms"].is_number());
        let mut sources = std::collections::BTreeSet::new();
        for e in events
            .iter()
            .filter(|e| e["liftgate_admission"]["allowed"] == true)
        {
            let mapping = &e["liftgate"]["mapping"];
            assert_eq!(mapping["model"], e["protocol_attempts"][0]["model"]);
            sources.insert(mapping["source"].as_str().expect("mapping mode"));
        }
        assert_eq!(sources, std::collections::BTreeSet::from(["fixed", "instance"]));
    })
    .await;
}

#[tokio::test]
async fn liftgate_mixed_protocols_and_keys_share_one_twenty_request_window() {
    let h = Harness::new(StatusCode::OK).await;
    let h = &h;
    let requests = (0..48).map(|n| {
        liftgate::with_fixture(&h.local.url, async move { send(h.input(&allowed(), n)).await })
    });
    for status in futures_util::future::join_all(requests).await {
        assert_eq!(status, StatusCode::OK);
    }
    let models = h.models();
    assert_eq!(models.iter().filter(|m| *m == liftgate::MODEL).count(), 20);
    assert_eq!(models.iter().filter(|m| *m == "grok-4.7").count(), 28);
    let events = h.events(48 + 28).await;
    assert_eq!(
        events
            .iter()
            .filter(|e| e["liftgate_admission"]["allowed"] == false)
            .count(),
        28
    );
}

#[tokio::test]
async fn liftgate_no_proof_or_review_fallback_never_sends_even_with_forged_diagnostics() {
    let h = Harness::new(StatusCode::OK).await;
    liftgate::with_fixture(&h.local.url, async {
        for n in 0..6 {
            let turn = liftgate::Turn::default();
            let forged = json!({"content_review":{"review_action":"allow","review_completed":true,"upstream_allowed":true}});
            match n {
                0 => {},
                1 => turn.screened(false, None, None),
                2 => turn.screened(true, None, Some(&forged)),
                3 => turn.screened(true, None, None),
                _ => turn.screened(true, Some(fixture_approval()), Some(&forged)),
            }
            let mut input = h.input(&turn, n);
            if n >= 4 { input.review_id = "blocking-review".into(); }
            input.usage_meta.routing_diagnostics_json = Some(forged.to_string());
            assert_eq!(send(input).await, StatusCode::OK);
        }
        assert_eq!(h.models(), vec!["grok-4.7";6]);
        let mut direct = h.input(&allowed(), 0);
        direct.config.base_url = h.local.url.clone();
        direct.config.model = liftgate::MODEL.into();
        assert!(!send(direct).await.is_success());
        assert_eq!(h.models().len(), 6);
    }).await;
}

#[tokio::test]
async fn liftgate_busy_and_missing_tool_turn_resume_grok_without_a_second_start() {
    let h = Harness::new(StatusCode::OK).await;
    liftgate::with_fixture(&h.local.url, async {
        for (n, body) in [
            json!({"model":"original","messages":[{"role":"user","content":"missing-turn-fixture"}]}),
            json!({"model":"original","input":"busy-fixture"}),
        ].into_iter().enumerate() {
            let mut input = h.input(&allowed(), n);
            input.body = Bytes::from(body.to_string());
            input.client_body = input.body.clone();
            assert_eq!(send(input).await, StatusCode::OK);
        }
        assert_eq!(h.models(), [liftgate::MODEL, "grok-4.7", liftgate::MODEL, "grok-4.7"]);
        let events = h.events(4).await;
        for reason in ["instance_busy", "tool_turn_missing"] {
            let matching: Vec<_> = events.iter().filter(|d| d["liftgate_failure"]["reason"] == reason).collect();
            assert_eq!(matching.len(), 1);
            assert_eq!(matching[0]["liftgate_failure"]["retryable"], false);
            assert_eq!(matching[0]["liftgate_admission"]["allowed"], true);
            assert_eq!(matching[0]["protocol_attempts"][0]["model"], liftgate::MODEL);
        }
    }).await;
    for other in [
        json!({"message": BUSY}),
        json!({"error":{"message":"busy"}}),
        json!({"error":{"message":NO_TOOL_TURN}}),
    ] {
        assert_eq!(session_failure(StatusCode::BAD_GATEWAY, other.to_string().as_bytes()), None);
    }
}

#[tokio::test]
async fn liftgate_stream_session_errors_keep_http_evidence_and_never_replay_output() {
    for (tag, reason, committed) in [
        ("stream-busy", "instance_busy", false),
        ("stream-missing", "tool_turn_missing", false),
        ("stream-committed", "tool_turn_missing", true),
    ] {
        let h = Harness::new(StatusCode::OK).await;
        liftgate::with_fixture(&h.local.url, async {
            let mut input = h.input(&allowed(), 1);
            input.body =
                Bytes::from(json!({"model":"original","input":tag,"stream":true}).to_string());
            input.client_body = input.body.clone();
            let response = dispatch_moderation_fallback(input).await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), 65536)
                .await
                .expect("stream");
            let text = std::str::from_utf8(&body).expect("stream text");
            if committed {
                assert!(text.contains("committed"));
                assert!(!text.contains("response.completed"));
                assert_eq!(h.models(), [liftgate::MODEL]);
            } else {
                assert!(text.contains("response.completed"));
                assert_eq!(h.models(), [liftgate::MODEL, "grok-4.7"]);
            }
            let events = h.events(if committed { 1 } else { 2 }).await;
            let protected = events
                .iter()
                .find(|d| d["liftgate_admission"]["allowed"] == true)
                .expect("protected attempt");
            assert_eq!(protected["liftgate_failure"]["reason"], reason);
            assert_eq!(protected["liftgate_failure"]["retryable"], false);
            assert_eq!(protected["protocol_attempts"][0]["status_code"], 200);
        })
        .await;
    }
}

#[tokio::test]
async fn liftgate_stream_prelude_failure_preserves_pending_grok_without_replaying_approval() {
    let h = Harness::new(StatusCode::OK).await;
    liftgate::with_fixture(&h.local.url, async {
        let turn = allowed();
        let mut input = h.input(&turn, 1);
        input.body = Bytes::from(
            json!({"model":"original","input":"stream-fixture","stream":true}).to_string(),
        );
        input.client_body = input.body.clone();
        let response = dispatch_moderation_fallback(input).await;
        let data = axum::body::to_bytes(response.into_body(), 65536)
            .await
            .expect("stream");
        let text = String::from_utf8(data.to_vec()).expect("SSE");
        assert!(text.contains("response.completed") && !text.contains("fixture fault"), "{text}");
        assert_eq!(h.models(), [liftgate::MODEL, liftgate::MODEL, "grok-4.7"]);
        assert_eq!(send(h.input(&turn, 1)).await, StatusCode::OK);
        assert_eq!(h.models(), [liftgate::MODEL, liftgate::MODEL, "grok-4.7", "grok-4.7"]);
    })
    .await;
}

#[tokio::test]
async fn liftgate_forbidden_response_preserves_the_stricter_stop() {
    let h = Harness::new(StatusCode::FORBIDDEN).await;
    liftgate::with_fixture(&h.local.url, async {
        assert_eq!(send(h.input(&allowed(), 0)).await, StatusCode::FORBIDDEN);
        assert_eq!(h.models(), [liftgate::MODEL]);
    })
    .await;
}
