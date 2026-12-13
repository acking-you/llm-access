//! Isolated PostgreSQL and fake upstream coverage for the standalone gateway.
use std::{
    path::Path,
    process::Stdio,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use axum::{
    extract::{Json, State},
    http::StatusCode,
    routing::post,
    Router,
};
use llm_access_core::{
    provider::ProviderType,
    store::{
        AccountScope, AdminAccountUsageStore, AdminConfigStore, AdminKeyPatch, AdminKeyStore,
        ManagedAccountProvider, ManagedAccountStore, NewAdminKey, NewManagedAccount,
    },
};
use llm_access_store::postgres::PostgresControlRepository;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::{process::Command, sync::Notify};

fn request(state: &str) -> Value {
    json!({"model":"jev-1.13-free","input":[{"type":"text","text":state}],"questions":[{
        "type":"choice","name":"outcome","instructions":"classify",
        "choices":[{"value":"allow"},{"value":"prompt_exfiltration"}]
    }]})
}

#[derive(Default)]
struct UpstreamState {
    slow: Notify,
    retry_attempts: AtomicUsize,
    failover_attempts: AtomicUsize,
}

async fn fake_upstream(
    State(state): State<Arc<UpstreamState>>,
    Json(body): Json<Value>,
) -> (StatusCode, [(axum::http::HeaderName, &'static str); 1], Json<Value>) {
    if body["state"] == "slow" {
        state.slow.notify_one();
        tokio::time::sleep(Duration::from_millis(800)).await;
    }
    if body["state"] == "limited" {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            [(axum::http::header::RETRY_AFTER, "3")],
            Json(json!({"error":"private detail"})),
        );
    }
    let retryable = (body["state"] == "retry"
        && state.retry_attempts.fetch_add(1, Ordering::Relaxed) < 2)
        || (body["state"] == "failover"
            && state.failover_attempts.fetch_add(1, Ordering::Relaxed) < 9);
    if retryable {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(axum::http::header::RETRY_AFTER, "0")],
            Json(json!({"error":"private detail"})),
        );
    }
    (
        StatusCode::OK,
        [(axum::http::header::RETRY_AFTER, "0")],
        Json(json!({
            "model":"jev-1.13-free","answers":{"outcome":{"type":"choice","choice":"allow",
                "probabilities":{"allow":0.9,"prompt_exfiltration":0.1},"confidence":0.9}},
            "usage":{"input_tokens":20,"output_tokens":4,"cost":0.0},"id":"synthetic"
        })),
    )
}

#[tokio::test]
async fn gateway_auth_decision_failures_and_disconnected_usage_are_recorded() {
    let Ok(url) = std::env::var("TEST_OPENCODE_POSTGRES_URL") else {
        eprintln!(
            "skipping gateway integration test: isolated TEST_OPENCODE_POSTGRES_URL is not set"
        );
        return;
    };
    llm_access_store::initialize_postgres_target(&url)
        .await
        .expect("initialize isolated database");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("control repository");
    let accounts = PostgresControlRepository::connect(&url, None)
        .await
        .expect("account repository")
        .with_managed_account_scope(AccountScope::Opencode);
    let suffix = uuid::Uuid::new_v4().to_string();
    let account = format!("opencode-fixture-{suffix}");
    let key_id = format!("opencode-key-fixture-{suffix}");
    let key_secret = format!("fixture-secret-{suffix}");
    accounts
        .create_managed_account(NewManagedAccount {
            name: account.clone(),
            upstream_provider: ManagedAccountProvider::Opencode,
            label: None,
            email: None,
            user_id: None,
            source: "test".into(),
            auth_json: r#"{"access_token":"synthetic-upstream-credential"}"#.into(),
            request_max_concurrency: Some(4),
            request_min_start_interval_ms: None,
            request_rpm_limit: 60,
            proxy_mode: "none".into(),
            proxy_config_id: None,
            created_at_ms: 1,
        })
        .await
        .expect("test account");
    repo.create_admin_key(NewAdminKey {
        id: key_id.clone(),
        name: "test key".into(),
        secret: key_secret.clone(),
        key_hash: format!("{:x}", Sha256::digest(key_secret.as_bytes())),
        provider_type: "opencode".into(),
        protocol_family: "openai".into(),
        public_visible: false,
        quota_billable_limit: 1_000,
        request_max_concurrency: Some(4),
        request_min_start_interval_ms: None,
        created_at_ms: 1,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
        fallback: Default::default(),
        cursor_cache_hit_rate_bps: 0,
        reasoning_effort: Default::default(),
        reasoning_mode: Default::default(),
    })
    .await
    .expect("test key");
    repo.patch_admin_key(&key_id, AdminKeyPatch {
        auto_account_names: Some(Some(vec![account.clone()])),
        moderation_enabled: Some(false),
        updated_at_ms: 2,
        ..Default::default()
    })
    .await
    .expect("bind account")
    .expect("key");

    let failover_accounts: Vec<_> = (0..4)
        .map(|index| format!("opencode-failover-{index}-{suffix}"))
        .collect();
    for name in &failover_accounts {
        accounts
            .create_managed_account(NewManagedAccount {
                name: name.clone(),
                upstream_provider: ManagedAccountProvider::Opencode,
                label: None,
                email: None,
                user_id: None,
                source: "test".into(),
                auth_json: r#"{"access_token":"synthetic-upstream-credential"}"#.into(),
                request_max_concurrency: Some(4),
                request_min_start_interval_ms: None,
                request_rpm_limit: 60,
                proxy_mode: "none".into(),
                proxy_config_id: None,
                created_at_ms: 1,
            })
            .await
            .expect("failover account");
    }
    let failover_key_id = format!("opencode-failover-key-{suffix}");
    let failover_secret = format!("failover-secret-{suffix}");
    repo.create_admin_key(NewAdminKey {
        id: failover_key_id.clone(),
        name: "test failover".into(),
        secret: failover_secret.clone(),
        key_hash: format!("{:x}", Sha256::digest(failover_secret.as_bytes())),
        provider_type: "opencode".into(),
        protocol_family: "openai".into(),
        public_visible: false,
        quota_billable_limit: 1_000,
        request_max_concurrency: Some(4),
        request_min_start_interval_ms: None,
        created_at_ms: 1,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
        fallback: Default::default(),
        cursor_cache_hit_rate_bps: 0,
        reasoning_effort: Default::default(),
        reasoning_mode: Default::default(),
    })
    .await
    .expect("failover key");
    repo.patch_admin_key(&failover_key_id, AdminKeyPatch {
        auto_account_names: Some(Some(failover_accounts.clone())),
        moderation_enabled: Some(false),
        updated_at_ms: 2,
        ..Default::default()
    })
    .await
    .expect("bind failover accounts")
    .expect("failover key");

    let review_key_id = format!("review-key-fixture-{suffix}");
    let review_secret = format!("review-secret-{suffix}");
    let fallback = llm_access_core::store::FallbackConfig {
        review_opencode_key_id: Some(key_id.clone()),
        ..Default::default()
    };
    repo.create_admin_key(NewAdminKey {
        id: review_key_id.clone(),
        name: "test reviewer".into(),
        secret: review_secret.clone(),
        key_hash: format!("{:x}", Sha256::digest(review_secret.as_bytes())),
        provider_type: "kiro".into(),
        protocol_family: "anthropic".into(),
        public_visible: false,
        quota_billable_limit: 1_000,
        request_max_concurrency: Some(1),
        request_min_start_interval_ms: None,
        created_at_ms: 1,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
        fallback,
        cursor_cache_hit_rate_bps: 0,
        reasoning_effort: Default::default(),
        reasoning_mode: Default::default(),
    })
    .await
    .expect("review key");
    let reviewer = repo
        .patch_admin_key(&review_key_id, AdminKeyPatch {
            moderation_enabled: Some(false),
            kiro_thinking_guard_enabled: Some(false),
            updated_at_ms: 2,
            ..Default::default()
        })
        .await
        .expect("configure private Kiro reviewer")
        .expect("reviewer");
    assert!(reviewer.is_kiro_reviewer());
    let original_config = repo.get_admin_runtime_config().await.expect("config");
    let mut config = original_config.clone();
    config.kiro_review_key_id = Some(review_key_id.clone());
    config.global_request_rpm_limit = 5;
    repo.update_admin_runtime_config(config)
        .await
        .expect("review config");

    let upstream_state = Arc::new(UpstreamState::default());
    let app = Router::new()
        .route("/inference/systemone/v1/systemone", post(fake_upstream))
        .with_state(upstream_state.clone());
    let upstream = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("upstream listener");
    let upstream_addr = upstream.local_addr().expect("upstream address");
    let server =
        tokio::spawn(async move { axum::serve(upstream, app).await.expect("upstream server") });
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("free port");
    let gateway_addr = listener.local_addr().expect("gateway address");
    drop(listener);
    let root = tempfile::tempdir().expect("state directory");
    let mut gateway = Command::new(env!("CARGO_BIN_EXE_llm-access-opencode-gateway"))
        .args([
            "serve",
            "--bind",
            &gateway_addr.to_string(),
            "--state-root",
            root.path().to_str().expect("path"),
        ])
        .env("LLM_ACCESS_CONTROL_DATABASE_URL", &url)
        .env("OPENCODE_API_ORIGIN", format!("http://{upstream_addr}"))
        .env("STATICFLOW_LOG_DIR", root.path().join("runtime-logs"))
        .env_remove("LLM_ACCESS_REQUEST_CACHE_URL")
        .env_remove("HTTP_PROXY")
        .env_remove("HTTPS_PROXY")
        .env_remove("ALL_PROXY")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("gateway");
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("http client");
    let base = format!("http://{gateway_addr}");
    let healthy = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(response) = client.get(format!("{base}/healthz")).send().await {
                if response.status() == StatusCode::NO_CONTENT {
                    break;
                }
            }
            assert!(gateway.try_wait().expect("gateway state").is_none(), "gateway exited");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    healthy.expect("gateway health");

    let version: Value = client
        .get(format!("{base}/version"))
        .send()
        .await
        .expect("version")
        .json()
        .await
        .expect("version json");
    assert_eq!(version["service"], "llm-access-opencode-gateway");
    assert_eq!(version["version"], env!("CARGO_PKG_VERSION"));

    let models = client
        .get(format!("{base}/v1/models"))
        .bearer_auth(&key_secret)
        .send()
        .await
        .expect("models");
    assert_eq!(models.status(), StatusCode::OK);
    let models: Value = models.json().await.expect("model list");
    assert_eq!(models["data"][0]["id"], "jev-1.13-free");
    let planned_usage_id = format!("llm-usage-{}", uuid::Uuid::new_v4());
    let review_id = format!("review-{suffix}");
    let reviewed = client
        .post(format!("{base}/v1/decisions"))
        .bearer_auth(&key_secret)
        .header("x-llm-review-key-id", &review_key_id)
        .header("x-llm-review-id", &review_id)
        .header("x-llm-review-global-admitted", "1")
        .header("x-llm-review-usage-id", &planned_usage_id)
        .json(&request("review"))
        .send()
        .await
        .expect("review decision");
    assert_eq!(reviewed.status(), StatusCode::OK);
    assert_eq!(reviewed.headers()["x-usage-id"], planned_usage_id.as_str());

    // Five ordinary admissions below must still fit in the configured RPM
    // budget: the trusted review already consumed its original admission.
    let response = client
        .post(format!("{base}/v1/decisions"))
        .bearer_auth(&key_secret)
        .json(&request("normal"))
        .send()
        .await
        .expect("decision");
    assert_eq!(response.status(), StatusCode::OK);
    let usage_id = response
        .headers()
        .get("x-usage-id")
        .expect("usage id")
        .to_str()
        .expect("id")
        .to_owned();
    let decision: Value = response.json().await.expect("decision json");
    assert_eq!(decision["data"]["answers"][0]["choice"], "allow");
    let retried = client
        .post(format!("{base}/v1/decisions"))
        .bearer_auth(&key_secret)
        .json(&request("retry"))
        .send()
        .await
        .expect("retried decision");
    assert_eq!(retried.status(), StatusCode::OK);
    let retry_usage_id = retried.headers()["x-usage-id"]
        .to_str()
        .expect("retry usage id")
        .to_owned();
    let failover = client
        .post(format!("{base}/v1/decisions"))
        .bearer_auth(&failover_secret)
        .json(&request("failover"))
        .send()
        .await
        .expect("failover decision");
    assert_eq!(failover.status(), StatusCode::OK);
    let failover_usage_id = failover.headers()["x-usage-id"]
        .to_str()
        .expect("failover usage id")
        .to_owned();
    let limited = client
        .post(format!("{base}/v1/decisions"))
        .bearer_auth(&key_secret)
        .json(&request("limited"))
        .send()
        .await
        .expect("limited");
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(limited.headers()["retry-after"], "3");
    assert!(!limited.text().await.expect("error").contains("private"));
    let unauthorized = client
        .post(format!("{base}/v1/decisions"))
        .json(&request("normal"))
        .send()
        .await
        .expect("auth error");
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    let public_error = unauthorized
        .text()
        .await
        .expect("error body")
        .to_ascii_lowercase();
    assert!(["kiro", "cursor", "opencode"]
        .iter()
        .all(|internal| !public_error.contains(internal)));

    let pending = tokio::spawn({
        let client = client.clone();
        let base = base.clone();
        let secret = key_secret.clone();
        async move {
            client
                .post(format!("{base}/v1/decisions"))
                .bearer_auth(secret)
                .json(&request("slow"))
                .send()
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), upstream_state.slow.notified())
        .await
        .expect("upstream started");
    pending.abort();
    // Shutdown must drain the detached request before flushing its accounting.
    let pid = gateway.id().expect("gateway pid").to_string();
    assert!(Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .await
        .expect("signal")
        .success());
    assert!(tokio::time::timeout(Duration::from_secs(20), gateway.wait())
        .await
        .expect("drain")
        .expect("exit")
        .success());
    let files = llm_usage_journal::collect_journal_file_lists(&root.path().join("usage-journal"))
        .expect("journal files");
    let mut events = Vec::new();
    for file in files.active.iter().chain(&files.sealed) {
        let report = llm_usage_journal::JournalPreviewReader::open(Path::new(&file.path))
            .expect("journal")
            .read_last_events(20)
            .expect("events");
        events.extend(report.events);
    }
    let event = events
        .iter()
        .find(|event| event.event_id == usage_id)
        .expect("logged decision");
    assert_eq!(event.account_name.as_deref(), Some(account.as_str()));
    assert_eq!(event.provider_type, ProviderType::Opencode);
    assert!(event.full_request_json.is_none());
    let review_event = events
        .iter()
        .find(|event| event.event_id == planned_usage_id)
        .expect("review decision is logged under its reserved usage id");
    let diagnostics: Value = serde_json::from_str(
        review_event
            .routing_diagnostics_json
            .as_deref()
            .expect("review diagnostics"),
    )
    .expect("diagnostics json");
    assert_eq!(diagnostics["review_id"], review_id);
    assert_eq!(diagnostics["review_key_id"], review_key_id);
    assert_eq!(diagnostics["billing_scope"], "provider_cost");
    let retried_event = events
        .iter()
        .find(|event| event.event_id == retry_usage_id)
        .expect("retried usage");
    assert_eq!(retried_event.retry.same_account_retry_count, 2);
    assert_eq!(retried_event.retry.same_account_retry_delay_ms, 300);
    let failover_event = events
        .iter()
        .find(|event| event.event_id == failover_usage_id)
        .expect("failover usage");
    assert_eq!(failover_event.retry.same_account_retry_count, 6);
    assert_eq!(failover_event.retry.same_account_retry_delay_ms, 900);
    assert_eq!(failover_event.quota_failover_count, 3);
    let failover_diagnostics: Value = serde_json::from_str(
        failover_event
            .routing_diagnostics_json
            .as_deref()
            .expect("failover diagnostics"),
    )
    .expect("diagnostics json");
    let attempts: Vec<_> = failover_diagnostics["transport_attempts"]
        .as_array()
        .expect("attempts")
        .iter()
        .filter(|attempt| attempt["kind"] == "upstream_attempt")
        .collect();
    assert_eq!(attempts.len(), 10);
    for chunk in attempts[..9].chunks(3) {
        assert_eq!(chunk[0]["account_name"], chunk[1]["account_name"]);
        assert_eq!(chunk[1]["account_name"], chunk[2]["account_name"]);
        assert!(chunk.iter().all(|attempt| attempt["status_code"] == 503));
    }
    assert_eq!(attempts[9]["status_code"], 200);
    assert_eq!(attempts[9]["total_attempt"], 10);
    assert!(events.iter().any(|event| event.status_code == 429));
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event.status_code, 200 | 499))
            .count(),
        5,
        "terminal events: {:?}",
        events
            .iter()
            .map(|event| (event.status_code, event.input_uncached_tokens, event.output_tokens))
            .collect::<Vec<_>>()
    );
    assert!(
        events
            .iter()
            .any(|event| event.status_code == 499
                && event.stream.downstream_disconnect == Some(true)),
        "client cancellation must be visible in the usage record"
    );
    let usage = repo
        .get_admin_account_usage(ProviderType::Opencode, &account)
        .await
        .expect("usage query")
        .expect("account");
    assert_eq!(
        (usage.input_uncached_tokens, usage.output_tokens, usage.billable_tokens),
        (80, 16, 96)
    );
    assert_eq!(
        repo.get_admin_key(&key_id)
            .await
            .expect("key query")
            .expect("key")
            .remaining_billable,
        904
    );
    assert_eq!(
        repo.get_admin_key(&failover_key_id)
            .await
            .expect("failover key query")
            .expect("failover key")
            .remaining_billable,
        976
    );
    assert_eq!(
        repo.get_admin_key(&review_key_id)
            .await
            .expect("review key query")
            .expect("review key")
            .remaining_billable,
        1_000
    );

    repo.update_admin_runtime_config(original_config)
        .await
        .expect("restore config");
    repo.delete_admin_key(&review_key_id)
        .await
        .expect("remove review key");
    repo.delete_admin_key(&failover_key_id)
        .await
        .expect("remove failover key");
    for name in failover_accounts {
        accounts
            .delete_managed_account(&name)
            .await
            .expect("remove failover account");
    }
    repo.delete_admin_key(&key_id)
        .await
        .expect("remove test key");
    accounts
        .delete_managed_account(&account)
        .await
        .expect("remove test account");
    server.abort();
}
