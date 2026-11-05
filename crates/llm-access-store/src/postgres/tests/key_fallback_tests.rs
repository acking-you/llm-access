use super::{super::PostgresControlRepository, *};

#[tokio::test]
async fn reasoning_mode_round_trips_through_lists_hot_auth_and_restart() {
    use llm_access_core::store::{AdminKeyPageQuery, AdminKeyPatch, KeyReasoningMode};
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    seed_test_key_bundle(&url).await.expect("fixture");
    let client = SqlxClient::connect(&url).await.expect("test database");
    client
        .batch_execute(
            "UPDATE llm_keys SET provider_type = 'kiro', protocol_family = 'anthropic' WHERE \
             key_id = 'key-1'",
        )
        .await
        .expect("Kiro fixture");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    let cache = crate::local_dispatch_cache::LocalDispatchCache::empty();
    repo.attach_local_dispatch(std::sync::Arc::clone(&cache));
    let key = repo
        .get_admin_key("key-1")
        .await
        .expect("read")
        .expect("key");
    assert_eq!(key.reasoning_mode, KeyReasoningMode::Default);
    repo.authenticate_bearer_secret("secret")
        .await
        .expect("prime auth")
        .expect("key");
    for (index, mode) in [
        KeyReasoningMode::Force,
        KeyReasoningMode::Passthrough,
        KeyReasoningMode::Default,
        KeyReasoningMode::Cap,
    ]
    .into_iter()
    .enumerate()
    {
        let patched = repo
            .patch_admin_key("key-1", AdminKeyPatch {
                reasoning_mode: Some(mode),
                updated_at_ms: key.updated_at + index as i64 + 1,
                ..Default::default()
            })
            .await
            .expect("patch")
            .expect("key");
        assert_eq!(patched.reasoning_mode, mode);
        assert_eq!(patched.reasoning_effort, key.reasoning_effort);
        assert_eq!(
            repo.authenticate_bearer_secret("secret")
                .await
                .expect("authenticate")
                .expect("key")
                .reasoning_mode,
            mode
        );
        assert_eq!(
            cache
                .authenticate(&key.key_hash)
                .expect("cached key")
                .reasoning_mode,
            mode
        );
        let restarted = PostgresControlRepository::connect(&url, None)
            .await
            .expect("restart");
        assert_eq!(
            restarted
                .authenticate_bearer_secret("secret")
                .await
                .expect("fresh auth")
                .expect("key")
                .reasoning_mode,
            mode
        );
        let listed = restarted
            .list_admin_keys_page(Some("kiro"), AdminPageRequest {
                limit: 10,
                offset: 0,
            })
            .await
            .expect("Kiro inventory");
        assert_eq!(listed.keys[0].reasoning_mode, mode);
        let filtered = restarted
            .list_admin_keys_filtered_page(
                Some("kiro"),
                &AdminKeyPageQuery::default(),
                AdminPageRequest {
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .expect("Kiro inventory with summaries");
        assert_eq!(filtered.keys[0].reasoning_mode, mode);
    }
}

#[tokio::test]
async fn fallback_graph_and_service_credentials_survive_storage_cache_and_restart() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    seed_test_key_bundle(&url).await.expect("fixture");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    let mut config = repo.get_admin_runtime_config().await.expect("config");
    config.fallback_services = llm_access_core::store::normalize_fallback_services(
        vec![serde_json::from_value(serde_json::json!({
            "id":"service", "name":"Test", "base_url":"https://example.test/v1",
            "protocol":"responses", "api_key":"test-service-secret"
        }))
        .expect("service")],
        &[],
    )
    .expect("normalize");
    repo.update_admin_runtime_config(config.clone())
        .await
        .expect("save catalog");
    let graph: llm_access_core::store::FallbackGraph = serde_json::from_value(serde_json::json!({
        "start_from_graph":true, "entry":"first", "stages":[{"id":"first", "name":"First", "next":"native", "strategy":"weighted", "nodes":[
            {"id":"node", "provider_type":"custom", "service_id":"service", "weight":100,
             "models":[{"model":"caller-model", "upstream_model":"vendor-model", "weight":30}],
             "policy":{"retries":2, "total_timeout_seconds":60}},
            {"id":"managed","provider_type":"cursor","models":[{"model":"caller-model"}],
             "managed_routing":{"strategy":"round_robin","routes":[
                {"id":"build","provider":"grok","model":"grok-4.6","weight":30},
                {"id":"bot","provider":"grok_bot","model":"grok-4.20","weight":70}]}}
        ]},{"id":"native","name":"Codex pool","nodes":[{"id":"native-node","provider_type":"codex","models":[{"model":"*"}]}]}]
    }))
    .expect("graph");
    graph.validate().expect("valid graph");
    let expected = llm_access_core::store::CodexFallbackConfig {
        enabled: true,
        targets: vec![],
        graph: Some(graph),
        ..Default::default()
    };
    repo.patch_admin_key("key-1", llm_access_core::store::AdminKeyPatch {
        codex_fallback: Some(expected.clone()),
        updated_at_ms: 10,
        ..Default::default()
    })
    .await
    .expect("patch")
    .expect("key");
    let restarted = PostgresControlRepository::connect(&url, None)
        .await
        .expect("restart");
    assert_eq!(
        restarted
            .authenticate_bearer_secret("secret")
            .await
            .expect("auth")
            .expect("key")
            .codex_fallback,
        expected
    );
    let saved = restarted
        .get_admin_runtime_config()
        .await
        .expect("config reload");
    assert_eq!(saved.fallback_services[0].api_key, "test-service-secret");
    assert!(!serde_json::to_string(&saved)
        .expect("valid test fixture")
        .contains("test-service-secret"));
    let mut record = crate::records::RuntimeConfigRecord::default();
    record.apply_admin_runtime_config(&saved);
    let encoded = serde_json::to_vec(&record).expect("private cache serialization");
    let decoded: crate::records::RuntimeConfigRecord =
        serde_json::from_slice(&encoded).expect("valid test fixture");
    assert_eq!(decoded.fallback_services[0].api_key, "test-service-secret");
}

#[tokio::test]
async fn codex_key_fallback_round_trips_through_admin_auth_and_restart() {
    let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&database_url)
        .await
        .expect("isolated database");
    seed_test_key_bundle(&database_url)
        .await
        .expect("key fixture");
    let repo = PostgresControlRepository::connect(&database_url, None)
        .await
        .expect("repository");
    let key = repo
        .get_admin_key("key-1")
        .await
        .expect("read")
        .expect("key");
    assert!(!key.codex_fallback.enabled);
    assert_eq!(key.reasoning_effort, llm_access_core::store::KeyReasoningEffort::Medium);
    // The API authenticates through its local replica. Prime that path before
    // toggling the policy so the test also catches stale live key settings.
    let cache = crate::local_dispatch_cache::LocalDispatchCache::empty();
    repo.attach_local_dispatch(std::sync::Arc::clone(&cache));
    assert!(
        !repo
            .authenticate_bearer_secret("secret")
            .await
            .expect("prime local auth")
            .expect("key")
            .codex_fallback
            .enabled
    );
    for enabled in [true, false] {
        let mut expected = llm_access_core::store::CodexFallbackConfig {
            enabled,
            ..Default::default()
        };
        expected.review_kiro_key_id = enabled.then(|| "kiro-key-review".to_string());
        expected.first_output_timeout_seconds = if enabled { Some(7) } else { None };
        let effort = if enabled {
            llm_access_core::store::KeyReasoningEffort::Low
        } else {
            llm_access_core::store::KeyReasoningEffort::Xhigh
        };
        expected.targets.reverse();
        expected.targets[0].model = "gemini-custom-model".into();
        let patched = repo
            .patch_admin_key("key-1", llm_access_core::store::AdminKeyPatch {
                codex_fallback: Some(expected.clone()),
                reasoning_effort: Some(effort),
                cursor_cache_hit_rate_bps: Some(if enabled { 7500 } else { 0 }),
                request_max_concurrency: Some(Some(7)),
                request_min_start_interval_ms: Some(Some(12)),
                updated_at_ms: key.updated_at + if enabled { 1 } else { 2 },
                ..Default::default()
            })
            .await
            .expect("patch")
            .expect("key");
        assert_eq!(patched.codex_fallback, expected);
        // Existing independently deployed binaries still deserialize the
        // fallback JSON with deny_unknown_fields; the selector must be stored
        // separately and never appear in their input.
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct PreviousFallback {
            graph: Option<serde_json::Value>,
            enabled: bool,
            first_output_timeout_seconds: Option<u64>,
            targets: Vec<serde_json::Value>,
        }
        let raw_client = SqlxClient::connect(&database_url)
            .await
            .expect("test database");
        let row = raw_client
            .query_one(
                "SELECT codex_fallback::text, review_kiro_key_id FROM llm_key_route_config WHERE \
                 key_id = $1",
                &[&"key-1"],
            )
            .await
            .expect("raw policy");
        let raw: String = row.get(0);
        let selector: Option<String> = row.get(1);
        let previous: PreviousFallback =
            serde_json::from_str(&raw).expect("old reader accepts policy");
        assert_eq!(previous.enabled, enabled);
        assert_eq!(previous.graph.is_some(), expected.graph.is_some());
        assert_eq!(previous.first_output_timeout_seconds, expected.first_output_timeout_seconds);
        assert_eq!(previous.targets.len(), expected.targets.len());
        assert_eq!(selector, expected.review_kiro_key_id);
        assert_eq!(patched.reasoning_effort, effort);
        let rate = if enabled { 7500 } else { 0 };
        assert_eq!(patched.cursor_cache_hit_rate_bps, rate);
        let auth = repo
            .authenticate_bearer_secret("secret")
            .await
            .expect("auth")
            .expect("key");
        assert_eq!(auth.codex_fallback, expected);
        assert_eq!(auth.reasoning_effort, effort);
        assert_eq!(
            cache
                .authenticate(&key.key_hash)
                .expect("valid test fixture")
                .reasoning_effort,
            effort
        );
        assert_eq!(auth.cursor_cache_hit_rate_bps, rate);
        assert_eq!(
            cache
                .authenticate(&key.key_hash)
                .expect("test fixture")
                .cursor_cache_hit_rate_bps,
            rate
        );
        assert_eq!(auth.request_max_concurrency, Some(7));
        assert_eq!(auth.request_min_start_interval_ms, Some(12));
        assert_eq!(
            cache
                .authenticate(&key.key_hash)
                .expect("local key")
                .codex_fallback,
            expected
        );
        let restarted = PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("restart");
        assert_eq!(
            restarted
                .get_admin_key("key-1")
                .await
                .expect("read")
                .expect("key")
                .codex_fallback,
            expected
        );
        assert_eq!(
            restarted
                .authenticate_bearer_secret("secret")
                .await
                .expect("fresh auth")
                .expect("key")
                .codex_fallback,
            expected
        );
        let listed = restarted
            .list_admin_keys_page(Some("codex"), AdminPageRequest {
                limit: 10,
                offset: 0,
            })
            .await
            .expect("page");
        assert_eq!(
            listed
                .keys
                .iter()
                .find(|key| key.id == "key-1")
                .expect("valid test fixture")
                .reasoning_effort,
            effort
        );
        assert_eq!(
            listed
                .keys
                .iter()
                .find(|key| key.id == "key-1")
                .expect("test fixture")
                .cursor_cache_hit_rate_bps,
            rate
        );
        assert_eq!(
            listed
                .keys
                .iter()
                .find(|key| key.id == "key-1")
                .expect("listed key")
                .codex_fallback,
            expected
        );
    }
}

#[tokio::test]
async fn kiro_fallback_round_trips_admin_hot_auth_and_restart() {
    use llm_access_core::store::{AdminKeyPatch, CodexFallbackConfig};
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    seed_test_key_bundle(&url).await.expect("fixture");
    SqlxClient::connect(&url)
        .await
        .expect("test database")
        .batch_execute(
            "UPDATE llm_keys SET provider_type = 'kiro', protocol_family = 'anthropic' WHERE \
             key_id = 'key-1'",
        )
        .await
        .expect("Kiro fixture");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    repo.attach_local_dispatch(crate::local_dispatch_cache::LocalDispatchCache::empty());
    let updated_at = repo
        .get_admin_key("key-1")
        .await
        .expect("read")
        .expect("key")
        .updated_at;
    assert!(
        !repo
            .authenticate_bearer_secret("secret")
            .await
            .expect("auth")
            .expect("key")
            .codex_fallback
            .enabled
    );
    for enabled in [true, false] {
        let expected = CodexFallbackConfig {
            enabled,
            first_output_timeout_seconds: Some(7),
            ..Default::default()
        };
        let saved = repo
            .patch_admin_key("key-1", AdminKeyPatch {
                codex_fallback: Some(expected.clone()),
                updated_at_ms: updated_at + if enabled { 1 } else { 2 },
                ..Default::default()
            })
            .await
            .expect("patch")
            .expect("key");
        assert_eq!(saved.codex_fallback, expected);
        let restarted = PostgresControlRepository::connect(&url, None)
            .await
            .expect("restart");
        for current in [&repo, &restarted] {
            let auth = current
                .authenticate_bearer_secret("secret")
                .await
                .expect("auth")
                .expect("key");
            assert_eq!(auth.provider_type, "kiro");
            assert_eq!(auth.codex_fallback, expected);
            let listed = current
                .list_admin_keys_page(Some("kiro"), AdminPageRequest {
                    limit: 10,
                    offset: 0,
                })
                .await
                .expect("inventory");
            assert_eq!(listed.keys[0].codex_fallback, expected);
        }
    }
}
