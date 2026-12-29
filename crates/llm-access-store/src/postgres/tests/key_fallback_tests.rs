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
    for (term, expected) in [("KEY-1", 1), ("key_1", 0), ("key%", 0)] {
        let page = repo
            .list_admin_keys_filtered_page(
                Some("kiro"),
                &AdminKeyPageQuery {
                    search: Some(term.into()),
                    ..Default::default()
                },
                AdminPageRequest {
                    limit: 1,
                    offset: 0,
                },
            )
            .await
            .expect("literal inventory search");
        assert_eq!((page.total, page.keys.len()), (expected, expected), "{term}");
    }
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
    let mapping = llm_access_core::store::FamilyMapping {
        destination: llm_access_core::store::LIFTGATE_DESTINATION.into(),
        family: llm_access_core::store::ModelFamily::Fable,
        target: "latest:opus".into(),
    };
    config.fallback_model_mappings = vec![mapping.clone()];
    repo.update_admin_runtime_config(config.clone())
        .await
        .expect("save catalog");
    let graph: llm_access_core::store::FallbackGraph = serde_json::from_value(serde_json::json!({
        "start_from_graph":true, "entry":"first", "stages":[{"id":"first", "name":"First", "next":"native", "strategy":"weighted", "nodes":[
            {"id":"node", "provider_type":"custom", "service_id":"service", "weight":100,
             "models":[{"model":"caller-model", "upstream_model":"vendor-model", "weight":30}],
             "policy":{"retries":2, "total_timeout_seconds":60, "allow_moderation_fallback":true}},
            {"id":"managed","provider_type":"cursor","models":[{"model":"caller-model"}],
             "policy":{"allow_thinking_guard_fallback":true},
             "managed_routing":{"strategy":"round_robin","routes":[
                {"id":"build","provider":"grok","model":"grok-4.6","weight":30},
                {"id":"cursor","provider":"cursor","model":"cursor:auto","weight":70}]}}
        ]},{"id":"native","name":"Kiro pool","nodes":[{"id":"native-node","provider_type":"kiro","models":[{"model":"*"}]}]}]
    }))
    .expect("graph");
    graph.validate().expect("valid graph");
    let expected = llm_access_core::store::FallbackConfig {
        enabled: true,
        targets: vec![],
        graph: Some(graph),
        review_pool: Some(Default::default()),
        ..Default::default()
    };
    repo.patch_admin_key("key-1", llm_access_core::store::AdminKeyPatch {
        fallback: Some(expected.clone()),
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
            .fallback,
        expected
    );
    let legacy: String = sqlx_core::query_scalar::query_scalar(
        "SELECT codex_fallback::text FROM llm_key_route_config WHERE key_id='key-1'",
    )
    .fetch_one(&repo.client.pool)
    .await
    .expect("legacy config");
    assert!(!legacy.contains("review_pool"));
    assert!(!legacy.contains("allow_moderation_fallback"));
    assert!(!legacy.contains("allow_thinking_guard_fallback"));
    let saved = restarted
        .get_admin_runtime_config()
        .await
        .expect("config reload");
    assert_eq!(saved.fallback_services[0].api_key, "test-service-secret");
    assert_eq!(saved.fallback_model_mappings.as_slice(), std::slice::from_ref(&mapping));
    assert!(!serde_json::to_string(&saved)
        .expect("valid test fixture")
        .contains("test-service-secret"));
    let mut record = crate::records::RuntimeConfigRecord::default();
    record.apply_admin_runtime_config(&saved);
    let encoded = serde_json::to_vec(&record).expect("private cache serialization");
    let decoded: crate::records::RuntimeConfigRecord =
        serde_json::from_slice(&encoded).expect("valid test fixture");
    assert_eq!(decoded.fallback_services[0].api_key, "test-service-secret");
    assert_eq!(decoded.fallback_model_mappings, [mapping]);
}


#[tokio::test]
async fn kiro_fallback_round_trips_admin_hot_auth_and_restart() {
    use llm_access_core::store::{AdminKeyPatch, FallbackConfig};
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
            .fallback
            .enabled
    );
    for (index, (enabled, sol_pool_fallback)) in
        [(false, true), (true, true), (true, false), (false, false)]
            .into_iter()
            .enumerate()
    {
        let expected = FallbackConfig {
            enabled,
            sol_pool_fallback,
            first_output_timeout_seconds: Some(7),
            ..Default::default()
        };
        let saved = repo
            .patch_admin_key("key-1", AdminKeyPatch {
                fallback: Some(expected.clone()),
                updated_at_ms: updated_at + index as i64 + 1,
                ..Default::default()
            })
            .await
            .expect("patch")
            .expect("key");
        assert_eq!(saved.fallback, expected);
        let legacy: String = sqlx_core::query_scalar::query_scalar(
            "SELECT codex_fallback::text FROM llm_key_route_config WHERE key_id='key-1'",
        )
        .fetch_one(&repo.client.pool)
        .await
        .expect("legacy column");
        assert!(!legacy.contains("sol_pool_fallback"));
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
            assert_eq!(auth.fallback, expected);
            let listed = current
                .list_admin_keys_page(Some("kiro"), AdminPageRequest {
                    limit: 10,
                    offset: 0,
                })
                .await
                .expect("inventory");
            assert_eq!(listed.keys[0].fallback, expected);
        }
    }
}
