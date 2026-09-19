use super::{super::PostgresControlRepository, *};

#[tokio::test]
async fn codex_turn_state_round_trips_through_admin_auth_and_restart() {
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
    assert!(key.codex_turn_state_enabled);
    // The API authenticates through its local replica. Prime that path before
    // toggling the policy so the test also catches stale live key settings.
    let cache = crate::local_dispatch_cache::LocalDispatchCache::empty();
    repo.attach_local_dispatch(std::sync::Arc::clone(&cache));
    assert!(
        repo.authenticate_bearer_secret("secret")
            .await
            .expect("prime local auth")
            .expect("key")
            .codex_turn_state_enabled
    );
    for enabled in [false, true] {
        let patched = repo
            .patch_admin_key("key-1", llm_access_core::store::AdminKeyPatch {
                codex_turn_state_enabled: Some(enabled),
                updated_at_ms: key.updated_at + if enabled { 2 } else { 1 },
                ..Default::default()
            })
            .await
            .expect("patch")
            .expect("key");
        assert_eq!(patched.codex_turn_state_enabled, enabled);
        let auth = repo
            .authenticate_bearer_secret("secret")
            .await
            .expect("auth")
            .expect("key");
        assert_eq!(auth.codex_turn_state_enabled, enabled);
        assert_eq!(
            cache
                .authenticate(&key.key_hash)
                .expect("local key")
                .codex_turn_state_enabled,
            enabled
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
                .codex_turn_state_enabled,
            enabled
        );
        assert_eq!(
            restarted
                .authenticate_bearer_secret("secret")
                .await
                .expect("fresh auth")
                .expect("key")
                .codex_turn_state_enabled,
            enabled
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
                .expect("listed key")
                .codex_turn_state_enabled,
            enabled
        );
    }
    let mut config = repo.get_admin_runtime_config().await.expect("load config");
    assert!(config.codex_turn_state.collection_enabled);
    assert!(!config.codex_turn_state.bind_ticket_to_proxy);
    assert_eq!(
        config.codex_turn_state.refresh_mode,
        llm_access_core::store::TurnStateRefreshMode::Standby
    );
    config.codex_turn_state.collection_enabled = false;
    config.codex_turn_state.bind_ticket_to_proxy = true;
    config.codex_turn_state.collection_model = "probe-model".into();
    config.codex_turn_state.proxy_group_id = Some("group-a".into());
    config.proxy_groups = vec![llm_access_core::store::ProxyGroup {
        id: "group-a".into(),
        name: "Collection".into(),
        enabled: true,
        proxy_config_ids: vec!["proxy-a".into()],
    }];
    repo.update_admin_runtime_config(config.clone())
        .await
        .expect("persist config");
    let restarted = PostgresControlRepository::connect(&database_url, None)
        .await
        .expect("restart");
    let saved = restarted
        .get_admin_runtime_config()
        .await
        .expect("read persisted config");
    assert_eq!(saved.codex_turn_state, config.codex_turn_state);
    assert_eq!(saved.proxy_groups, config.proxy_groups);
}

#[tokio::test]
async fn turn_state_proxy_binding_migration_is_opt_in_and_preserves_other_settings() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    // Persist a row first; a fresh installation has no runtime-config row yet.
    repo.update_admin_runtime_config(
        repo.get_admin_runtime_config()
            .await
            .expect("valid test fixture"),
    )
    .await
    .expect("valid test fixture");
    let client = SqlxClient::connect(&url).await.expect("valid test fixture");
    client.batch_execute(r#"
        DELETE FROM llm_access_schema_migrations WHERE version = 105;
        UPDATE llm_runtime_config SET codex_turn_state_json =
            '{"egress_mode":"state","egress_proxy_config_id":null,"collection_enabled":false,"collection_model":"custom-probe"}';
    "#).await.expect("valid test fixture");
    let migrated = PostgresControlRepository::connect(&url, None)
        .await
        .expect("apply migration");
    let config = migrated
        .get_admin_runtime_config()
        .await
        .expect("valid test fixture");
    assert!(!config.codex_turn_state.bind_ticket_to_proxy);
    assert!(!config.codex_turn_state.collection_enabled);
    assert_eq!(config.codex_turn_state.collection_model, "custom-probe");
    let mut config = config;
    config.codex_turn_state.bind_ticket_to_proxy = true;
    migrated
        .update_admin_runtime_config(config)
        .await
        .expect("valid test fixture");
    let restarted = PostgresControlRepository::connect(&url, None)
        .await
        .expect("valid test fixture");
    assert!(
        restarted
            .get_admin_runtime_config()
            .await
            .expect("valid test fixture")
            .codex_turn_state
            .bind_ticket_to_proxy
    );
}
