use llm_access_core::usage::UsageEvent;

use super::{super::PostgresControlRepository, *};

async fn seed_turn_state_proxy_bindings(url: &str) -> Vec<String> {
    seed_test_key_bundle(url).await.expect("key fixture");
    let client = SqlxClient::connect(url).await.expect("fixture connection");
    client.batch_execute(r#"
        UPDATE llm_key_route_config SET codex_turn_state_enabled = TRUE;
        INSERT INTO llm_proxy_configs
            (proxy_config_id, name, proxy_url, status, created_at_ms, updated_at_ms)
        VALUES ('proxy-a', 'A', 'http://127.0.0.1:19001', 'active', 1, 1),
               ('proxy-b', 'B', 'http://127.0.0.1:19002', 'active', 1, 1),
               ('proxy-c', 'C', 'http://127.0.0.1:19003', 'active', 1, 1),
               ('proxy-disabled', 'Disabled', 'http://127.0.0.1:19004', 'disabled', 1, 1);
        INSERT INTO llm_proxy_bindings (provider_type, proxy_config_id, updated_at_ms)
            VALUES ('codex', 'proxy-b', 1);
        INSERT INTO llm_codex_accounts
            (account_name, status, auth_json, settings_json, created_at_ms, updated_at_ms)
        VALUES ('fixed-a', 'active', '{}', '{"proxy_mode":"fixed","proxy_config_id":"proxy-a"}', 1, 1),
               ('duplicate-a', 'disabled', '{}', '{"proxy_mode":"fixed","proxy_config_id":"proxy-a"}', 1, 1),
               ('inherited-b', 'active', '{}', '{}', 1, 1),
               ('direct-c', 'active', '{}', '{"proxy_mode":"none","proxy_config_id":"proxy-c"}', 1, 1),
               ('disabled-proxy', 'active', '{}', '{"proxy_mode":"fixed","proxy_config_id":"proxy-disabled"}', 1, 1),
               ('missing-proxy', 'active', '{}', '{"proxy_mode":"fixed","proxy_config_id":"missing"}', 1, 1);
    "#).await.expect("proxy/account fixtures");
    // Available IDs come from node-scoped proxy resolution, not the global
    // table; the caller excludes disabled node overrides as well.
    vec!["proxy-c".into(), "proxy-b".into(), "proxy-a".into()]
}

#[tokio::test]
async fn turn_state_default_proxy_group_bootstraps_once_and_survives_restart() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    let available = seed_turn_state_proxy_bindings(&url).await;
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    let peer = PostgresControlRepository::connect(&url, None)
        .await
        .expect("peer repository");
    let cache = crate::local_dispatch_cache::LocalDispatchCache::empty();
    repo.attach_local_dispatch(cache);
    let mut config = repo.get_admin_runtime_config().await.expect("config");
    config.codex_turn_state.collection_enabled = true;
    repo.update_admin_runtime_config(config)
        .await
        .expect("enable collector");
    // Concurrent scans must initialize the group once without clobbering it.
    let (first, second) = tokio::join!(
        repo.bootstrap_codex_turn_state_proxy_group(&available),
        peer.bootstrap_codex_turn_state_proxy_group(&available)
    );
    assert_ne!(first.expect("first bootstrap"), second.expect("second bootstrap"));
    let restarted = PostgresControlRepository::connect(&url, None)
        .await
        .expect("restart");
    let mut config = restarted
        .get_admin_runtime_config()
        .await
        .expect("persisted config");
    assert_eq!(config.proxy_groups.len(), 1);
    assert_eq!(config.proxy_groups[0].proxy_config_ids, ["proxy-a", "proxy-b"]);
    assert!(config.proxy_groups[0].enabled);
    assert_eq!(config.codex_turn_state.proxy_group_id.as_deref(), Some("codex-turn-state-default"));
    assert!(!config.codex_turn_state.bind_ticket_to_proxy);
    // Explicitly choosing account egress after bootstrap must remain possible.
    config.codex_turn_state.proxy_group_id = None;
    config.proxy_groups[0].proxy_config_ids = vec!["proxy-b".into()];
    config.proxy_groups[0].name = "Operator's group".into();
    restarted
        .update_admin_runtime_config(config.clone())
        .await
        .expect("operator edit");
    assert!(!repo
        .bootstrap_codex_turn_state_proxy_group(&available)
        .await
        .expect("rescan"));
    let saved = restarted.get_admin_runtime_config().await.expect("read");
    assert_eq!(saved.proxy_groups, config.proxy_groups);
    assert_eq!(saved.codex_turn_state, config.codex_turn_state);
}

#[tokio::test]
async fn turn_state_default_proxy_group_respects_switches_and_existing_config() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    let available = seed_turn_state_proxy_bindings(&url).await;
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    let mut enabled_config = repo.get_admin_runtime_config().await.expect("config");
    enabled_config.codex_turn_state.collection_enabled = true;
    repo.update_admin_runtime_config(enabled_config)
        .await
        .expect("enable collector for key gating checks");
    let client = SqlxClient::connect(&url).await.expect("fixture connection");
    assert!(!repo
        .bootstrap_codex_turn_state_proxy_group(&[])
        .await
        .expect("empty catalog"));
    assert!(!repo
        .bootstrap_codex_turn_state_proxy_group(&["proxy-c".into()])
        .await
        .expect("no bound proxy"));
    for sql in [
        "UPDATE llm_keys SET status = 'disabled'",
        "UPDATE llm_keys SET status = 'active', provider_type = 'kiro'",
        "UPDATE llm_keys SET provider_type = 'codex'; UPDATE llm_key_route_config SET \
         codex_turn_state_enabled = FALSE",
    ] {
        client.batch_execute(sql).await.expect("key state");
        assert!(!repo
            .bootstrap_codex_turn_state_proxy_group(&available)
            .await
            .expect("disabled injection"));
    }
    client
        .batch_execute("UPDATE llm_key_route_config SET codex_turn_state_enabled = TRUE")
        .await
        .expect("enable injection");
    let mut config = repo.get_admin_runtime_config().await.expect("config");
    config.codex_turn_state.collection_enabled = false;
    config.codex_turn_state.collection_model = "custom-collector".into();
    config.codex_turn_state.max_probes_per_round = 3;
    config.account_failure_retry_limit = 7;
    repo.update_admin_runtime_config(config.clone())
        .await
        .expect("save");
    assert!(!repo
        .bootstrap_codex_turn_state_proxy_group(&available)
        .await
        .expect("disabled collector"));
    config.codex_turn_state.collection_enabled = true;
    repo.update_admin_runtime_config(config.clone())
        .await
        .expect("enable collector");
    // Existing-row bootstrap also converges across simultaneous inventory scans.
    let (a, b) = tokio::join!(
        repo.bootstrap_codex_turn_state_proxy_group(&available),
        repo.bootstrap_codex_turn_state_proxy_group(&available)
    );
    assert_ne!(a.expect("scan a"), b.expect("scan b"));
    let saved = repo.get_admin_runtime_config().await.expect("read");
    config.codex_turn_state.proxy_group_id = saved.codex_turn_state.proxy_group_id.clone();
    assert_eq!(saved.codex_turn_state, config.codex_turn_state);
    assert_eq!(saved.account_failure_retry_limit, 7);
    assert_eq!(saved.proxy_groups[0].proxy_config_ids, ["proxy-a", "proxy-b"]);
}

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
    assert!(!key.codex_turn_state_enabled);
    assert!(!key.codex_strip_encrypted_content);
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
            .codex_turn_state_enabled
    );
    for enabled in [true, false] {
        let patched = repo
            .patch_admin_key("key-1", llm_access_core::store::AdminKeyPatch {
                codex_turn_state_enabled: Some(enabled),
                codex_strip_encrypted_content: Some(!enabled),
                updated_at_ms: key.updated_at + if enabled { 1 } else { 2 },
                ..Default::default()
            })
            .await
            .expect("patch")
            .expect("key");
        assert_eq!(patched.codex_turn_state_enabled, enabled);
        assert_eq!(patched.codex_strip_encrypted_content, !enabled);
        let auth = repo
            .authenticate_bearer_secret("secret")
            .await
            .expect("auth")
            .expect("key");
        assert_eq!(auth.codex_turn_state_enabled, enabled);
        assert_eq!(auth.codex_strip_encrypted_content, !enabled);
        assert_eq!(
            cache
                .authenticate(&key.key_hash)
                .expect("local key")
                .codex_strip_encrypted_content,
            !enabled
        );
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
        assert_eq!(
            restarted
                .get_admin_key("key-1")
                .await
                .expect("read")
                .expect("key")
                .codex_strip_encrypted_content,
            !enabled
        );
        assert_eq!(
            restarted
                .authenticate_bearer_secret("secret")
                .await
                .expect("auth")
                .expect("key")
                .codex_strip_encrypted_content,
            !enabled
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
                .codex_strip_encrypted_content,
            !enabled
        );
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
    assert!(!config.codex_turn_state.collection_enabled);
    assert!(!config.codex_turn_state.bind_ticket_to_proxy);
    assert_eq!(
        config.codex_turn_state.refresh_mode,
        llm_access_core::store::TurnStateRefreshMode::Standby
    );
    config.codex_turn_state.collection_enabled = true;
    config.codex_turn_state.bind_ticket_to_proxy = true;
    config.codex_turn_state.collection_model = "probe-model".into();
    config.codex_turn_state.proxy_group_id = Some("group-a".into());
    config.proxy_groups = vec![llm_access_core::store::ProxyGroup {
        proxy_weights: std::collections::BTreeMap::from([("proxy-a".into(), 9)]),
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
async fn turn_state_missing_ticket_migration_preserves_other_settings() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repo");
    let mut config = repo.get_admin_runtime_config().await.expect("config");
    config.codex_turn_state.state_fallback = llm_access_core::store::TurnStateFallback::Strict;
    config.codex_turn_state.collection_model = "custom-collection-model".into();
    config.codex_turn_state.bind_ticket_to_proxy = true;
    repo.update_admin_runtime_config(config.clone())
        .await
        .expect("save old policy");
    let client = SqlxClient::connect(&url).await.expect("client");
    client
        .batch_execute("DELETE FROM llm_access_schema_migrations WHERE version = 106")
        .await
        .expect("migration marker");
    let restarted = PostgresControlRepository::connect(&url, None)
        .await
        .expect("apply migration");
    let saved = restarted.get_admin_runtime_config().await.expect("saved");
    config.codex_turn_state.state_fallback = llm_access_core::store::TurnStateFallback::ModelChain;
    assert_eq!(saved.codex_turn_state, config.codex_turn_state);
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

#[tokio::test]
async fn turn_state_background_rollup_persists_account_only_and_replay_is_idempotent() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    seed_turn_state_proxy_bindings(&url).await;
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    let event = UsageEvent {
        event_id: "turn-state-probe".into(),
        provider_type: ProviderType::Codex,
        account_name: Some("fixed-a".into()),
        model: Some("gpt-6-astra".into()),
        created_at_ms: 1,
        input_uncached_tokens: 12,
        input_cached_tokens: 8,
        output_tokens: 3,
        ..Default::default()
    };
    let batch = UsageRollupBatch::from_usage_events(
        "probe-batch".into(),
        None,
        1,
        std::slice::from_ref(&event),
    )
    .expect("batch");
    assert!(batch.deltas.is_empty());
    assert_eq!(
        repo.apply_usage_rollup_batches(std::slice::from_ref(&batch))
            .await
            .expect("persist")
            .applied_batch_count,
        1
    );
    assert_eq!(
        repo.apply_usage_rollup_batches(std::slice::from_ref(&batch))
            .await
            .expect("replay")
            .already_applied_batch_count,
        1
    );
    let usage = repo
        .get_admin_account_usage(ProviderType::Codex, "fixed-a")
        .await
        .expect("usage")
        .expect("account");
    assert_eq!(
        (usage.input_uncached_tokens, usage.input_cached_tokens, usage.output_tokens),
        (12, 8, 3)
    );
    assert_eq!(usage.billable_tokens, 0);
    // The direct store path follows the same account-only ownership rule.
    repo.apply_usage_rollups_batch(&[event])
        .await
        .expect("direct rollup");
    let usage = repo
        .get_admin_account_usage(ProviderType::Codex, "fixed-a")
        .await
        .expect("usage")
        .expect("account");
    assert_eq!(
        (usage.input_uncached_tokens, usage.input_cached_tokens, usage.output_tokens),
        (24, 16, 6)
    );
    let client = SqlxClient::connect(&url).await.expect("connection");
    let rows = client
        .query("SELECT key_id FROM llm_key_usage_rollups WHERE key_id = ''", &[])
        .await
        .expect("key rollups");
    assert!(rows.is_empty());
}

#[tokio::test]
async fn turn_state_idle_lease_migration_covers_ttl_and_preserves_longer_settings() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repo");
    repo.update_admin_runtime_config(repo.get_admin_runtime_config().await.expect("defaults"))
        .await
        .expect("runtime row");
    let client = SqlxClient::connect(&url).await.expect("client");
    for (old, expected) in [
        (serde_json::json!({}), 3600),
        (serde_json::json!({"idle_lifetime_seconds":1800}), 3600),
        (serde_json::json!({"idle_lifetime_seconds":7200}), 7200),
        (
            serde_json::json!({"idle_lifetime_seconds":300,"state_ttl_seconds":600,"refresh_before_seconds":120}),
            600,
        ),
    ] {
        let mut old = old;
        old["collection_model"] = serde_json::json!("custom-probe");
        old["bind_ticket_to_proxy"] = serde_json::json!(true);
        // This fixture intentionally bypasses the new validation to represent
        // stored configuration from the previous version.
        client
            .batch_execute(&format!(
                "DELETE FROM llm_access_schema_migrations WHERE version = 107; UPDATE \
                 llm_runtime_config SET codex_turn_state_json = '{}';",
                old
            ))
            .await
            .expect("old config");
        let migrated = PostgresControlRepository::connect(&url, None)
            .await
            .expect("migration");
        let saved = migrated
            .get_admin_runtime_config()
            .await
            .expect("saved")
            .codex_turn_state;
        assert_eq!(saved.idle_lifetime_seconds, expected);
        assert_eq!(saved.collection_model, "custom-probe");
        assert!(saved.bind_ticket_to_proxy);
        assert!(saved.validate(&[]).is_ok());
    }
}

#[tokio::test]
async fn turn_state_opt_in_migration_disables_existing_switches_and_preserves_settings() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    seed_test_key_bundle(&url).await.expect("key fixture");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    let mut config = repo.get_admin_runtime_config().await.expect("config");
    config.codex_turn_state.collection_enabled = true;
    config.codex_turn_state.collection_model = "custom-model".into();
    config.codex_turn_state.state_fallback = llm_access_core::store::TurnStateFallback::Strict;
    repo.update_admin_runtime_config(config.clone())
        .await
        .expect("old config");
    let client = SqlxClient::connect(&url).await.expect("fixture connection");
    client
        .batch_execute(
            "UPDATE llm_key_route_config SET codex_turn_state_enabled = TRUE, \
             codex_strip_encrypted_content = TRUE",
        )
        .await
        .expect("old key");
    let migration = llm_access_migrations::postgres_migrations()
        .iter()
        .find(|m| m.version == 112)
        .expect("migration");
    client
        .batch_execute(migration.sql)
        .await
        .expect("migration applies");
    let key = repo
        .get_admin_key("key-1")
        .await
        .expect("read")
        .expect("key");
    assert!(!key.codex_turn_state_enabled);
    assert!(key.codex_strip_encrypted_content);
    config.codex_turn_state.collection_enabled = false;
    let saved = repo
        .get_admin_runtime_config()
        .await
        .expect("migrated config");
    assert_eq!(saved.codex_turn_state, config.codex_turn_state);
    repo.patch_admin_key("key-1", llm_access_core::store::AdminKeyPatch {
        codex_turn_state_enabled: Some(true),
        updated_at_ms: key.updated_at + 1,
        ..Default::default()
    })
    .await
    .expect("explicit opt in");
    config.codex_turn_state.collection_enabled = true;
    repo.update_admin_runtime_config(config.clone())
        .await
        .expect("explicit collection");
    let restarted = PostgresControlRepository::connect(&url, None)
        .await
        .expect("restart");
    assert!(
        restarted
            .get_admin_key("key-1")
            .await
            .expect("valid turn-state opt-in fixture")
            .expect("valid turn-state opt-in fixture")
            .codex_turn_state_enabled
    );
    assert_eq!(
        restarted
            .get_admin_runtime_config()
            .await
            .expect("valid turn-state opt-in fixture")
            .codex_turn_state,
        config.codex_turn_state
    );
}
