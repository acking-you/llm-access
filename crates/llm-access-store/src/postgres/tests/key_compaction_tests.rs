use llm_access_core::store::{AdminKeyPatch, NewAdminKey};

use super::{super::PostgresControlRepository, *};

#[tokio::test]
async fn kiro_budget_compaction_defaults_off_and_round_trips_key_caches() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    seed_test_key_bundle(&url).await.expect("existing key");
    let client = SqlxClient::connect(&url).await.expect("database");
    client
        .batch_execute(
            "ALTER TABLE llm_key_route_config DROP COLUMN kiro_context_compaction_enabled; DELETE \
             FROM llm_access_schema_migrations WHERE version = 114;",
        )
        .await
        .expect("old schema");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("migrate");
    assert!(
        !repo
            .get_admin_key("key-1")
            .await
            .expect("get")
            .expect("key")
            .kiro_context_compaction_enabled
    );
    let key = repo
        .create_admin_key(NewAdminKey {
            kiro_context_compaction_enabled: true,
            kiro_claude_auto_approve_enabled: false,
            kiro_image_pruning_enabled: false,
            kiro_low_load_routing_enabled: true,
            codex_strip_encrypted_content: false,
            id: "compaction-key".into(),
            name: "Compaction test".into(),
            secret: "test-compaction-secret".into(),
            key_hash: format!("{:x}", Sha256::digest(b"test-compaction-secret")),
            provider_type: "kiro".into(),
            protocol_family: "anthropic".into(),
            public_visible: false,
            quota_billable_limit: 1000,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            codex_fallback: Default::default(),
            cursor_cache_hit_rate_bps: 0,
            reasoning_effort: Default::default(),
            reasoning_mode: Default::default(),
            created_at_ms: 1000,
        })
        .await
        .expect("create enabled key");
    assert!(key.kiro_context_compaction_enabled);
    repo.attach_local_dispatch(crate::local_dispatch_cache::LocalDispatchCache::empty());
    for enabled in [true, false, true] {
        let saved = repo
            .patch_admin_key(&key.id, AdminKeyPatch {
                kiro_context_compaction_enabled: Some(enabled),
                updated_at_ms: 2000,
                ..Default::default()
            })
            .await
            .expect("patch")
            .expect("key");
        assert_eq!(saved.kiro_context_compaction_enabled, enabled);
        let restarted = PostgresControlRepository::connect(&url, None)
            .await
            .expect("reconnect");
        for current in [&repo, &restarted] {
            assert_eq!(
                current
                    .get_admin_key(&key.id)
                    .await
                    .expect("get")
                    .expect("key")
                    .kiro_context_compaction_enabled,
                enabled
            );
            let listed = current
                .list_admin_keys_page(Some("kiro"), AdminPageRequest {
                    limit: 10,
                    offset: 0,
                })
                .await
                .expect("list");
            assert!(listed
                .keys
                .iter()
                .any(|key| key.id == "compaction-key"
                    && key.kiro_context_compaction_enabled == enabled));
            let authenticated = current
                .authenticate_bearer_secret("test-compaction-secret")
                .await
                .expect("authenticate")
                .expect("key");
            assert_eq!(authenticated.kiro_context_compaction_enabled, enabled);
        }
    }
}

#[tokio::test]
async fn claude_auto_approval_migrates_default_off_and_round_trips_key_caches() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else { return };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    seed_test_key_bundle(&url).await.expect("existing key");
    let client = SqlxClient::connect(&url).await.expect("database");
    client
        .batch_execute(
            "ALTER TABLE llm_key_route_config DROP COLUMN kiro_claude_auto_approve_enabled; \
             DELETE FROM llm_access_schema_migrations WHERE version = 123;",
        )
        .await
        .expect("old schema");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("migrate");
    assert!(
        !repo
            .get_admin_key("key-1")
            .await
            .expect("get")
            .expect("key")
            .kiro_claude_auto_approve_enabled
    );
    let key = repo
        .create_admin_key(NewAdminKey {
            kiro_context_compaction_enabled: false,
            kiro_claude_auto_approve_enabled: true,
            kiro_image_pruning_enabled: false,
            kiro_low_load_routing_enabled: true,
            codex_strip_encrypted_content: false,
            id: "auto-approve-key".into(),
            name: "Auto approval test".into(),
            secret: "test-auto-approval-secret".into(),
            key_hash: format!("{:x}", Sha256::digest(b"test-auto-approval-secret")),
            provider_type: "kiro".into(),
            protocol_family: "anthropic".into(),
            public_visible: false,
            quota_billable_limit: 1000,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            codex_fallback: Default::default(),
            cursor_cache_hit_rate_bps: 0,
            reasoning_effort: Default::default(),
            reasoning_mode: Default::default(),
            created_at_ms: 1000,
        })
        .await
        .expect("create");
    assert!(key.kiro_claude_auto_approve_enabled);
    repo.attach_local_dispatch(crate::local_dispatch_cache::LocalDispatchCache::empty());
    for enabled in [true, false, true] {
        let saved = repo
            .patch_admin_key(&key.id, AdminKeyPatch {
                kiro_claude_auto_approve_enabled: Some(enabled),
                updated_at_ms: 2000,
                ..Default::default()
            })
            .await
            .expect("patch")
            .expect("key");
        assert_eq!(saved.kiro_claude_auto_approve_enabled, enabled);
        let restarted = PostgresControlRepository::connect(&url, None)
            .await
            .expect("reconnect");
        for current in [&repo, &restarted] {
            assert_eq!(
                current
                    .get_admin_key(&key.id)
                    .await
                    .expect("get")
                    .expect("key")
                    .kiro_claude_auto_approve_enabled,
                enabled
            );
            let listed = current
                .list_admin_keys_page(Some("kiro"), AdminPageRequest {
                    limit: 10,
                    offset: 0,
                })
                .await
                .expect("list");
            assert!(listed.keys.iter().any(|key| key.id == "auto-approve-key"
                && key.kiro_claude_auto_approve_enabled == enabled));
            let authenticated = current
                .authenticate_bearer_secret("test-auto-approval-secret")
                .await
                .expect("auth")
                .expect("key");
            assert_eq!(authenticated.kiro_claude_auto_approve_enabled, enabled);
            assert!(
                !current
                    .get_admin_key("key-1")
                    .await
                    .expect("get")
                    .expect("other key")
                    .kiro_claude_auto_approve_enabled
            );
        }
    }
}
