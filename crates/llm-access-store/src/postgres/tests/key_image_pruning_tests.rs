use llm_access_core::store::{AdminKeyPatch, NewAdminKey};

use super::{super::PostgresControlRepository, *};

#[tokio::test]
async fn kiro_image_pruning_defaults_off_and_round_trips_key_caches() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    seed_test_key_bundle(&url).await.expect("existing key");
    let client = SqlxClient::connect(&url).await.expect("database");
    client
        .batch_execute(
            "ALTER TABLE llm_key_route_config DROP COLUMN kiro_image_pruning_enabled; DELETE FROM \
             llm_access_schema_migrations WHERE version = 127;",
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
            .kiro_image_pruning_enabled
    );
    let key = repo
        .create_admin_key(NewAdminKey {
            kiro_context_compaction_enabled: false,
            kiro_claude_auto_approve_enabled: false,
            kiro_image_pruning_enabled: true,
            kiro_low_load_routing_enabled: true,
            codex_strip_encrypted_content: false,
            id: "image-pruning-key".into(),
            name: "Image pruning test".into(),
            secret: "test-image-pruning-secret".into(),
            key_hash: format!("{:x}", Sha256::digest(b"test-image-pruning-secret")),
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
    assert!(key.kiro_image_pruning_enabled);
    repo.attach_local_dispatch(crate::local_dispatch_cache::LocalDispatchCache::empty());
    for enabled in [true, false, true] {
        let saved = repo
            .patch_admin_key(&key.id, AdminKeyPatch {
                kiro_image_pruning_enabled: Some(enabled),
                updated_at_ms: 2000,
                ..Default::default()
            })
            .await
            .expect("patch")
            .expect("key");
        assert_eq!(saved.kiro_image_pruning_enabled, enabled);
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
                    .kiro_image_pruning_enabled,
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
                .any(|key| key.id == "image-pruning-key"
                    && key.kiro_image_pruning_enabled == enabled));
            let authenticated = current
                .authenticate_bearer_secret("test-image-pruning-secret")
                .await
                .expect("authenticate")
                .expect("key");
            assert_eq!(authenticated.kiro_image_pruning_enabled, enabled);
        }
    }
}
