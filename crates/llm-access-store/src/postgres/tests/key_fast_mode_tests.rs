use llm_access_core::store::{AdminKeyPatch, CodexFastMode, CodexRouteResolveTiming, NewAdminKey};

use super::{super::PostgresControlRepository, *};

#[tokio::test]
async fn codex_fast_mode_defaults_off_and_round_trips_admin_and_dispatch_snapshots() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    let key = repo
        .create_admin_key(NewAdminKey {
            kiro_context_compaction_enabled: false,
            kiro_claude_auto_approve_enabled: false,
            kiro_image_pruning_enabled: false,
            kiro_low_load_routing_enabled: true,
            codex_strip_encrypted_content: false,
            id: "fast-mode-key".into(),
            name: "Fast test".into(),
            secret: "test-fast-secret".into(),
            key_hash: format!("{:x}", Sha256::digest(b"test-fast-secret")),
            provider_type: "codex".into(),
            protocol_family: "openai".into(),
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
    assert_eq!(key.codex_fast_mode, CodexFastMode::ForceOff);
    assert!(!key.codex_fast_enabled);
    let cache = crate::local_dispatch_cache::LocalDispatchCache::empty();
    repo.attach_local_dispatch(cache);
    repo.authenticate_bearer_secret("test-fast-secret")
        .await
        .expect("prime dispatch");
    for mode in [CodexFastMode::ForceOn, CodexFastMode::Passthrough, CodexFastMode::ForceOff] {
        let saved = repo
            .patch_admin_key(&key.id, AdminKeyPatch {
                codex_fast_mode: Some(mode),
                updated_at_ms: 2000,
                ..Default::default()
            })
            .await
            .expect("patch")
            .expect("key");
        assert_eq!(saved.codex_fast_mode, mode);
        assert_eq!(saved.codex_fast_enabled, mode.allows_requested_tier());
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
                    .codex_fast_mode,
                mode
            );
            let listed = current
                .list_admin_keys_page(Some("codex"), AdminPageRequest {
                    limit: 10,
                    offset: 0,
                })
                .await
                .expect("list");
            assert_eq!(listed.keys[0].codex_fast_mode, mode);
            let snapshot = current
                .load_codex_request_snapshot_cached(
                    &key.id,
                    &mut CodexRouteResolveTiming::default(),
                )
                .await
                .expect("snapshot")
                .expect("key");
            assert_eq!(snapshot.codex_fast_mode, mode);
        }
    }
    // Existing clients using the boolean continue to mean allow, never force.
    assert_eq!(
        repo.patch_admin_key(&key.id, AdminKeyPatch {
            codex_fast_enabled: Some(true),
            ..Default::default()
        })
        .await
        .expect("legacy patch")
        .expect("key")
        .codex_fast_mode,
        CodexFastMode::Passthrough
    );
}

#[tokio::test]
async fn codex_fast_migration_preserves_legacy_allow_without_forcing_fast() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    seed_test_key_bundle(&url)
        .await
        .expect("legacy allowed fixture");
    let client = SqlxClient::connect(&url).await.expect("database");
    for (enabled, expected) in
        [(true, CodexFastMode::Passthrough), (false, CodexFastMode::ForceOff)]
    {
        client
            .batch_execute(
                "ALTER TABLE llm_key_route_config DROP COLUMN codex_fast_mode; DELETE FROM \
                 llm_access_schema_migrations WHERE version = 101;",
            )
            .await
            .expect("legacy schema");
        client
            .execute("UPDATE llm_key_route_config SET codex_fast_enabled = $1", &[&enabled])
            .await
            .expect("old toggle");
        let repo = PostgresControlRepository::connect(&url, None)
            .await
            .expect("migrate");
        assert_eq!(
            repo.get_admin_key("key-1")
                .await
                .expect("get")
                .expect("key")
                .codex_fast_mode,
            expected
        );
    }
}
