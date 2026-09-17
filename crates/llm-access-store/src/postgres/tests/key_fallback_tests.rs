use super::{super::PostgresControlRepository, *};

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
