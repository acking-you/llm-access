use super::{super::PostgresControlRepository, *};

#[tokio::test]
async fn codex_rpm_exemption_round_trips_through_admin_auth_and_restart() {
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
    assert!(!key.codex_account_rpm_exempt);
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
            .codex_account_rpm_exempt
    );
    for enabled in [true, false] {
        let patched = repo
            .patch_admin_key("key-1", llm_access_core::store::AdminKeyPatch {
                codex_account_rpm_exempt: Some(enabled),
                updated_at_ms: key.updated_at + if enabled { 1 } else { 2 },
                ..Default::default()
            })
            .await
            .expect("patch")
            .expect("key");
        assert_eq!(patched.codex_account_rpm_exempt, enabled);
        let auth = repo
            .authenticate_bearer_secret("secret")
            .await
            .expect("auth")
            .expect("key");
        assert_eq!(auth.codex_account_rpm_exempt, enabled);
        assert_eq!(
            cache
                .authenticate(&key.key_hash)
                .expect("local key")
                .codex_account_rpm_exempt,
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
                .codex_account_rpm_exempt,
            enabled
        );
        assert_eq!(
            restarted
                .authenticate_bearer_secret("secret")
                .await
                .expect("fresh auth")
                .expect("key")
                .codex_account_rpm_exempt,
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
                .codex_account_rpm_exempt,
            enabled
        );
    }
}
