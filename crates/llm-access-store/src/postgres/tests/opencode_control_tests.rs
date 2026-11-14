use llm_access_core::store::{
    AccountScope, AdminKeyPatch, ManagedAccountProvider, ManagedAccountStore, NewAdminKey,
    NewManagedAccount,
};

use super::{super::PostgresControlRepository, *};

#[tokio::test]
async fn opencode_control_plane_is_isolated_and_usage_is_counted_once() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url)
        .await
        .expect("isolated schema and migrations");
    seed_test_key_bundle(&url)
        .await
        .expect("review key fixture");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    let opencode = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository")
        .with_managed_account_scope(AccountScope::Opencode);
    let cursor = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository")
        .with_managed_account_scope(AccountScope::Cursor);
    opencode
        .create_managed_account(NewManagedAccount {
            name: "opencode-test-account".into(),
            upstream_provider: ManagedAccountProvider::Opencode,
            label: None,
            email: None,
            user_id: None,
            source: "manual".into(),
            auth_json: r#"{"access_token":"fixture-token"}"#.into(),
            request_max_concurrency: Some(2),
            request_min_start_interval_ms: None,
            request_rpm_limit: 30,
            proxy_mode: "none".into(),
            proxy_config_id: None,
            created_at_ms: 1,
        })
        .await
        .expect("create account");
    assert!(cursor
        .get_managed_account("opencode-test-account")
        .await
        .expect("scope")
        .is_none());
    let account = opencode
        .get_managed_account("opencode-test-account")
        .await
        .expect("get")
        .expect("account");
    assert!(account.has_access_token);
    assert!(!serde_json::to_string(&account)
        .expect("view")
        .contains("fixture-token"));
    let client = SqlxClient::connect(&url).await.expect("test client");
    let row = sqlx_core::query::query(
        "SELECT COUNT(*) AS count FROM llm_oauth_sessions WHERE managed_account_name = \
         'opencode-test-account'",
    )
    .fetch_one(&client.pool)
    .await
    .expect("OAuth query");
    assert_eq!(sqlx_core::row::Row::get::<i64, _>(&row, "count"), 0);

    repo.create_admin_key(NewAdminKey {
        id: "opencode-test-key".into(),
        name: "opencode-test-key".into(),
        secret: "fixture-key".into(),
        key_hash: format!("{:x}", Sha256::digest(b"fixture-key")),
        provider_type: "opencode".into(),
        protocol_family: "openai".into(),
        public_visible: false,
        quota_billable_limit: 1000,
        request_max_concurrency: Some(2),
        request_min_start_interval_ms: None,
        created_at_ms: 1,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
        codex_strip_encrypted_content: false,
        codex_fallback: Default::default(),
        cursor_cache_hit_rate_bps: 0,
        reasoning_effort: Default::default(),
        reasoning_mode: Default::default(),
    })
    .await
    .expect("create key");
    repo.patch_admin_key("opencode-test-key", AdminKeyPatch {
        auto_account_names: Some(Some(vec!["opencode-test-account".into()])),
        updated_at_ms: 2,
        ..Default::default()
    })
    .await
    .expect("route")
    .expect("key");
    let mut fallback = repo
        .get_admin_key("key-1")
        .await
        .expect("get")
        .expect("review key")
        .codex_fallback;
    fallback.review_opencode_key_id = Some("opencode-test-key".into());
    repo.patch_admin_key("key-1", AdminKeyPatch {
        codex_fallback: Some(fallback.clone()),
        updated_at_ms: 3,
        ..Default::default()
    })
    .await
    .expect("patch review")
    .expect("review key");
    let restarted = PostgresControlRepository::connect(&url, None)
        .await
        .expect("restart");
    assert_eq!(
        restarted
            .authenticate_bearer_secret("secret")
            .await
            .expect("auth")
            .expect("review key")
            .codex_fallback,
        fallback
    );
    let row = sqlx_core::query::query(
        "SELECT codex_fallback::text AS fallback FROM llm_key_route_config WHERE key_id = 'key-1'",
    )
    .fetch_one(&client.pool)
    .await
    .expect("stored config");
    let stored: String = sqlx_core::row::Row::get(&row, "fallback");
    assert!(
        !stored.contains("review_opencode_key_id"),
        "older binaries must decode the fallback JSON"
    );
    let auth = restarted
        .authenticate_bearer_secret("fixture-key")
        .await
        .expect("auth")
        .expect("key");
    let candidates = opencode
        .resolve_cursor_route_candidates(&auth)
        .await
        .expect("routes");
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].account_name, "opencode-test-account");
    assert!(cursor
        .resolve_cursor_route_candidates(&auth)
        .await
        .expect("cursor routes")
        .is_empty());

    let batch = UsageRollupBatch::from_usage_events("opencode-test-batch".into(), None, 500, &[
        llm_access_core::usage::UsageEvent {
            provider_type: ProviderType::Opencode,
            key_id: "opencode-test-key".into(),
            account_name: Some("opencode-test-account".into()),
            mapped_model: Some("jev-1.13-free".into()),
            input_uncached_tokens: 20,
            output_tokens: 4,
            billable_tokens: 24,
            created_at_ms: 500,
            usage_missing: false,
            ..Default::default()
        },
    ])
    .expect("rollup");
    for _ in 0..2 {
        repo.apply_usage_rollup_batches(std::slice::from_ref(&batch))
            .await
            .expect("idempotent rollup");
    }
    let usage = repo
        .get_admin_account_usage(ProviderType::Opencode, "opencode-test-account")
        .await
        .expect("usage")
        .expect("account");
    assert_eq!(
        (usage.input_uncached_tokens, usage.output_tokens, usage.billable_tokens),
        (20, 4, 24)
    );
    assert_eq!(usage.unpriced_model_count, 0);
    assert_eq!(
        repo.get_admin_key("opencode-test-key")
            .await
            .expect("get")
            .expect("key")
            .remaining_billable,
        976
    );
    client.close().await;
}
