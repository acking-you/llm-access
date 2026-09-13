use llm_access_core::store::{AccountScope, ManagedAccountStore, NewAdminKey};

use super::{super::PostgresControlRepository, *};

#[tokio::test]
async fn antigravity_migration_keeps_secrets_totals_and_disjoint_routes() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated schema");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repo");
    let client = SqlxClient::connect(&url).await.expect("test client");
    // Emulate the last production schema's shared Cursor key classification.
    client.batch_execute(r#"
        INSERT INTO llm_managed_accounts (account_id, upstream_provider, status, source, auth_json, created_at_ms, updated_at_ms)
        VALUES ('ag-control-fixture', 'antigravity', 'active', 'manual', '{"access_token":"ag"}', 1, 1),
               ('cursor-control-fixture', 'cursor', 'active', 'manual', '{"accessToken":"cursor"}', 1, 1)
        ON CONFLICT (account_id) DO NOTHING;
    "#).await.expect("accounts");
    for (id, secret, accounts) in [
        ("ag-owned", "ag-secret", vec!["ag-control-fixture"]),
        ("mixed", "mixed-secret", vec!["ag-control-fixture", "cursor-control-fixture"]),
    ] {
        repo.create_admin_key(NewAdminKey {
            id: id.into(),
            name: id.into(),
            secret: secret.into(),
            key_hash: format!("{id}-hash"),
            provider_type: "cursor".into(),
            protocol_family: "anthropic".into(),
            public_visible: false,
            quota_billable_limit: 1000,
            request_max_concurrency: Some(2),
            request_min_start_interval_ms: None,
            created_at_ms: 1,
        })
        .await
        .expect("key");
        repo.patch_admin_key(id, llm_access_core::store::AdminKeyPatch {
            auto_account_names: Some(Some(accounts.into_iter().map(String::from).collect())),
            updated_at_ms: 2,
            ..Default::default()
        })
        .await
        .expect("route");
    }
    client
        .batch_execute(
            "UPDATE llm_key_usage_rollups SET billable_tokens=37 WHERE key_id='ag-owned';",
        )
        .await
        .expect("usage");
    client
        .batch_execute(include_str!(
            "../../../../llm-access-migrations/migrations/postgres/0092_antigravity_control_plane.\
             sql"
        ))
        .await
        .expect("migration");
    let key = repo
        .get_admin_key("ag-owned")
        .await
        .expect("get")
        .expect("key");
    assert_eq!(key.provider_type, "antigravity");
    assert_eq!(key.secret, "ag-secret");
    assert_eq!(key.remaining_billable, 963);
    assert_eq!(
        repo.get_admin_key("mixed")
            .await
            .expect("get")
            .expect("key")
            .provider_type,
        "cursor"
    );
    let ag = PostgresControlRepository::connect(&url, None)
        .await
        .expect("AG repo")
        .with_managed_account_scope(AccountScope::Antigravity);
    let cursor = PostgresControlRepository::connect(&url, None)
        .await
        .expect("Cursor repo")
        .with_managed_account_scope(AccountScope::Cursor);
    let auth = llm_access_core::store::AuthenticatedKey {
        key_id: key.id,
        key_name: key.name,
        provider_type: key.provider_type,
        protocol_family: "anthropic".into(),
        status: "active".into(),
        quota_billable_limit: 1000,
        billable_tokens_used: 37,
        codex_responses_lite_enabled: false,
        codex_full_request_logging_enabled: false,
        codex_account_rpm_exempt: false,
        kiro_thinking_guard_enabled: false,
        moderation_fallback_enabled: false,
    };
    assert_eq!(
        ag.resolve_cursor_route_candidates(&auth)
            .await
            .expect("AG routes")
            .len(),
        1
    );
    assert!(cursor
        .resolve_cursor_route_candidates(&auth)
        .await
        .expect("Cursor routes")
        .is_empty());
    assert!(cursor
        .get_managed_account("ag-control-fixture")
        .await
        .expect("scoped get")
        .is_none());
    assert!(ag
        .get_managed_account("cursor-control-fixture")
        .await
        .expect("scoped get")
        .is_none());
    let prices = repo.list_admin_model_token_prices().await.expect("prices");
    assert!(prices
        .iter()
        .any(|p| p.provider_type == ProviderType::Antigravity
            && p.model == "gemini-3-flash"
            && p.output_price_per_million_usd == 3.0));
    client.close().await;
}
