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
            kiro_context_compaction_enabled: false,
            kiro_claude_auto_approve_enabled: false,
            kiro_image_pruning_enabled: false,
            kiro_low_load_routing_enabled: true,
            codex_strip_encrypted_content: false,
            codex_fallback: Default::default(),
            cursor_cache_hit_rate_bps: 0,
            reasoning_effort: Default::default(),
            reasoning_mode: Default::default(),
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
    // The fixture replays the older migration on an already-current test
    // schema. Remove the later provider's seeded row to reproduce its input.
    client
        .batch_execute("DELETE FROM llm_model_token_prices WHERE provider_type='opencode';")
        .await
        .expect("restore pre-OpenCode price fixture");
    client
        .batch_execute(include_str!(
            "../../../../llm-access-migrations/migrations/postgres/0092_antigravity_control_plane.\
             sql"
        ))
        .await
        .expect("migration");
    // Restore the current provider constraints and seed for subsequent tests.
    client
        .batch_execute(include_str!(
            "../../../../llm-access-migrations/migrations/postgres/0126_opencode_control_plane.sql"
        ))
        .await
        .expect("restore current provider migration");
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
        request_max_concurrency: None,
        request_min_start_interval_ms: None,
        key_id: key.id,
        key_name: key.name,
        provider_type: key.provider_type,
        protocol_family: "anthropic".into(),
        status: "active".into(),
        quota_billable_limit: 1000,
        billable_tokens_used: 37,
        codex_responses_lite_enabled: false,
        codex_strip_encrypted_content: false,
        codex_full_request_logging_enabled: false,
        codex_account_rpm_exempt: false,
        kiro_thinking_guard_enabled: false,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
        moderation_fallback_enabled: false,
        codex_fallback: Default::default(),
        cursor_cache_hit_rate_bps: 0,
        reasoning_effort: Default::default(),
        reasoning_mode: Default::default(),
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
    let batch = llm_access_core::store::UsageRollupBatch::from_usage_events(
        "ag-control-batch".into(),
        None,
        500,
        &[llm_access_core::usage::UsageEvent {
            provider_type: ProviderType::Antigravity,
            key_id: "ag-owned".into(),
            account_name: Some("ag-control-fixture".into()),
            mapped_model: Some("gemini-3-flash".into()),
            input_uncached_tokens: 2,
            input_cached_tokens: 3,
            output_tokens: 4,
            billable_tokens: 9,
            created_at_ms: 500,
            usage_missing: false,
            ..Default::default()
        }],
    )
    .expect("batch");
    for _ in 0..2 {
        repo.apply_usage_rollup_batches(std::slice::from_ref(&batch))
            .await
            .expect("AG account rollup");
    }
    let account = repo
        .get_admin_account_usage(ProviderType::Antigravity, "ag-control-fixture")
        .await
        .expect("account usage")
        .expect("account");
    assert_eq!(account.billable_tokens, 9);
    assert_eq!(
        (account.input_uncached_tokens, account.input_cached_tokens, account.output_tokens),
        (2, 3, 4)
    );
    assert_eq!(account.unpriced_model_count, 0);
    assert_eq!(
        repo.get_admin_key("ag-owned")
            .await
            .expect("key")
            .expect("key")
            .remaining_billable,
        954
    );
    client.close().await;
}
