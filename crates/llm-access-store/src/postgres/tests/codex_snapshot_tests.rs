use llm_access_core::store::{AdminCodexAccountPatch, CodexRateLimitStatus, PublicStatusStore};

use super::{super::PostgresControlRepository, *};

#[tokio::test]
async fn disabled_codex_account_retains_quota_and_subscription_across_reconnect() {
    let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&database_url)
        .await
        .expect("isolated database");
    seed_test_codex_account_page_fixture(&database_url)
        .await
        .expect("accounts");
    // Synthetic unsigned ID token: entitlement ends 2026-10-01, independent exp.
    let token = "header.eyJleHAiOjE5MDAwMDAwMDAsImh0dHBzOi8vYXBpLm9wZW5haS5jb20vYXV0aCI6eyJjaGF0Z3B0X3N1YnNjcmlwdGlvbl9hY3RpdmVfdW50aWwiOiIyMDI2LTEwLTAxVDAwOjAwOjAwWiIsImNoYXRncHRfc3Vic2NyaXB0aW9uX2xhc3RfY2hlY2tlZCI6IjIwMjYtMDktMTFUMDA6MDA6MDBaIn19.sig";
    let client = SqlxClient::connect(&database_url).await.expect("database");
    client
        .execute(
            r#"UPDATE llm_codex_accounts SET auth_json = jsonb_set(
                jsonb_set(auth_json, '{tokens}', '{"id_token":"stale-nested-fixture"}'::jsonb),
                '{id_token}', to_jsonb($1::text)) WHERE account_name = 'codex-new'"#,
            &[&token],
        )
        .await
        .expect("ID token snapshot");
    let repo = PostgresControlRepository::connect(&database_url, None)
        .await
        .expect("repository");
    let mut snapshot: CodexRateLimitStatus =
        repo.codex_rate_limit_status().await.expect("snapshot");
    snapshot.buckets = serde_json::from_value(serde_json::json!([{
        "account_name":"codex-new", "limit_id":"codex", "limit_name":null, "display_name":"Codex", "is_primary":true,
        "plan_type":"Pro", "credits":null,
        "primary":{"used_percent":30.0,"remaining_percent":70.0,"window_duration_mins":300,"resets_at":1790812800},
        "secondary":{"used_percent":20.0,"remaining_percent":80.0,"window_duration_mins":10080,"resets_at":1790899200}
    }])).expect("buckets");
    repo.save_codex_rate_limit_status(snapshot.clone())
        .await
        .expect("persist snapshot");
    repo.patch_admin_codex_account("codex-new", AdminCodexAccountPatch {
        status: Some("disabled".into()),
        updated_at_ms: 1000,
        ..Default::default()
    })
    .await
    .expect("disable");
    drop(repo);
    let restarted = PostgresControlRepository::connect(&database_url, None)
        .await
        .expect("reconnect");
    assert_eq!(
        restarted
            .codex_rate_limit_status()
            .await
            .expect("durable snapshot"),
        snapshot
    );
    let account = restarted
        .get_admin_codex_account("codex-new")
        .await
        .expect("lookup")
        .expect("account");
    assert_eq!(account.status, "disabled");
    assert_eq!(account.subscription.as_ref().and_then(|s| s.active_until), Some(1790812800000));
    let page = AdminPageRequest {
        limit: 10,
        offset: 0,
    };
    let all = restarted.list_admin_codex_accounts().await.expect("list");
    let paged = restarted
        .list_admin_codex_accounts_page(page)
        .await
        .expect("page");
    let filtered = restarted
        .list_admin_codex_accounts_filtered_page(
            &AdminCodexAccountPageQuery {
                search: Some("codex-new".into()),
                ..Default::default()
            },
            page,
        )
        .await
        .expect("filtered snapshot");
    for accounts in [all, paged.accounts, filtered.accounts.clone()] {
        let row = accounts
            .iter()
            .find(|a| a.name == "codex-new")
            .expect("disabled listed");
        assert_eq!(row.subscription, account.subscription);
    }
    assert_eq!(filtered.accounts[0].plan_type.as_deref(), Some("Pro"));
    assert_eq!(filtered.accounts[0].primary_remaining_percent, Some(70.0));
    assert_eq!(filtered.accounts[0].last_usage_success_at, Some(400));
}

#[tokio::test]
async fn codex_version_migration_advances_old_default_but_preserves_custom_value() {
    let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&database_url)
        .await
        .expect("isolated database");
    let client = SqlxClient::connect(&database_url).await.expect("database");
    let repo = PostgresControlRepository::connect(&database_url, None)
        .await
        .expect("repository");
    repo.update_admin_runtime_config(Default::default())
        .await
        .expect("persist runtime config fixture");
    // Each version migration advances only the default it supersedes, so the
    // 0.153.4 -> 0.154.0 -> 0.155.1 chain replays end to end while a
    // custom operator value stays untouched.
    for (version, expected) in
        [("0.153.4", "0.155.1"), ("0.154.0", "0.155.1"), ("0.152.0", "0.152.0")]
    {
        client
            .execute("UPDATE llm_runtime_config SET codex_client_version = $1", &[&version])
            .await
            .expect("version");
        client
            .batch_execute("DELETE FROM llm_access_schema_migrations WHERE version IN (88, 103)")
            .await
            .expect("replay migration");
        let repo = PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("migration");
        assert_eq!(
            repo.get_admin_runtime_config()
                .await
                .expect("config")
                .codex_client_version,
            expected
        );
    }
}
