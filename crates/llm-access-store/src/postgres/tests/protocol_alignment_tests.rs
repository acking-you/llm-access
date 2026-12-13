
use super::{super::PostgresControlRepository, *};

#[tokio::test]
async fn retired_ticket_columns_are_removed_without_changing_runtime_or_key_policy() {
    use llm_access_core::store::{AdminKeyPatch, KeyReasoningMode};

    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else { return };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    seed_test_key_bundle(&url).await.expect("test key");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    let mut config = repo.get_admin_runtime_config().await.expect("runtime");
    config.global_request_rpm_limit = 123;
    repo.update_admin_runtime_config(config)
        .await
        .expect("save runtime");
    repo.patch_admin_key("key-1", AdminKeyPatch {
        reasoning_mode: Some(KeyReasoningMode::Force),
        ..Default::default()
    })
    .await
    .expect("save key policy");
    drop(repo);

    // Recreate the retired columns as they existed before migration 116,
    // including enabled state and populated collection settings.
    let client = SqlxClient::connect(&url).await.expect("client");
    client
        .batch_execute(
            "ALTER TABLE llm_runtime_config
                 ADD COLUMN codex_turn_state_json TEXT NOT NULL DEFAULT '{}',
                 ADD COLUMN proxy_groups_json TEXT NOT NULL DEFAULT '[]';
             ALTER TABLE llm_key_route_config
                 ADD COLUMN codex_turn_state_enabled BOOLEAN NOT NULL DEFAULT TRUE;
             UPDATE llm_runtime_config SET
                 codex_turn_state_json = '{\"collection_enabled\":true}',
                 proxy_groups_json = '[{\"id\":\"retired-collector\"}]';
             DELETE FROM llm_access_schema_migrations WHERE version = 116;",
        )
        .await
        .expect("pre-removal schema");
    let restarted = PostgresControlRepository::connect(&url, None)
        .await
        .expect("upgrade old schema");
    let remaining = client
        .query_one(
            "SELECT count(*) FROM information_schema.columns
             WHERE table_schema = current_schema()
               AND table_name IN ('llm_runtime_config', 'llm_key_route_config')
               AND column_name IN
                   ('codex_turn_state_json', 'proxy_groups_json', 'codex_turn_state_enabled')",
            &[],
        )
        .await
        .expect("inspect schema");
    assert_eq!(remaining.get::<_, i64>(0), 0);
    assert_eq!(
        restarted
            .get_admin_runtime_config()
            .await
            .expect("runtime after upgrade")
            .global_request_rpm_limit,
        123
    );
    let key = restarted
        .authenticate_bearer_secret("secret")
        .await
        .expect("authenticate")
        .expect("key");
    assert_eq!(key.reasoning_mode, KeyReasoningMode::Force);
    assert!(!key.kiro_context_compaction_enabled);
    let before = restarted
        .load_key_bundle_by_id("key-1")
        .await
        .expect("query key")
        .expect("key present");
    client
        .batch_execute(
            "UPDATE llm_key_usage_rollups SET billable_tokens = 19 WHERE key_id = 'key-1';
         UPDATE llm_key_route_config SET codex_fast_enabled = TRUE WHERE key_id = 'key-1';",
        )
        .await
        .expect("concurrent usage and historical settings");
    restarted
        .save_key_settings(&before.key, &before.route)
        .await
        .expect("save an earlier read");
    let after = restarted
        .get_admin_key("key-1")
        .await
        .expect("query key")
        .expect("key present");
    assert_eq!(after.reasoning_mode, KeyReasoningMode::Force);
    assert_eq!(after.remaining_billable, 981);
    let row = client
        .query_one("SELECT codex_fast_enabled FROM llm_key_route_config WHERE key_id = 'key-1'", &[
        ])
        .await
        .expect("historical settings");
    assert!(row.get::<_, bool>(0));
}

#[tokio::test]
async fn review_claim_and_key_creation_commit_once_or_roll_back_together() -> anyhow::Result<()> {
    use llm_access_core::store::{
        native::{AdminReviewQueueStore, PublicSubmissionStore},
        AdminReviewQueueAction, NewAdminKey, NewPublicTokenRequest,
    };

    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else { return Ok(()) };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await?;
    let repo = PostgresControlRepository::connect(&url, None).await?;
    repo.create_public_token_request(NewPublicTokenRequest {
        request_id: "wish".into(),
        requester_email: "test@example.invalid".into(),
        requested_quota_billable_limit: 1000,
        request_reason: "test".into(),
        frontend_page_url: None,
        fingerprint: "test".into(),
        client_ip: "127.0.0.1".into(),
        ip_region: String::new(),
        created_at_ms: 1,
    })
    .await?;
    let action = AdminReviewQueueAction {
        admin_note: None,
        updated_at_ms: 2,
    };
    let candidate = |id: &str| NewAdminKey {
        id: id.into(),
        name: id.into(),
        secret: format!("fixture-{id}"),
        key_hash: format!("{:x}", Sha256::digest(format!("fixture-{id}"))),
        provider_type: "kiro".into(),
        protocol_family: "anthropic".into(),
        public_visible: false,
        quota_billable_limit: 1000,
        request_max_concurrency: None,
        request_min_start_interval_ms: None,
        created_at_ms: 2,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
        fallback: Default::default(),
        cursor_cache_hit_rate_bps: 0,
        reasoning_effort: Default::default(),
        reasoning_mode: Default::default(),
    };
    let existing = candidate("existing");
    repo.create_admin_key(existing.clone()).await?;
    assert!(repo
        .issue_admin_token_request("wish", &existing, action.clone())
        .await
        .is_err());
    let Some(request) = repo.get_admin_token_request("wish").await? else {
        anyhow::bail!("request missing")
    };
    assert_eq!(request.status, "pending");
    assert_eq!(request.issued_key_id, None);
    let (a, b) = (candidate("first"), candidate("second"));
    let (one, two) = tokio::join!(
        repo.issue_admin_token_request("wish", &a, action.clone()),
        repo.issue_admin_token_request("wish", &b, action.clone())
    );
    let (one, two) = (one?, two?);
    assert_ne!(one.is_some(), two.is_some());
    assert!(repo
        .reject_admin_token_request("wish", action)
        .await?
        .is_none());
    let rows = repo.list_admin_keys().await?;
    assert_eq!(rows.len(), 2);
    let Some(winner) = one.or(two).and_then(|request| request.issued_key_id) else {
        anyhow::bail!("no winner")
    };
    assert!(rows
        .iter()
        .any(|key| key.id == winner && key.status == "active"));
    Ok(())
}
