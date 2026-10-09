use llm_access_core::store::CodexFileOwner;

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
        codex_strip_encrypted_content: Some(true),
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
    assert!(key.codex_strip_encrypted_content);
    assert_eq!(key.reasoning_mode, KeyReasoningMode::Force);
    assert!(!key.kiro_context_compaction_enabled);
    restarted
        .patch_admin_key("key-1", AdminKeyPatch {
            codex_strip_encrypted_content: Some(false),
            ..Default::default()
        })
        .await
        .expect("write key after upgrade");
    assert!(
        !restarted
            .get_admin_key("key-1")
            .await
            .expect("read key")
            .expect("key")
            .codex_strip_encrypted_content
    );
}

#[tokio::test]
async fn codex_file_owner_persists_across_connections_and_is_key_scoped() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else { return };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    seed_test_key_bundle(&url).await.expect("test key");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    let owner = CodexFileOwner {
        account_name: "upload-account".into(),
        account_id: Some("workspace".into()),
        principal_id: Some("user".into()),
    };
    repo.save_codex_file_owner("key-1", "file-test", &owner)
        .await
        .expect("save");
    repo.save_codex_file_owner("key-1", "file-test", &owner)
        .await
        .expect("idempotent save");
    let restarted = PostgresControlRepository::connect(&url, None)
        .await
        .expect("reconnect");
    assert_eq!(
        restarted
            .get_codex_file_owner("key-1", "file-test")
            .await
            .expect("get"),
        Some(owner.clone())
    );
    assert_eq!(
        restarted
            .get_codex_file_owner("other-key", "file-test")
            .await
            .expect("scope"),
        None
    );
    let mut other = owner.clone();
    other.account_id = Some("other-workspace".into());
    assert!(repo
        .save_codex_file_owner("key-1", "file-test", &other)
        .await
        .is_err());
    let client = SqlxClient::connect(&url).await.expect("client");
    client
        .execute("DELETE FROM llm_keys WHERE key_id = $1", &[&"key-1"])
        .await
        .expect("delete key");
    assert_eq!(
        restarted
            .get_codex_file_owner("key-1", "file-test")
            .await
            .expect("cascade"),
        None
    );
    let prices = restarted
        .list_admin_model_token_prices()
        .await
        .expect("prices");
    let price = prices
        .iter()
        .find(|price| price.model == "gpt-6.1-sol")
        .expect("new model price");
    assert_eq!(
        (
            price.input_price_per_million_usd,
            price.cached_input_price_per_million_usd,
            price.cache_write_input_price_per_million_usd,
            price.output_price_per_million_usd
        ),
        (2.0, 0.1, 2.5, 10.0)
    );
}

#[tokio::test]
async fn protocol_version_migration_advances_old_defaults_and_preserves_operator_pins() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else { return };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    repo.update_admin_runtime_config(llm_access_core::store::AdminRuntimeConfig::default())
        .await
        .expect("seed runtime");
    let client = SqlxClient::connect(&url).await.expect("client");
    let migration = llm_access_migrations::postgres_migrations()
        .iter()
        .find(|migration| migration.version == 115)
        .expect("protocol migration");
    for (old, expected) in [("0.155.1", "0.159.1"), ("0.158.0-custom", "0.158.0-custom")] {
        client
            .execute("UPDATE llm_runtime_config SET codex_client_version = $1", &[&old])
            .await
            .expect("old runtime");
        client
            .batch_execute("DROP TABLE llm_codex_file_owners")
            .await
            .expect("fixture table");
        client
            .batch_execute(migration.sql)
            .await
            .expect("migration");
        assert_eq!(
            repo.get_admin_runtime_config()
                .await
                .expect("runtime")
                .codex_client_version,
            expected
        );
    }
}

#[tokio::test]
async fn codex_0162_migration_advances_only_the_previous_default() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else { return };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    repo.update_admin_runtime_config(llm_access_core::store::AdminRuntimeConfig::default())
        .await
        .expect("seed runtime");
    let client = SqlxClient::connect(&url).await.expect("client");
    let migration = llm_access_migrations::postgres_migrations()
        .iter()
        .find(|migration| migration.version == 120)
        .expect("protocol migration");
    for (old, expected) in [("0.159.1", "0.162.0"), ("0.161.0-custom", "0.161.0-custom")] {
        client
            .execute("UPDATE llm_runtime_config SET codex_client_version = $1", &[&old])
            .await
            .expect("old runtime");
        client
            .batch_execute(migration.sql)
            .await
            .expect("migration");
        assert_eq!(
            repo.get_admin_runtime_config()
                .await
                .expect("valid protocol regression fixture")
                .codex_client_version,
            expected
        );
    }
}
