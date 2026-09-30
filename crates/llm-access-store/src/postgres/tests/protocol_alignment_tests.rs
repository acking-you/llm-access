use llm_access_core::store::CodexFileOwner;

use super::{super::PostgresControlRepository, *};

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
