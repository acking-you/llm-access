use llm_access_core::{
    provider::ProviderType,
    store::{native::AdminModelCatalogStore, UpstreamModelCatalog},
};

use super::{super::PostgresControlRepository, *};

#[tokio::test]
async fn upstream_model_catalogs_round_trip_and_replace_per_provider() {
    let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&database_url)
        .await
        .expect("isolated database");
    let repo = PostgresControlRepository::connect(&database_url, None)
        .await
        .expect("repository");
    assert!(repo
        .get_upstream_model_catalog(ProviderType::Codex)
        .await
        .expect("empty read")
        .is_none());

    let codex = UpstreamModelCatalog {
        provider_type: ProviderType::Codex,
        catalog: serde_json::json!({"models": [{"slug": "gpt-test", "priority": 1}]}),
        etag: Some("\"etag-1\"".to_string()),
        account_name: "codex-a".to_string(),
        client_version: Some("0.155.1".to_string()),
        synced_at_ms: 10,
    };
    repo.put_upstream_model_catalog(&codex)
        .await
        .expect("insert codex catalog");
    let kiro = UpstreamModelCatalog {
        provider_type: ProviderType::Kiro,
        catalog: serde_json::json!({"models": [{"modelId": "claude-test"}]}),
        etag: None,
        account_name: "kiro-a".to_string(),
        client_version: None,
        synced_at_ms: 20,
    };
    repo.put_upstream_model_catalog(&kiro)
        .await
        .expect("insert kiro catalog");
    let replaced = UpstreamModelCatalog {
        etag: None,
        account_name: "codex-b".to_string(),
        synced_at_ms: 30,
        ..codex
    };
    repo.put_upstream_model_catalog(&replaced)
        .await
        .expect("replace codex catalog");

    assert_eq!(
        repo.get_upstream_model_catalog(ProviderType::Codex)
            .await
            .expect("codex read"),
        Some(replaced)
    );
    assert_eq!(
        repo.get_upstream_model_catalog(ProviderType::Kiro)
            .await
            .expect("kiro read"),
        Some(kiro)
    );
}
