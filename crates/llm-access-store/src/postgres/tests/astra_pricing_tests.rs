use llm_access_core::store::UpsertAdminModelTokenPrice;

use super::{super::PostgresControlRepository, *};

#[tokio::test]
async fn astra_pricing_buckets_merge_replay_and_reprice_without_double_counting() {
    let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&database_url)
        .await
        .expect("isolated Astra pricing fixture");
    seed_test_key_bundle(&database_url)
        .await
        .expect("isolated Astra pricing fixture");
    let repo = PostgresControlRepository::connect(&database_url, None)
        .await
        .expect("isolated Astra pricing fixture");
    let client = SqlxClient::connect(&database_url)
        .await
        .expect("isolated Astra pricing fixture");
    client.batch_execute(r#"INSERT INTO llm_codex_accounts (
        account_name, account_id, status, auth_json, settings_json, created_at_ms, updated_at_ms
    ) VALUES ('astra-account', 'astra-account', 'active', '{"access_token":"test"}'::jsonb,
        '{"auth_refresh_enabled":true,"route_weight_tier":"auto","proxy_mode":"inherit"}'::jsonb, 1, 1)"#).await.expect("isolated Astra pricing fixture");

    let prices = repo
        .list_admin_model_token_prices()
        .await
        .expect("isolated Astra pricing fixture");
    let price = prices
        .iter()
        .find(|price| price.model == "gpt-6-astra")
        .expect("isolated Astra pricing fixture");
    // This test intentionally changes a price later. The shared schema keeps
    // price rows across fixture resets, so establish this test's own rates.
    let seeded_provider = price.provider_type;
    repo.upsert_admin_model_token_price(UpsertAdminModelTokenPrice {
        provider_type: seeded_provider,
        model: "gpt-6-astra".into(),
        input_price_per_million_usd: 10.0,
        cached_input_price_per_million_usd: 1.0,
        cache_write_input_price_per_million_usd: 12.5,
        output_price_per_million_usd: 50.0,
        updated_at_ms: 1,
    })
    .await
    .expect("isolated Astra pricing fixture");
    let prices = repo
        .list_admin_model_token_prices()
        .await
        .expect("isolated Astra pricing fixture");
    let price = prices
        .iter()
        .find(|price| price.model == "gpt-6-astra")
        .expect("isolated Astra pricing fixture");
    assert_eq!(price.input_price_per_million_usd, 10.0);
    assert_eq!(price.cached_input_price_per_million_usd, 1.0);
    assert_eq!(price.cache_write_input_price_per_million_usd, 12.5);
    assert_eq!(price.output_price_per_million_usd, 50.0);

    let standard = AccountModelUsageRollupDelta {
        provider_type: "codex".into(),
        account_name: "astra-account".into(),
        model: "gpt-6-astra".into(),
        pricing_tier: "standard".into(),
        cache_write_input_tokens: 100_000,
        input_uncached_tokens: 200_000,
        input_cached_tokens: 50_000,
        output_tokens: 10_000,
        billable_tokens: 255_000,
        usage_missing_events: 0,
        credit_total: 0.0,
        credit_missing_events: 0,
        credit_accounting_recorded: false,
        last_used_at_ms: Some(1),
    };
    let mut long_priority = standard.clone();
    long_priority.pricing_tier = "long_context_priority".into();
    long_priority.cache_write_input_tokens = 200_000;
    long_priority.input_uncached_tokens = 300_000;
    long_priority.input_cached_tokens = 100_000;
    long_priority.output_tokens = 20_000;
    let batch = UsageRollupBatch {
        batch_id: "astra-pricing-1".into(),
        source_node_id: None,
        created_at_ms: 1,
        source_event_count: 2,
        deltas: vec![],
        last_used_at_ms_counts: vec![],
        account_model_deltas: vec![standard.clone(), long_priority],
    };
    assert_eq!(
        repo.apply_usage_rollup_batches(std::slice::from_ref(&batch))
            .await
            .expect("isolated Astra pricing fixture")
            .applied_batch_count,
        1
    );
    assert_eq!(
        repo.apply_usage_rollup_batches(std::slice::from_ref(&batch))
            .await
            .expect("isolated Astra pricing fixture")
            .already_applied_batch_count,
        1
    );
    let usage = repo
        .get_admin_account_usage(ProviderType::Codex, "astra-account")
        .await
        .expect("isolated Astra pricing fixture")
        .expect("isolated Astra pricing fixture");
    assert_eq!(usage.models.len(), 1);
    assert_eq!(usage.input_uncached_tokens, 500_000);
    assert_eq!(usage.cache_write_input_tokens, 300_000);
    assert!(
        (usage
            .total_cost_usd
            .expect("isolated Astra pricing fixture")
            - 20.2)
            .abs()
            < 1e-10
    );
    let mut altered = batch.clone();
    altered.account_model_deltas[0].cache_write_input_tokens += 1;
    assert!(repo.apply_usage_rollup_batches(&[altered]).await.is_err());

    let mut second = batch;
    second.batch_id = "astra-pricing-2".into();
    second.account_model_deltas = vec![standard];
    repo.apply_usage_rollup_batches(&[second])
        .await
        .expect("isolated Astra pricing fixture");
    // A previous-version producer can still update the original aggregate.
    client
        .batch_execute(
            "UPDATE llm_account_model_usage_rollups SET input_uncached_tokens = \
             input_uncached_tokens + 10000 WHERE account_name = 'astra-account'",
        )
        .await
        .expect("isolated Astra pricing fixture");
    let usage = repo
        .get_admin_account_usage(ProviderType::Codex, "astra-account")
        .await
        .expect("isolated Astra pricing fixture")
        .expect("isolated Astra pricing fixture");
    assert_eq!(usage.cache_write_input_tokens, 400_000);
    assert!(
        (usage
            .total_cost_usd
            .expect("isolated Astra pricing fixture")
            - 23.1)
            .abs()
            < 1e-10
    );

    repo.upsert_admin_model_token_price(UpsertAdminModelTokenPrice {
        provider_type: ProviderType::Codex,
        model: "gpt-6-astra".into(),
        input_price_per_million_usd: 10.0,
        cached_input_price_per_million_usd: 1.0,
        cache_write_input_price_per_million_usd: 25.0,
        output_price_per_million_usd: 50.0,
        updated_at_ms: 2,
    })
    .await
    .expect("isolated Astra pricing fixture");
    let usage = repo
        .get_admin_account_usage(ProviderType::Codex, "astra-account")
        .await
        .expect("isolated Astra pricing fixture")
        .expect("isolated Astra pricing fixture");
    assert!(
        (usage
            .total_cost_usd
            .expect("isolated Astra pricing fixture")
            - 35.6)
            .abs()
            < 1e-10
    );
    client.close().await;
}
