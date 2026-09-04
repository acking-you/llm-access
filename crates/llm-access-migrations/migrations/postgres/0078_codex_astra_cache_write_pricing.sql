-- Codex CLI 0.153.0 introduces GPT-6-Astra. Preserve explicit version overrides.
UPDATE llm_runtime_config SET codex_client_version = '0.153.0'
WHERE codex_client_version = '0.152.0';

ALTER TABLE llm_model_token_prices ADD COLUMN cache_write_input_price_per_million_usd NUMERIC(18, 6);
-- Existing prices included cache writes in non-read input. Keep their valuation.
UPDATE llm_model_token_prices SET cache_write_input_price_per_million_usd = input_price_per_million_usd;
ALTER TABLE llm_model_token_prices ALTER COLUMN cache_write_input_price_per_million_usd SET NOT NULL;
ALTER TABLE llm_model_token_prices ADD CHECK (cache_write_input_price_per_million_usd >= 0);

-- Official standard USD / 1M token rates. Request-level tier/context multipliers
-- are applied before model buckets are combined in the account cost view.
-- https://developers.openai.com/api/docs/models/gpt-6-astra
INSERT INTO llm_model_token_prices (
    provider_type, model, input_price_per_million_usd,
    cached_input_price_per_million_usd, cache_write_input_price_per_million_usd,
    output_price_per_million_usd, is_default, updated_at_ms
) VALUES ('codex', 'gpt-6-astra', 10.000000, 1.000000, 12.500000, 50.000000, TRUE,
    (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT)
ON CONFLICT (provider_type, model) DO NOTHING;

ALTER TABLE llm_account_model_usage_rollups
    ADD COLUMN pricing_usage JSONB NOT NULL DEFAULT '{}';
-- Historical aggregate rows cannot recover per-request writes or tiers. Keep
-- them outside the bucket coverage, priced at the existing standard rates.
-- The original primary key/counters remain writable by the previous release.
CREATE FUNCTION llm_merge_account_pricing_usage(left_usage JSONB, right_usage JSONB)
RETURNS JSONB LANGUAGE SQL IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT COALESCE(jsonb_object_agg(tier, tokens), '{}'::JSONB)
    FROM (
        SELECT tier, jsonb_build_object(
            'input_uncached_tokens', SUM((tokens->>'input_uncached_tokens')::BIGINT),
            'input_cached_tokens', SUM((tokens->>'input_cached_tokens')::BIGINT),
            'cache_write_input_tokens', SUM((tokens->>'cache_write_input_tokens')::BIGINT),
            'output_tokens', SUM((tokens->>'output_tokens')::BIGINT)
        ) AS tokens
        FROM (
            SELECT key AS tier, value AS tokens FROM jsonb_each(left_usage)
            UNION ALL
            SELECT key AS tier, value AS tokens FROM jsonb_each(right_usage)
        ) entries GROUP BY tier
    ) merged;
$$;
