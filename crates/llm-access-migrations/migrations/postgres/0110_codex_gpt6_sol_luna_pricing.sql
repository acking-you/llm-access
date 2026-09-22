-- Official standard USD / 1M token rates. Request-level tier/context multipliers
-- are applied before model buckets are combined in the account cost view.
-- https://developers.openai.com/api/docs/models/gpt-6-sol
-- https://developers.openai.com/api/docs/models/gpt-6-luna
INSERT INTO llm_model_token_prices (
    provider_type, model, input_price_per_million_usd,
    cached_input_price_per_million_usd, cache_write_input_price_per_million_usd,
    output_price_per_million_usd, is_default, updated_at_ms
) VALUES
    ('codex', 'gpt-6-sol', 2.000000, 0.200000, 2.500000, 10.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT),
    ('codex', 'gpt-6-luna', 0.100000, 0.010000, 0.125000, 0.500000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT)
ON CONFLICT (provider_type, model) DO NOTHING;
