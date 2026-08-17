CREATE TABLE IF NOT EXISTS llm_account_model_usage_rollups (
    provider_type TEXT NOT NULL CHECK (provider_type IN ('codex', 'kiro')),
    account_name TEXT NOT NULL,
    model TEXT NOT NULL,
    input_uncached_tokens BIGINT NOT NULL DEFAULT 0 CHECK (input_uncached_tokens >= 0),
    input_cached_tokens BIGINT NOT NULL DEFAULT 0 CHECK (input_cached_tokens >= 0),
    output_tokens BIGINT NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
    billable_tokens BIGINT NOT NULL DEFAULT 0 CHECK (billable_tokens >= 0),
    usage_missing_events BIGINT NOT NULL DEFAULT 0 CHECK (usage_missing_events >= 0),
    last_used_at_ms BIGINT,
    updated_at_ms BIGINT NOT NULL CHECK (updated_at_ms >= 0),
    PRIMARY KEY (provider_type, account_name, model)
);

CREATE INDEX IF NOT EXISTS idx_llm_account_model_usage_rollups_account
    ON llm_account_model_usage_rollups(provider_type, account_name, last_used_at_ms DESC);

CREATE TABLE IF NOT EXISTS llm_model_token_prices (
    provider_type TEXT NOT NULL CHECK (provider_type IN ('codex', 'kiro')),
    model TEXT NOT NULL,
    input_price_per_million_usd NUMERIC(18, 6) NOT NULL
        CHECK (input_price_per_million_usd >= 0),
    cached_input_price_per_million_usd NUMERIC(18, 6) NOT NULL
        CHECK (cached_input_price_per_million_usd >= 0),
    output_price_per_million_usd NUMERIC(18, 6) NOT NULL
        CHECK (output_price_per_million_usd >= 0),
    is_default BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at_ms BIGINT NOT NULL CHECK (updated_at_ms >= 0),
    PRIMARY KEY (provider_type, model)
);

-- Editable defaults verified against standard public API pricing on 2026-08-18.
-- Every built-in Kiro model id is seeded explicitly so pricing remains an exact
-- provider/model lookup instead of relying on suffix heuristics.
INSERT INTO llm_model_token_prices (
    provider_type,
    model,
    input_price_per_million_usd,
    cached_input_price_per_million_usd,
    output_price_per_million_usd,
    is_default,
    updated_at_ms
) VALUES
    ('codex', 'gpt-5.6', 5.000000, 0.500000, 30.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('codex', 'gpt-5.6-sol', 5.000000, 0.500000, 30.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('codex', 'gpt-5.6-terra', 2.000000, 0.200000, 12.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('codex', 'gpt-5.6-luna', 0.200000, 0.020000, 1.200000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-sonnet-5', 2.000000, 0.200000, 10.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-sonnet-5-thinking', 2.000000, 0.200000, 10.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-sonnet-5-low', 2.000000, 0.200000, 10.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-sonnet-5-medium', 2.000000, 0.200000, 10.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-sonnet-5-high', 2.000000, 0.200000, 10.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-sonnet-5-xhigh', 2.000000, 0.200000, 10.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-sonnet-5-max', 2.000000, 0.200000, 10.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-5', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-5-thinking', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-5-low', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-5-medium', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-5-high', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-5-xhigh', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-5-max', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-sonnet-4-6', 3.000000, 0.300000, 15.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-sonnet-4-6-thinking', 3.000000, 0.300000, 15.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-4-6', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-4-6-thinking', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-4-7', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-4-7-thinking', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-4-8', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-4-8-thinking', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-sonnet-4-5-20250929', 3.000000, 0.300000, 15.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-sonnet-4-5-20250929-thinking', 3.000000, 0.300000, 15.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-4-5-20251101', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-opus-4-5-20251101-thinking', 5.000000, 0.500000, 25.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-haiku-4-5-20251001', 1.000000, 0.100000, 5.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('kiro', 'claude-haiku-4-5-20251001-thinking', 1.000000, 0.100000, 5.000000, TRUE,
        (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint)
ON CONFLICT (provider_type, model) DO NOTHING;
