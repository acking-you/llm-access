-- Advance known previous defaults without overriding operator-pinned versions.
UPDATE llm_runtime_config
SET codex_client_version = '0.159.1'
WHERE codex_client_version IN ('0.153.0', '0.153.4', '0.154.0', '0.155.1');

CREATE TABLE llm_codex_file_owners (
    key_id TEXT NOT NULL REFERENCES llm_keys(key_id) ON DELETE CASCADE,
    file_id TEXT NOT NULL,
    owner_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (key_id, file_id)
);

-- Official standard USD / 1M token rates, preserving operator overrides.
-- https://developers.openai.com/api/docs/models/gpt-6.1-sol
INSERT INTO llm_model_token_prices (
    provider_type, model, input_price_per_million_usd,
    cached_input_price_per_million_usd, cache_write_input_price_per_million_usd,
    output_price_per_million_usd, is_default, updated_at_ms
) VALUES ('codex', 'gpt-6.1-sol', 2.000000, 0.100000, 2.500000, 10.000000, TRUE,
    (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT)
ON CONFLICT (provider_type, model) DO NOTHING;
