-- Reference token prices checked 2026-09-13. Subscription allowance is separate.
-- https://ai.google.dev/gemini-api/docs/pricing
-- https://cloud.google.com/gemini-enterprise-agent-platform/generative-ai/pricing
-- https://cursor.com/docs/models-and-pricing
-- The live Antigravity catalog explicitly labels the legacy 2.5 Flash IDs as
-- Gemini 3.5 Flash Lite, gemini-3-flash-agent as Gemini 3.5 Flash (High), and
-- gemini-pro-agent as Gemini 3.1 Pro (High). Use these exact verified mappings.
-- Gemini 3.6/3.7/3.8 rates are the published promotion through 2026-12-31.
-- GPT-OSS has no published cache discount: reads/writes use its input rate.
-- Image output and internal chat/tab IDs have no single verified token rate;
-- do not invent zero-cost rows. The console exposes them as unpriced.
INSERT INTO llm_model_token_prices (
    provider_type, model, input_price_per_million_usd,
    cached_input_price_per_million_usd, cache_write_input_price_per_million_usd,
    output_price_per_million_usd, is_default, updated_at_ms
) VALUES
    ('antigravity', 'gemini-3-flash', 0.500000, 0.050000, 0.500000, 3.000000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-2.5-flash', 0.300000, 0.030000, 0.300000, 2.500000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-2.5-flash-thinking', 0.300000, 0.030000, 0.300000, 2.500000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-2.5-flash-lite', 0.300000, 0.030000, 0.300000, 2.500000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-3.5-flash-lite', 0.300000, 0.030000, 0.300000, 2.500000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-3.1-flash-lite', 0.250000, 0.025000, 0.250000, 1.500000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-3-flash-agent', 1.500000, 0.150000, 1.500000, 9.000000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-3.5-flash-extra-low', 1.500000, 0.150000, 1.500000, 9.000000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-3.5-flash-low', 1.500000, 0.150000, 1.500000, 9.000000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-3.6-flash-high', 0.750000, 0.075000, 0.750000, 3.750000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-3.6-flash-low', 0.750000, 0.075000, 0.750000, 3.750000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-3.6-flash-medium', 0.750000, 0.075000, 0.750000, 3.750000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-3.6-flash-tiered', 0.750000, 0.075000, 0.750000, 3.750000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-3.7-flash-tiered', 0.750000, 0.075000, 0.750000, 3.750000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-3.8-flash-tiered', 0.750000, 0.075000, 0.750000, 3.750000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-2.5-pro', 1.250000, 0.125000, 1.250000, 10.000000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-3.1-pro-high', 2.000000, 0.200000, 2.000000, 12.000000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-3.1-pro-low', 2.000000, 0.200000, 2.000000, 12.000000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gemini-pro-agent', 2.000000, 0.200000, 2.000000, 12.000000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'claude-sonnet-4-6', 3.000000, 0.300000, 3.750000, 15.000000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'claude-opus-4-6-thinking', 5.000000, 0.500000, 6.250000, 25.000000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('antigravity', 'gpt-oss-120b-medium', 0.090000, 0.090000, 0.090000, 0.360000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('cursor', 'muse-spark-1.3', 1.250000, 0.150000, 1.250000, 4.250000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('cursor', 'muse-spark-1.3-minimal', 1.250000, 0.150000, 1.250000, 4.250000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('cursor', 'muse-spark-1.3-low', 1.250000, 0.150000, 1.250000, 4.250000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('cursor', 'muse-spark-1.3-medium', 1.250000, 0.150000, 1.250000, 4.250000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('cursor', 'muse-spark-1.3-high', 1.250000, 0.150000, 1.250000, 4.250000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('cursor', 'muse-spark-1.3-xhigh', 1.250000, 0.150000, 1.250000, 4.250000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint),
    ('cursor', 'muse-spark-1.3-max', 1.250000, 0.150000, 1.250000, 4.250000, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint)
ON CONFLICT (provider_type, model) DO NOTHING;
