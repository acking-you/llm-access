-- Seed current Cursor model rates. Migration 70 already admits the `cursor`
-- provider in both pricing/rollup tables.
--
-- Rates are USD per million tokens, verified against Cursor's model pages on
-- 2026-09-04. The shared `cached_input` rollup represents cache reads; Cursor
-- cache-write tokens and the provider's exact billed total remain separately
-- available in the upstream account snapshot and per-request diagnostics.
-- ON CONFLICT preserves operator overrides.

WITH rate_groups(prefix, suffixes, input_rate, cache_read_rate, output_rate) AS (
    VALUES
        -- Fable 5.1 and retained Fable 5 catalog entries.
        ('claude-fable-5-1', ARRAY[
            '', '-low', '-medium', '-high', '-xhigh', '-max',
            '-thinking-low', '-thinking-medium', '-thinking-high',
            '-thinking-xhigh', '-thinking-max'
        ]::text[], 10.000000, 0.250000, 50.000000),
        ('claude-fable-5', ARRAY[
            '', '-low', '-medium', '-high', '-xhigh', '-max',
            '-thinking-low', '-thinking-medium', '-thinking-high',
            '-thinking-xhigh', '-thinking-max'
        ]::text[], 10.000000, 1.000000, 50.000000),

        -- Opus 5 replaces 4.8 at the same standard rate. Retained 4.7/4.8
        -- catalog ids stay priced while old conversations wind down.
        ('claude-opus-5', ARRAY[
            '', '-low', '-medium', '-high', '-xhigh', '-max',
            '-thinking-low', '-thinking-medium', '-thinking-high',
            '-thinking-xhigh', '-thinking-max'
        ]::text[], 5.000000, 0.500000, 25.000000),
        ('claude-opus-5', ARRAY[
            '-fast', '-low-fast', '-medium-fast', '-high-fast',
            '-xhigh-fast', '-max-fast', '-thinking-low-fast',
            '-thinking-medium-fast', '-thinking-high-fast',
            '-thinking-xhigh-fast', '-thinking-max-fast'
        ]::text[], 10.000000, 1.000000, 50.000000),
        ('claude-opus-4-8', ARRAY[
            '', '-low', '-medium', '-high', '-xhigh', '-max',
            '-thinking-low', '-thinking-medium', '-thinking-high',
            '-thinking-xhigh', '-thinking-max'
        ]::text[], 5.000000, 0.500000, 25.000000),
        ('claude-opus-4-8', ARRAY[
            '-fast', '-low-fast', '-medium-fast', '-high-fast',
            '-xhigh-fast', '-max-fast', '-thinking-low-fast',
            '-thinking-medium-fast', '-thinking-high-fast',
            '-thinking-xhigh-fast', '-thinking-max-fast'
        ]::text[], 10.000000, 1.000000, 50.000000),
        ('claude-opus-4-7', ARRAY[
            '', '-low', '-medium', '-high', '-xhigh', '-max',
            '-thinking-low', '-thinking-medium', '-thinking-high',
            '-thinking-xhigh', '-thinking-max'
        ]::text[], 5.000000, 0.500000, 25.000000),
        ('claude-opus-4-7', ARRAY[
            '-fast', '-low-fast', '-medium-fast', '-high-fast',
            '-xhigh-fast', '-max-fast', '-thinking-low-fast',
            '-thinking-medium-fast', '-thinking-high-fast',
            '-thinking-xhigh-fast', '-thinking-max-fast'
        ]::text[], 10.000000, 1.000000, 50.000000),

        ('claude-sonnet-5', ARRAY[
            '', '-low', '-medium', '-high', '-xhigh', '-max',
            '-thinking-low', '-thinking-medium', '-thinking-high',
            '-thinking-xhigh', '-thinking-max'
        ]::text[], 2.000000, 0.200000, 10.000000),

        -- Older account-entitled Claude ids remain in the live Cursor
        -- catalog. Reasoning variants have the same per-token rate.
        ('claude-4.6-sonnet', ARRAY[
            '-medium', '-medium-thinking'
        ]::text[], 3.000000, 0.300000, 15.000000),
        ('claude-4.6-opus', ARRAY[
            '-high', '-max', '-high-thinking', '-max-thinking'
        ]::text[], 5.000000, 0.500000, 25.000000),
        ('claude-4.5-opus', ARRAY[
            '-high', '-high-thinking'
        ]::text[], 5.000000, 0.500000, 25.000000),
        ('claude-4.5-sonnet', ARRAY[
            '', '-thinking'
        ]::text[], 3.000000, 0.300000, 15.000000),
        ('claude-4-sonnet', ARRAY[
            '', '-thinking'
        ]::text[], 3.000000, 0.300000, 15.000000),

        -- Cursor first-party models do not charge cache writes.
        ('composer-2.5', ARRAY['']::text[], 0.500000, 0.200000, 2.500000),
        ('composer-2.5-fast', ARRAY['']::text[], 3.000000, 0.500000, 15.000000),
        ('grok-composer-2.5-fast', ARRAY['']::text[], 3.000000, 0.500000, 15.000000),
        ('grok-4.5', ARRAY['']::text[], 2.000000, 0.500000, 6.000000),
        ('grok-4.5-fast', ARRAY['']::text[], 4.000000, 1.000000, 18.000000),
        ('cursor-grok-4.5', ARRAY['', '-low', '-medium', '-high']::text[],
            2.000000, 0.500000, 6.000000),
        ('cursor-grok-4.5', ARRAY[
            '-fast', '-low-fast', '-medium-fast', '-high-fast'
        ]::text[], 4.000000, 1.000000, 18.000000),
        ('grok-4.6', ARRAY['']::text[], 2.000000, 0.500000, 6.000000),
        ('grok-4.6-fast', ARRAY['']::text[], 4.000000, 1.000000, 12.000000),
        ('cursor-grok-4.6', ARRAY[
            '', '-low', '-medium', '-high', '-xhigh'
        ]::text[], 2.000000, 0.500000, 6.000000),
        ('cursor-grok-4.6', ARRAY[
            '-fast', '-low-fast', '-medium-fast', '-high-fast', '-xhigh-fast'
        ]::text[], 4.000000, 1.000000, 12.000000),

        ('gemini-3.1-pro', ARRAY['']::text[], 2.000000, 0.200000, 12.000000),
        ('gemini-3.8-flash', ARRAY['', '-low', '-medium', '-high']::text[],
            0.750000, 0.075000, 3.500000),
        ('gemini-3.7-flash', ARRAY['', '-low', '-medium', '-high']::text[],
            0.750000, 0.075000, 3.500000),
        ('gemini-3.6-flash', ARRAY['', '-minimal', '-low', '-medium', '-high']::text[],
            1.500000, 0.150000, 7.500000),
        ('gemini-3.5-flash', ARRAY['']::text[], 1.500000, 0.150000, 9.000000),
        ('gemini-3-flash', ARRAY['']::text[], 0.500000, 0.050000, 3.000000),

        -- OpenAI reasoning effort does not alter the base token price. Fast
        -- variants are seeded only where Cursor publishes an explicit
        -- multiplier; undocumented variants remain visibly unpriced instead
        -- of receiving a guessed dollar value.
        ('gpt-5.3-codex', ARRAY[
            '', '-low', '-high', '-xhigh'
        ]::text[], 1.750000, 0.175000, 14.000000),
        ('gpt-5.2', ARRAY[
            '', '-low', '-high', '-xhigh'
        ]::text[], 1.750000, 0.175000, 14.000000),
        ('gpt-5.5', ARRAY[
            '', '-none', '-low', '-medium', '-high', '-extra-high'
        ]::text[], 5.000000, 0.500000, 30.000000),
        ('gpt-5.5', ARRAY[
            '-fast', '-none-fast', '-low-fast', '-medium-fast',
            '-high-fast', '-extra-high-fast'
        ]::text[], 12.500000, 1.250000, 75.000000),
        ('gpt-5.4', ARRAY[
            '', '-low', '-medium', '-high', '-xhigh'
        ]::text[], 2.500000, 0.250000, 15.000000),
        ('gpt-5.4', ARRAY[
            '-fast', '-low-fast', '-medium-fast', '-high-fast', '-xhigh-fast'
        ]::text[], 5.000000, 0.500000, 30.000000),
        ('gpt-5.4-mini', ARRAY[
            '', '-none', '-low', '-medium', '-high', '-xhigh'
        ]::text[], 0.750000, 0.075000, 4.500000),
        ('gpt-5.4-nano', ARRAY[
            '', '-none', '-low', '-medium', '-high', '-xhigh'
        ]::text[], 0.200000, 0.020000, 1.250000),
        ('gpt-5.1', ARRAY[
            '', '-low', '-high'
        ]::text[], 1.250000, 0.125000, 10.000000),
        ('gpt-5-mini', ARRAY['']::text[], 0.250000, 0.025000, 2.000000),

        ('gpt-5.6-sol', ARRAY[
            '', '-none', '-low', '-medium', '-high', '-xhigh', '-max'
        ]::text[], 4.000000, 0.400000, 20.000000),
        ('gpt-5.6-sol', ARRAY[
            '-fast', '-none-fast', '-low-fast', '-medium-fast',
            '-high-fast', '-xhigh-fast', '-max-fast'
        ]::text[], 8.000000, 0.800000, 40.000000),
        ('gpt-5.6-terra', ARRAY[
            '', '-none', '-low', '-medium', '-high', '-xhigh', '-max'
        ]::text[], 2.000000, 0.200000, 12.000000),
        ('gpt-5.6-terra', ARRAY[
            '-fast', '-none-fast', '-low-fast', '-medium-fast',
            '-high-fast', '-xhigh-fast', '-max-fast'
        ]::text[], 4.000000, 0.400000, 24.000000),
        ('gpt-5.6-luna', ARRAY[
            '', '-none', '-low', '-medium', '-high', '-xhigh', '-max'
        ]::text[], 0.200000, 0.020000, 1.200000),
        ('gpt-5.6-luna', ARRAY[
            '-fast', '-none-fast', '-low-fast', '-medium-fast',
            '-high-fast', '-xhigh-fast', '-max-fast'
        ]::text[], 0.400000, 0.040000, 2.400000),

        ('kimi-k3', ARRAY[
            '', '-low', '-high', '-max'
        ]::text[], 3.000000, 0.300000, 15.000000),
        ('kimi-k2.7-code', ARRAY['']::text[], 0.950000, 0.190000, 4.000000),
        ('glm-5.2', ARRAY[
            '', '-high', '-max'
        ]::text[], 1.400000, 0.260000, 4.400000)
), prices(model, input_rate, cache_read_rate, output_rate) AS (
    SELECT prefix || suffix, input_rate, cache_read_rate, output_rate
    FROM rate_groups
    CROSS JOIN LATERAL unnest(suffixes) AS variants(suffix)
)
INSERT INTO llm_model_token_prices (
    provider_type,
    model,
    input_price_per_million_usd,
    cached_input_price_per_million_usd,
    output_price_per_million_usd,
    is_default,
    updated_at_ms
)
SELECT
    'cursor',
    model,
    input_rate,
    cache_read_rate,
    output_rate,
    TRUE,
    (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint
FROM prices
ON CONFLICT (provider_type, model) DO NOTHING;
