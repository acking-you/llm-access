ALTER TABLE llm_anthropic_upstream_channels
    ADD COLUMN IF NOT EXISTS cache_hit_rate_limits JSONB NOT NULL DEFAULT '[]'::jsonb;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'ck_llm_anthropic_upstream_channels_cache_hit_rate_limits_array'
    ) THEN
        ALTER TABLE llm_anthropic_upstream_channels
            ADD CONSTRAINT ck_llm_anthropic_upstream_channels_cache_hit_rate_limits_array
            CHECK (jsonb_typeof(cache_hit_rate_limits) = 'array');
    END IF;
END $$;
