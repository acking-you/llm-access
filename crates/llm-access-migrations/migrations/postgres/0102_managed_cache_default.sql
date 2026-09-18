ALTER TABLE llm_key_route_config
    ALTER COLUMN cursor_cache_hit_rate_bps SET DEFAULT 8000;

-- Version 99 introduced this field with a zero default. Existing zero values
-- therefore mean "unset" rather than an operator-selected zero policy.
UPDATE llm_key_route_config
SET cursor_cache_hit_rate_bps = 8000
WHERE cursor_cache_hit_rate_bps = 0;
