ALTER TABLE llm_key_route_config ADD COLUMN cursor_cache_hit_rate_bps INTEGER NOT NULL DEFAULT 0 CHECK (cursor_cache_hit_rate_bps BETWEEN 0 AND 10000);
