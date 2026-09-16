ALTER TABLE llm_key_route_config
    ADD COLUMN codex_fallback JSONB NOT NULL DEFAULT '{}'::jsonb;
