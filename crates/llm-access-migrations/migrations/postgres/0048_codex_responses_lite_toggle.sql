ALTER TABLE IF EXISTS llm_key_route_config
    ADD COLUMN IF NOT EXISTS codex_responses_lite_enabled BOOLEAN NOT NULL DEFAULT TRUE;
