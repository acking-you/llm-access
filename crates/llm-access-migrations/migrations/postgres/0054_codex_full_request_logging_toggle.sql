ALTER TABLE llm_key_route_config
    ADD COLUMN IF NOT EXISTS codex_full_request_logging_enabled BOOLEAN NOT NULL DEFAULT FALSE;
