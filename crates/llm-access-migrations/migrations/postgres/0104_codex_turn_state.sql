ALTER TABLE llm_runtime_config
    ADD COLUMN codex_turn_state_json TEXT NOT NULL DEFAULT '{}',
    ADD COLUMN proxy_groups_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE llm_key_route_config
    ADD COLUMN codex_turn_state_enabled BOOLEAN NOT NULL DEFAULT TRUE;
