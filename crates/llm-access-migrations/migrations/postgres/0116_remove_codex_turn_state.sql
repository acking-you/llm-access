ALTER TABLE llm_runtime_config
    DROP COLUMN codex_turn_state_json,
    DROP COLUMN proxy_groups_json;

ALTER TABLE llm_key_route_config
    DROP COLUMN codex_turn_state_enabled;
