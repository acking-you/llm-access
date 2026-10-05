ALTER TABLE llm_key_route_config
    DROP CONSTRAINT llm_key_route_config_reasoning_mode_check;
ALTER TABLE llm_key_route_config
    ADD CONSTRAINT llm_key_route_config_reasoning_mode_check
    CHECK (reasoning_mode IN ('default', 'passthrough', 'force', 'cap'));
