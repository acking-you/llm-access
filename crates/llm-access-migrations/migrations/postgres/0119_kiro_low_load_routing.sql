ALTER TABLE llm_key_route_config
    ADD COLUMN IF NOT EXISTS kiro_low_load_routing_enabled BOOLEAN NOT NULL DEFAULT TRUE;
