ALTER TABLE llm_key_route_config
    ADD COLUMN IF NOT EXISTS kiro_image_pruning_enabled BOOLEAN NOT NULL DEFAULT FALSE;
