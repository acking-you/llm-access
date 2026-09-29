ALTER TABLE llm_key_route_config
    ADD COLUMN IF NOT EXISTS kiro_context_compaction_enabled BOOLEAN NOT NULL DEFAULT FALSE;
