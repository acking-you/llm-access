ALTER TABLE llm_key_route_config
    ADD COLUMN IF NOT EXISTS kiro_claude_auto_approve_enabled BOOLEAN NOT NULL DEFAULT FALSE;
