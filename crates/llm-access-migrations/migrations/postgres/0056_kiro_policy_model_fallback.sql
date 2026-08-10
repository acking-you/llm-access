ALTER TABLE llm_key_route_config
    ADD COLUMN IF NOT EXISTS kiro_policy_fallback_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS kiro_policy_fallback_model TEXT NOT NULL DEFAULT 'claude-opus-4-6';
