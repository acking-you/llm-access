ALTER TABLE llm_runtime_config
    ADD COLUMN IF NOT EXISTS moderation_fallback_additional_targets_json TEXT
    NOT NULL DEFAULT '[]'
    CHECK (jsonb_typeof(moderation_fallback_additional_targets_json::jsonb) = 'array');
