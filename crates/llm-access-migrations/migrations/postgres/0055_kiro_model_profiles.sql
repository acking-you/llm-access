CREATE TABLE IF NOT EXISTS llm_kiro_model_profiles (
    model_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('custom', 'builtin_override')),
    display_name TEXT NOT NULL,
    target_model_id TEXT NOT NULL,
    system_prompt TEXT,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at_ms BIGINT NOT NULL CHECK (created_at_ms >= 0),
    updated_at_ms BIGINT NOT NULL CHECK (updated_at_ms >= 0)
);

CREATE INDEX IF NOT EXISTS idx_llm_kiro_model_profiles_kind_enabled
    ON llm_kiro_model_profiles(kind, enabled);
