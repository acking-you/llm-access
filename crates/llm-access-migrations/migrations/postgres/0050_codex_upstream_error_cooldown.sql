ALTER TABLE llm_runtime_config
    ADD COLUMN IF NOT EXISTS codex_upstream_error_cooldown_seconds BIGINT NOT NULL DEFAULT 600
        CHECK (codex_upstream_error_cooldown_seconds BETWEEN 0 AND 604800);
