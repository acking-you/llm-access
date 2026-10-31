ALTER TABLE llm_runtime_config
    ADD COLUMN kiro_rate_limit_cooldown_seconds BIGINT NOT NULL DEFAULT 30
    CHECK (kiro_rate_limit_cooldown_seconds BETWEEN 1 AND 900);
