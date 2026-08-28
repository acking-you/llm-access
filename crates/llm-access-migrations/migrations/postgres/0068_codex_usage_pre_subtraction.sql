ALTER TABLE llm_runtime_config
    ADD COLUMN IF NOT EXISTS codex_usage_pre_subtraction_enabled BOOLEAN NOT NULL DEFAULT TRUE;

ALTER TABLE llm_runtime_config
    ADD COLUMN IF NOT EXISTS codex_usage_pre_subtraction_tokens BIGINT NOT NULL DEFAULT 3560;

ALTER TABLE llm_runtime_config
    DROP CONSTRAINT IF EXISTS llm_runtime_config_codex_usage_pre_subtraction_tokens_check;

ALTER TABLE llm_runtime_config
    ADD CONSTRAINT llm_runtime_config_codex_usage_pre_subtraction_tokens_check
        CHECK (codex_usage_pre_subtraction_tokens BETWEEN 0 AND 1000000);
