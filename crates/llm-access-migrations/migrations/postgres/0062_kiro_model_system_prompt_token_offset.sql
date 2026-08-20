ALTER TABLE llm_kiro_model_profiles
    ADD COLUMN IF NOT EXISTS subtract_system_prompt_tokens BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE llm_kiro_model_profiles
    ADD COLUMN IF NOT EXISTS system_prompt_token_offset BIGINT NOT NULL DEFAULT 5000;

ALTER TABLE llm_kiro_model_profiles
    DROP CONSTRAINT IF EXISTS llm_kiro_model_profiles_system_prompt_token_offset_check;

ALTER TABLE llm_kiro_model_profiles
    ADD CONSTRAINT llm_kiro_model_profiles_system_prompt_token_offset_check
        CHECK (system_prompt_token_offset >= 0);
