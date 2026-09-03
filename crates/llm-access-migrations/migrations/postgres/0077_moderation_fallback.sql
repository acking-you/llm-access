ALTER TABLE llm_key_route_config
    ADD COLUMN IF NOT EXISTS moderation_fallback_enabled BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE llm_runtime_config
    ADD COLUMN IF NOT EXISTS moderation_fallback_base_url TEXT NOT NULL
        DEFAULT 'http://127.0.0.1:19090';

ALTER TABLE llm_runtime_config
    ADD COLUMN IF NOT EXISTS moderation_fallback_api_key TEXT NOT NULL DEFAULT '';

ALTER TABLE llm_runtime_config
    ADD COLUMN IF NOT EXISTS moderation_fallback_model TEXT NOT NULL DEFAULT 'grok-4.6';

ALTER TABLE llm_runtime_config
    DROP CONSTRAINT IF EXISTS llm_runtime_config_moderation_fallback_base_url_nonempty;

ALTER TABLE llm_runtime_config
    ADD CONSTRAINT llm_runtime_config_moderation_fallback_base_url_nonempty CHECK (
        length(btrim(moderation_fallback_base_url)) > 0
    );

ALTER TABLE llm_runtime_config
    DROP CONSTRAINT IF EXISTS llm_runtime_config_moderation_fallback_model_nonempty;

ALTER TABLE llm_runtime_config
    ADD CONSTRAINT llm_runtime_config_moderation_fallback_model_nonempty CHECK (
        length(btrim(moderation_fallback_model)) > 0
    );
