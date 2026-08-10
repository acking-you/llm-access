UPDATE llm_codex_accounts
SET settings_json = jsonb_set(settings_json, '{request_rpm_limit}', '20'::jsonb, true)
WHERE NOT settings_json ? 'request_rpm_limit';

ALTER TABLE llm_kiro_accounts
    ADD COLUMN IF NOT EXISTS rpm_limit BIGINT NOT NULL DEFAULT 5 CHECK (rpm_limit >= 1);

ALTER TABLE llm_anthropic_upstream_channels
    ADD COLUMN IF NOT EXISTS rpm_limit BIGINT NOT NULL DEFAULT 5 CHECK (rpm_limit >= 1);
