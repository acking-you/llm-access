-- Repoint only the untouched seed from migration 0039. Preserve the profile ID
-- used in past reviews, local overrides, explicit secrets and independently
-- configured Kiro profiles. No credentials are copied between providers.
UPDATE llm_moderation_ai_review_model_profiles
SET name = 'local-kiro',
    provider = 'anthropic',
    base_url = 'http://127.0.0.1:19080/v1',
    model = 'claude-sonnet-4-6',
    api_key_env = 'KIRO_API_KEY',
    updated_at_ms = (EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * 1000)::bigint
WHERE name = 'local-antigravity'
  AND provider = 'openai-compatible'
  AND base_url = 'http://127.0.0.1:8045/v1'
  AND model = 'gemini-3-flash'
  AND api_key_env = 'ANTIGRAVITY_MANAGER_API_KEY'
  AND api_key IS NULL
  AND temperature = 0 AND max_tokens = 4096 AND timeout_ms = 120000
  AND is_default AND NOT disabled
  AND last_tested_at_ms IS NULL
  AND created_at_ms = 1704067200000 AND updated_at_ms = 1704067200000
  AND NOT EXISTS (
      SELECT 1 FROM llm_moderation_ai_review_model_profiles WHERE name = 'local-kiro'
  );
