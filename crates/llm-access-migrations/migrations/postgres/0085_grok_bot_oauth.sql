-- Bot credentials share Cursor policy, but select InferenceService and its
-- independent upstream allowance instead of AgentService or Grok Build.
ALTER TABLE llm_cursor_accounts
    DROP CONSTRAINT llm_cursor_accounts_upstream_provider_check;
ALTER TABLE llm_cursor_accounts ADD CONSTRAINT llm_cursor_accounts_upstream_provider_check
    CHECK (upstream_provider IN ('cursor', 'grok', 'grok_bot'));

ALTER TABLE llm_oauth_sessions DROP CONSTRAINT llm_oauth_sessions_provider_check;
ALTER TABLE llm_oauth_sessions ADD CONSTRAINT llm_oauth_sessions_provider_check
    CHECK (provider IN ('codex', 'cursor', 'grok', 'grok_bot'));
ALTER TABLE llm_oauth_sessions DROP CONSTRAINT llm_oauth_sessions_check2;
ALTER TABLE llm_oauth_sessions ADD CONSTRAINT llm_oauth_sessions_check2
    CHECK (cursor_account_name IS NULL OR provider IN ('cursor', 'grok', 'grok_bot'));
