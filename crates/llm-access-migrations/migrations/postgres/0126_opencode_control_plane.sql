-- OpenCode owns a separate key, account, group, proxy, and usage namespace.
ALTER TABLE llm_keys DROP CONSTRAINT llm_keys_provider_type_check;
ALTER TABLE llm_keys ADD CONSTRAINT llm_keys_provider_type_check
    CHECK (provider_type IN ('codex', 'kiro', 'cursor', 'antigravity', 'opencode'));
ALTER TABLE llm_account_groups DROP CONSTRAINT llm_account_groups_provider_type_check;
ALTER TABLE llm_account_groups ADD CONSTRAINT llm_account_groups_provider_type_check
    CHECK (provider_type IN ('codex', 'kiro', 'cursor', 'antigravity', 'opencode'));
ALTER TABLE llm_proxy_bindings DROP CONSTRAINT llm_proxy_bindings_provider_type_check;
ALTER TABLE llm_proxy_bindings ADD CONSTRAINT llm_proxy_bindings_provider_type_check
    CHECK (provider_type IN ('codex', 'kiro', 'cursor', 'antigravity', 'opencode'));
ALTER TABLE llm_proxy_config_endpoint_checks DROP CONSTRAINT llm_proxy_config_endpoint_checks_provider_type_check;
ALTER TABLE llm_proxy_config_endpoint_checks ADD CONSTRAINT llm_proxy_config_endpoint_checks_provider_type_check
    CHECK (provider_type IN ('codex', 'kiro', 'cursor', 'antigravity', 'opencode'));
ALTER TABLE llm_account_model_usage_rollups DROP CONSTRAINT llm_account_model_usage_rollups_provider_type_check;
ALTER TABLE llm_account_model_usage_rollups ADD CONSTRAINT llm_account_model_usage_rollups_provider_type_check
    CHECK (provider_type IN ('codex', 'kiro', 'cursor', 'antigravity', 'opencode'));
ALTER TABLE llm_model_token_prices DROP CONSTRAINT llm_model_token_prices_provider_type_check;
ALTER TABLE llm_model_token_prices ADD CONSTRAINT llm_model_token_prices_provider_type_check
    CHECK (provider_type IN ('codex', 'kiro', 'cursor', 'antigravity', 'opencode'));

-- The free Jev model is explicitly priced at zero as of 2026-11-07. The
-- event still retains upstream-reported cost independently of this estimate.
INSERT INTO llm_model_token_prices (provider_type, model, input_price_per_million_usd,
    cached_input_price_per_million_usd, cache_write_input_price_per_million_usd,
    output_price_per_million_usd, is_default, updated_at_ms)
VALUES ('opencode', 'jev-1.13-free', 0, 0, 0, 0, TRUE, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint)
ON CONFLICT (provider_type, model) DO NOTHING;

-- The managed table was created using LIKE, which can retain the old check's
-- name. Resolve that name by its definition rather than relying on a rename.
DO $$
DECLARE constraint_name TEXT;
BEGIN
    SELECT conname INTO STRICT constraint_name FROM pg_constraint
    WHERE conrelid = 'llm_managed_accounts'::regclass AND contype = 'c'
      AND pg_get_constraintdef(oid) LIKE '%upstream_provider%';
    EXECUTE format('ALTER TABLE llm_managed_accounts DROP CONSTRAINT %I', constraint_name);
END $$;
ALTER TABLE llm_managed_accounts ADD CONSTRAINT llm_managed_accounts_upstream_provider_check
    CHECK (upstream_provider IN ('cursor', 'grok', 'grok_bot', 'antigravity', 'opencode'));

-- API keys are not OAuth sessions. Preserve the existing OAuth trigger behavior
-- for the other providers while excluding OpenCode's direct credentials.
CREATE OR REPLACE FUNCTION llm_register_account_oauth() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME = 'llm_managed_accounts' THEN
        IF TG_OP = 'INSERT' AND NEW.upstream_provider = 'opencode' THEN RETURN NEW; END IF;
        IF TG_OP = 'DELETE' AND OLD.upstream_provider = 'opencode' THEN RETURN OLD; END IF;
    END IF;
    IF TG_TABLE_NAME = 'llm_codex_accounts' THEN
        IF TG_OP = 'INSERT' THEN
            INSERT INTO llm_oauth_sessions
                (provider, codex_account_name, last_account_name, created_at_ms, updated_at_ms)
            VALUES ('codex', NEW.account_name, NEW.account_name, NEW.created_at_ms, NEW.updated_at_ms);
            RETURN NEW;
        END IF;
        UPDATE llm_oauth_sessions SET codex_account_name = NULL, auth_json = OLD.auth_json
        WHERE codex_account_name = OLD.account_name;
    ELSE
        IF TG_OP = 'INSERT' THEN
            INSERT INTO llm_oauth_sessions
                (provider, managed_account_name, last_account_name, created_at_ms, updated_at_ms)
            VALUES (NEW.upstream_provider, NEW.account_id, NEW.account_id, NEW.created_at_ms, NEW.updated_at_ms);
            RETURN NEW;
        END IF;
        UPDATE llm_oauth_sessions SET managed_account_name = NULL, auth_json = OLD.auth_json
        WHERE managed_account_name = OLD.account_id;
    END IF;
    RETURN OLD;
END;
$$;

CREATE OR REPLACE FUNCTION llm_capture_account_oauth(
    p_provider TEXT, p_name TEXT, p_old_auth JSONB, p_new_auth JSONB, p_now BIGINT
) RETURNS JSONB LANGUAGE plpgsql AS $$
DECLARE previous_id UUID; previous_provider TEXT;
BEGIN
    IF p_provider = 'opencode' THEN RETURN p_new_auth; END IF;
    SELECT id, provider INTO previous_id, previous_provider
    FROM llm_oauth_sessions
    WHERE (p_provider = 'codex' AND codex_account_name = p_name)
       OR (p_provider <> 'codex' AND managed_account_name = p_name)
    FOR UPDATE;
    IF previous_id IS NOT NULL AND previous_provider = p_provider
       AND p_old_auth IS NOT DISTINCT FROM p_new_auth THEN RETURN p_new_auth; END IF;
    UPDATE llm_oauth_sessions SET codex_account_name = NULL,
        managed_account_name = NULL, auth_json = p_old_auth, updated_at_ms = p_now
    WHERE id = previous_id;
    INSERT INTO llm_oauth_sessions (provider, codex_account_name,
        managed_account_name, last_account_name, created_at_ms, updated_at_ms)
    VALUES (p_provider, CASE WHEN p_provider = 'codex' THEN p_name ELSE NULL END,
        CASE WHEN p_provider <> 'codex' THEN p_name ELSE NULL END, p_name, p_now, p_now);
    RETURN p_new_auth;
END;
$$;

-- Old independent binaries decode fallback JSON with deny_unknown_fields.
ALTER TABLE llm_key_route_config ADD COLUMN IF NOT EXISTS review_opencode_key_id TEXT;
