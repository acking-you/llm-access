-- Bound credentials continue to live in their existing account row. Only an
-- unbound OAuth holds auth_json here; refresh never creates a second token owner.
CREATE TABLE IF NOT EXISTS llm_oauth_sessions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    provider TEXT NOT NULL CHECK (provider IN ('codex', 'cursor', 'grok')),
    codex_account_name TEXT UNIQUE REFERENCES llm_codex_accounts(account_name)
        ON DELETE SET NULL,
    cursor_account_name TEXT UNIQUE REFERENCES llm_cursor_accounts(account_id)
        ON DELETE SET NULL,
    last_account_name TEXT,
    auth_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'signed_out')),
    metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    checked_at_ms BIGINT,
    last_error TEXT,
    revocation TEXT,
    account_status_before_logout TEXT,
    login_auth_digest TEXT,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    CHECK (num_nonnulls(codex_account_name, cursor_account_name) <= 1),
    CHECK (codex_account_name IS NULL OR provider = 'codex'),
    CHECK (cursor_account_name IS NULL OR provider IN ('cursor', 'grok')),
    CHECK ((codex_account_name IS NULL AND cursor_account_name IS NULL)
           OR auth_json = '{}'::jsonb)
);

INSERT INTO llm_oauth_sessions
    (provider, codex_account_name, last_account_name, created_at_ms, updated_at_ms)
SELECT 'codex', account_name, account_name, created_at_ms, updated_at_ms
FROM llm_codex_accounts
ON CONFLICT (codex_account_name) DO NOTHING;

INSERT INTO llm_oauth_sessions
    (provider, cursor_account_name, last_account_name, created_at_ms, updated_at_ms)
SELECT upstream_provider, account_id, account_id, created_at_ms, updated_at_ms
FROM llm_cursor_accounts
ON CONFLICT (cursor_account_name) DO NOTHING;

-- Account creation/deletion outside the OAuth UI preserves the same registry
-- invariant. Refreshes do not change OAuth IDs or copy bound credentials.
CREATE OR REPLACE FUNCTION llm_register_account_oauth() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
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
                (provider, cursor_account_name, last_account_name, created_at_ms, updated_at_ms)
            VALUES (NEW.upstream_provider, NEW.account_id, NEW.account_id, NEW.created_at_ms, NEW.updated_at_ms);
            RETURN NEW;
        END IF;
        UPDATE llm_oauth_sessions SET cursor_account_name = NULL, auth_json = OLD.auth_json
        WHERE cursor_account_name = OLD.account_id;
    END IF;
    RETURN OLD;
END;
$$;

DROP TRIGGER IF EXISTS llm_codex_oauth_insert ON llm_codex_accounts;
CREATE TRIGGER llm_codex_oauth_insert AFTER INSERT ON llm_codex_accounts
FOR EACH ROW EXECUTE FUNCTION llm_register_account_oauth();
DROP TRIGGER IF EXISTS llm_codex_oauth_delete ON llm_codex_accounts;
CREATE TRIGGER llm_codex_oauth_delete BEFORE DELETE ON llm_codex_accounts
FOR EACH ROW EXECUTE FUNCTION llm_register_account_oauth();
DROP TRIGGER IF EXISTS llm_cursor_oauth_insert ON llm_cursor_accounts;
CREATE TRIGGER llm_cursor_oauth_insert AFTER INSERT ON llm_cursor_accounts
FOR EACH ROW EXECUTE FUNCTION llm_register_account_oauth();
DROP TRIGGER IF EXISTS llm_cursor_oauth_delete ON llm_cursor_accounts;
CREATE TRIGGER llm_cursor_oauth_delete BEFORE DELETE ON llm_cursor_accounts
FOR EACH ROW EXECUTE FUNCTION llm_register_account_oauth();

-- Existing explicit account imports/credential edits also replace a login.
-- Their UPDATE/UPSERT invokes this function while holding the account row lock,
-- so archiving the displaced login and writing the new auth are one statement.
-- Automatic refresh uses its separate CAS UPDATE and keeps the OAuth UUID.
CREATE OR REPLACE FUNCTION llm_capture_account_oauth(
    p_provider TEXT, p_name TEXT, p_old_auth JSONB, p_new_auth JSONB, p_now BIGINT
) RETURNS JSONB LANGUAGE plpgsql AS $$
DECLARE
    previous_id UUID;
    previous_provider TEXT;
BEGIN
    SELECT id, provider INTO previous_id, previous_provider
    FROM llm_oauth_sessions
    WHERE (p_provider = 'codex' AND codex_account_name = p_name)
       OR (p_provider <> 'codex' AND cursor_account_name = p_name)
    FOR UPDATE;

    IF previous_id IS NOT NULL AND previous_provider = p_provider
       AND p_old_auth IS NOT DISTINCT FROM p_new_auth THEN
        RETURN p_new_auth;
    END IF;

    UPDATE llm_oauth_sessions SET codex_account_name = NULL,
        cursor_account_name = NULL, auth_json = p_old_auth, updated_at_ms = p_now
    WHERE id = previous_id;

    INSERT INTO llm_oauth_sessions (provider, codex_account_name,
        cursor_account_name, last_account_name, created_at_ms, updated_at_ms)
    VALUES (p_provider, CASE WHEN p_provider = 'codex' THEN p_name ELSE NULL END,
        CASE WHEN p_provider <> 'codex' THEN p_name ELSE NULL END, p_name, p_now, p_now);
    RETURN p_new_auth;
END;
$$;
