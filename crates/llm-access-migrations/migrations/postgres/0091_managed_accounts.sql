-- Atomic ownership migration. The migration runner supplies the transaction.
-- Stop old data-plane writers before applying; no runtime dual reads or writes.
LOCK TABLE llm_cursor_accounts, llm_oauth_sessions IN ACCESS EXCLUSIVE MODE;

CREATE TABLE llm_managed_accounts (LIKE llm_cursor_accounts INCLUDING ALL);
INSERT INTO llm_managed_accounts SELECT * FROM llm_cursor_accounts;

-- Compare every field, including auth JSON and cached identity/model snapshots.
-- EXCEPT ALL also detects duplicate or missing rows; never print credentials.
DO $$
BEGIN
    IF EXISTS (
        (SELECT * FROM llm_cursor_accounts EXCEPT ALL SELECT * FROM llm_managed_accounts)
        UNION ALL
        (SELECT * FROM llm_managed_accounts EXCEPT ALL SELECT * FROM llm_cursor_accounts)
    ) THEN RAISE EXCEPTION 'managed-account copy validation failed'; END IF;
    IF EXISTS (
        SELECT 1 FROM llm_oauth_sessions o
        LEFT JOIN llm_managed_accounts a ON a.account_id = o.cursor_account_name
        WHERE o.cursor_account_name IS NOT NULL
          AND (a.account_id IS NULL OR a.upstream_provider <> o.provider)
    ) THEN RAISE EXCEPTION 'managed-account OAuth binding validation failed'; END IF;
END $$;

-- LIKE INCLUDING ALL does not copy outgoing foreign keys. Preserve proxy
-- ownership and any extension references before replacing the old table.
DO $$
DECLARE fk RECORD;
BEGIN
    FOR fk IN SELECT conname, pg_get_constraintdef(oid) AS definition
        FROM pg_constraint WHERE conrelid = 'llm_cursor_accounts'::regclass AND contype = 'f'
    LOOP
        EXECUTE format('ALTER TABLE llm_managed_accounts ADD CONSTRAINT %I %s', fk.conname,
            replace(fk.definition, 'llm_cursor_accounts', 'llm_managed_accounts'));
    END LOOP;
END $$;

-- Repoint every account FK, including any usage/group extension table. The FK
-- recreation validates all referencing rows before the old table is dropped.
DO $$
DECLARE fk RECORD;
BEGIN
    FOR fk IN SELECT conrelid::regclass AS relation, conname, pg_get_constraintdef(oid) AS definition
        FROM pg_constraint WHERE confrelid = 'llm_cursor_accounts'::regclass AND contype = 'f'
    LOOP
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I', fk.relation, fk.conname);
        EXECUTE format('ALTER TABLE %s ADD CONSTRAINT %I %s', fk.relation, fk.conname,
            replace(fk.definition, 'llm_cursor_accounts', 'llm_managed_accounts'));
    END LOOP;
END $$;
ALTER TABLE llm_oauth_sessions RENAME COLUMN cursor_account_name TO managed_account_name;
CREATE INDEX idx_llm_managed_accounts_provider ON llm_managed_accounts (upstream_provider, account_id);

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
DECLARE
    previous_id UUID;
    previous_provider TEXT;
BEGIN
    SELECT id, provider INTO previous_id, previous_provider
    FROM llm_oauth_sessions
    WHERE (p_provider = 'codex' AND codex_account_name = p_name)
       OR (p_provider <> 'codex' AND managed_account_name = p_name)
    FOR UPDATE;

    IF previous_id IS NOT NULL AND previous_provider = p_provider
       AND p_old_auth IS NOT DISTINCT FROM p_new_auth THEN
        RETURN p_new_auth;
    END IF;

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

CREATE TRIGGER llm_managed_oauth_insert AFTER INSERT ON llm_managed_accounts
FOR EACH ROW EXECUTE FUNCTION llm_register_account_oauth();
CREATE TRIGGER llm_managed_oauth_delete BEFORE DELETE ON llm_managed_accounts
FOR EACH ROW EXECUTE FUNCTION llm_register_account_oauth();

-- No CASCADE: an unexpected dependency blocks the migration and rolls it back.
DROP TABLE llm_cursor_accounts;
