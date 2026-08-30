-- Cursor ACP session map, runtime knobs, and usage-provider CHECK expansion.

CREATE TABLE IF NOT EXISTS llm_cursor_acp_runtime (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    prompt_max_concurrency BIGINT NOT NULL DEFAULT 1 CHECK (
        prompt_max_concurrency BETWEEN 1 AND 8
    ),
    rpm BIGINT NOT NULL DEFAULT 30 CHECK (rpm >= 1),
    live_session_max BIGINT NOT NULL DEFAULT 64 CHECK (
        live_session_max BETWEEN 1 AND 4096
    ),
    mapped_session_max BIGINT NOT NULL DEFAULT 4096 CHECK (
        mapped_session_max BETWEEN 1 AND 65536
    ),
    session_ttl_seconds BIGINT NOT NULL DEFAULT 21600 CHECK (
        session_ttl_seconds BETWEEN 60 AND 86400
    ),
    parked_call_timeout_ms BIGINT NOT NULL DEFAULT 300000 CHECK (
        parked_call_timeout_ms >= 1000
    ),
    rpc_timeout_ms BIGINT NOT NULL DEFAULT 60000 CHECK (rpc_timeout_ms >= 1000),
    hung_prompt_timeout_ms BIGINT NOT NULL DEFAULT 600000 CHECK (
        hung_prompt_timeout_ms >= 5000
    ),
    child_restart_hang_threshold BIGINT NOT NULL DEFAULT 3 CHECK (
        child_restart_hang_threshold BETWEEN 1 AND 32
    ),
    updated_at_ms BIGINT NOT NULL DEFAULT 0 CHECK (updated_at_ms >= 0)
);

INSERT INTO llm_cursor_acp_runtime (id, updated_at_ms)
VALUES (1, 0)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS llm_cursor_acp_sessions (
    cc_session_id TEXT PRIMARY KEY,
    acp_session_id TEXT NOT NULL,
    auth_fingerprint TEXT NOT NULL,
    model TEXT,
    state TEXT NOT NULL CHECK (state IN ('live', 'idle', 'parked', 'stale')),
    parked_count INT NOT NULL DEFAULT 0 CHECK (parked_count >= 0),
    created_at_ms BIGINT NOT NULL CHECK (created_at_ms >= 0),
    last_active_at_ms BIGINT NOT NULL CHECK (last_active_at_ms >= 0),
    parked_summary_json JSONB NOT NULL DEFAULT '[]'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_llm_cursor_acp_sessions_last_active
    ON llm_cursor_acp_sessions (last_active_at_ms DESC);

CREATE INDEX IF NOT EXISTS idx_llm_cursor_acp_sessions_state
    ON llm_cursor_acp_sessions (state);

DO $$
DECLARE
    r record;
BEGIN
    FOR r IN
        SELECT rel.relname AS table_name, con.conname AS constraint_name
        FROM pg_constraint con
        JOIN pg_class rel ON rel.oid = con.conrelid
        JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
        WHERE nsp.nspname = 'public'
          AND con.contype = 'c'
          AND rel.relname IN (
              'llm_account_model_usage_rollups',
              'llm_model_token_prices'
          )
          AND pg_get_constraintdef(con.oid) LIKE '%provider_type IN (%codex%kiro%)%'
          AND pg_get_constraintdef(con.oid) NOT LIKE '%cursor%'
    LOOP
        EXECUTE format(
            'ALTER TABLE %I DROP CONSTRAINT %I',
            r.table_name,
            r.constraint_name
        );
    END LOOP;
END
$$;

ALTER TABLE llm_account_model_usage_rollups
    DROP CONSTRAINT IF EXISTS llm_account_model_usage_rollups_provider_type_check;
ALTER TABLE llm_account_model_usage_rollups
    ADD CONSTRAINT llm_account_model_usage_rollups_provider_type_check
    CHECK (provider_type IN ('codex', 'kiro', 'cursor'));

ALTER TABLE llm_model_token_prices
    DROP CONSTRAINT IF EXISTS llm_model_token_prices_provider_type_check;
ALTER TABLE llm_model_token_prices
    ADD CONSTRAINT llm_model_token_prices_provider_type_check
    CHECK (provider_type IN ('codex', 'kiro', 'cursor'));
