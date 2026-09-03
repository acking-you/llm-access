-- Cursor OAuth account pool (selected account + standbys).

CREATE TABLE IF NOT EXISTS llm_cursor_accounts (
    account_id TEXT PRIMARY KEY,
    label TEXT,
    email TEXT,
    user_id TEXT,
    source TEXT NOT NULL DEFAULT 'postgres',
    selected BOOLEAN NOT NULL DEFAULT FALSE,
    auth_json JSONB NOT NULL,
    created_at_ms BIGINT NOT NULL CHECK (created_at_ms >= 0),
    updated_at_ms BIGINT NOT NULL CHECK (updated_at_ms >= 0)
);

-- A schema-only Neon branch can contain the final table shape while omitting
-- this migration's ledger row. Migration 74 removes `selected`, so make the
-- historical index setup replay-safe before that migration removes it again.
ALTER TABLE llm_cursor_accounts
    ADD COLUMN IF NOT EXISTS selected BOOLEAN NOT NULL DEFAULT FALSE;

CREATE UNIQUE INDEX IF NOT EXISTS idx_llm_cursor_accounts_one_selected
    ON llm_cursor_accounts ((1))
    WHERE selected;

CREATE INDEX IF NOT EXISTS idx_llm_cursor_accounts_updated
    ON llm_cursor_accounts (updated_at_ms DESC);
