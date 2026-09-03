-- Cache last-good provider identity, allowance, model catalog, and billed
-- usage without placing volatile upstream calls on the account-list path.

ALTER TABLE llm_cursor_accounts
    ADD COLUMN IF NOT EXISTS upstream_snapshot_json JSONB,
    ADD COLUMN IF NOT EXISTS upstream_snapshot_at_ms BIGINT
        CHECK (upstream_snapshot_at_ms IS NULL OR upstream_snapshot_at_ms >= 0),
    ADD COLUMN IF NOT EXISTS upstream_snapshot_error TEXT;
