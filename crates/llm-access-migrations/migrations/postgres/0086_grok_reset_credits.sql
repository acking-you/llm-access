ALTER TABLE llm_cursor_accounts
    ADD COLUMN auto_reset_rate_limit_enabled boolean NOT NULL DEFAULT false,
    ADD COLUMN auto_reset_rate_limit_threshold_percent bigint NOT NULL DEFAULT 3
        CHECK (auto_reset_rate_limit_threshold_percent BETWEEN 1 AND 100);

-- The upstream identity, rather than the local account alias, serializes resets.
CREATE TABLE llm_grok_reset_credit_guards (
    user_id text PRIMARY KEY,
    pending_credit_id text,
    before_usage_json jsonb
);
CREATE TABLE llm_grok_reset_credit_attempts (
    user_id text NOT NULL,
    credit_id text NOT NULL,
    account_name text NOT NULL,
    idempotency_key text PRIMARY KEY,
    actor text NOT NULL,
    outcome text CHECK (outcome IN ('completed', 'failed', 'uncertain')),
    message text NOT NULL DEFAULT '',
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    CHECK (length(idempotency_key) BETWEEN 1 AND 128)
);

CREATE UNIQUE INDEX llm_grok_reset_credit_single_spend ON llm_grok_reset_credit_attempts (user_id, credit_id) WHERE outcome IS DISTINCT FROM 'failed';
