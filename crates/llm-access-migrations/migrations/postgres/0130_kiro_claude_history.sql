-- Evidence is private inventory state. Neither a failed lookup nor a single
-- rejected model changes a confirmed whole-family observation.
CREATE TABLE IF NOT EXISTS llm_kiro_claude_history (
    account_name TEXT NOT NULL REFERENCES llm_kiro_accounts(account_name)
        ON UPDATE CASCADE ON DELETE CASCADE,
    identity_digest TEXT NOT NULL CHECK (identity_digest ~ '^[a-f0-9]{64}$'),
    claimed_night_ms BIGINT CHECK (claimed_night_ms > 0),
    first_at_ms BIGINT CHECK (first_at_ms > 0),
    through_ms BIGINT CHECK (through_ms >= first_at_ms),
    source TEXT CHECK (source IN ('catalog', 'archive', 'snapshot')),
    latest JSONB,
    denial JSONB,
    CHECK (num_nonnulls(first_at_ms, through_ms, source) IN (0, 3)),
    PRIMARY KEY (account_name, identity_digest)
);
