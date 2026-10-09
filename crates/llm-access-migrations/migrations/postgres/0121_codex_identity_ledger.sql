-- The bounded routing cache is an accelerator, not the lifetime of a Codex ID.
-- Rows are immutable and survive cache eviction, idle expiry and API restarts.
CREATE TABLE llm_codex_identity_aliases (
    fingerprint TEXT PRIMARY KEY CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
