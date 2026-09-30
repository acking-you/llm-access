-- One atomic snapshot set contains account admission state and the bounded
-- UUIDv7 alias cache. A typed scope avoids collisions with real account IDs.
ALTER TABLE llm_codex_session_snapshots
    ADD COLUMN kind TEXT NOT NULL DEFAULT 'account'
        CHECK (kind IN ('account', 'identity_cache'));
ALTER TABLE llm_codex_session_snapshots
    DROP CONSTRAINT llm_codex_session_snapshots_pkey,
    ADD PRIMARY KEY (kind, account_identity),
    ADD CHECK (kind <> 'identity_cache' OR account_identity = '');
