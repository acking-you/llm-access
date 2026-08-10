-- Content-based grouping for banned moderation sessions.
--
-- `content_group_key` is a session-independent hash of the normalized,
-- user-visible dialogue captured for a banned session. Two sessions whose
-- conversation is byte-identical after normalization share a key even when
-- their session ids differ, so the AI review worker can review one
-- representative per group and apply that decision to the whole group.
--
-- New rows are inserted with the default empty string by the gate; the
-- ai-review worker backfills the real key from the captured request body
-- (the migration cannot run the Rust text normalizer). An empty key means
-- "ungrouped" and is treated as a per-session singleton by callers.

ALTER TABLE llm_moderation_banned_sessions
    ADD COLUMN IF NOT EXISTS content_group_key TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_llm_moderation_banned_sessions_content_group
    ON llm_moderation_banned_sessions(content_group_key, banned_at_ms DESC);
