-- Configurable prompts for the AI moderation review worker.
--
-- One editable row per prompt "slot" (review system prompt, review user-message
-- template, and the profile completion probe). Default content is seeded from
-- the Rust source of truth on connect (INSERT ... ON CONFLICT DO NOTHING), so
-- this migration only defines the table; operator edits are preserved across
-- restarts.

CREATE TABLE IF NOT EXISTS llm_moderation_ai_review_prompts (
    id BIGSERIAL PRIMARY KEY,
    slot TEXT NOT NULL UNIQUE CHECK (length(slot) > 0),
    name TEXT NOT NULL CHECK (length(name) > 0),
    description TEXT NOT NULL DEFAULT '',
    content TEXT NOT NULL,
    updated_by TEXT NOT NULL DEFAULT 'default',
    created_at_ms BIGINT NOT NULL CHECK (created_at_ms >= 0),
    updated_at_ms BIGINT NOT NULL CHECK (updated_at_ms >= 0)
);
