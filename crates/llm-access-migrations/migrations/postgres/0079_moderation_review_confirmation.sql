-- Old rows do not distinguish reviewer rejection from reviewer unavailability.
-- Keep them blocked, but do not silently grant fallback based on unknown provenance.
ALTER TABLE llm_moderation_banned_sessions
    ADD COLUMN IF NOT EXISTS review_confirmed BOOLEAN NOT NULL DEFAULT FALSE;
