-- Simplified AI moderation review loop state and item action metadata.

ALTER TABLE llm_moderation_ai_review_items
    ADD COLUMN IF NOT EXISTS review_fingerprint TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS rollback_status TEXT,
    ADD COLUMN IF NOT EXISTS rollback_note TEXT,
    ADD COLUMN IF NOT EXISTS rolled_back_at_ms BIGINT CHECK (
        rolled_back_at_ms IS NULL OR rolled_back_at_ms >= 0
    );

CREATE INDEX IF NOT EXISTS idx_llm_moderation_ai_review_items_fingerprint
    ON llm_moderation_ai_review_items(review_fingerprint, updated_at_ms DESC);

CREATE TABLE IF NOT EXISTS llm_moderation_ai_review_loop_state (
    id BIGINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    interval_seconds BIGINT NOT NULL DEFAULT 60 CHECK (interval_seconds > 0),
    batch_limit BIGINT NOT NULL DEFAULT 20 CHECK (batch_limit > 0),
    active_profile_id BIGINT REFERENCES llm_moderation_ai_review_model_profiles(id)
        ON DELETE SET NULL,
    current_run_id UUID REFERENCES llm_moderation_ai_review_runs(id) ON DELETE SET NULL,
    last_run_id UUID REFERENCES llm_moderation_ai_review_runs(id) ON DELETE SET NULL,
    last_tick_at_ms BIGINT CHECK (last_tick_at_ms IS NULL OR last_tick_at_ms >= 0),
    next_tick_at_ms BIGINT CHECK (next_tick_at_ms IS NULL OR next_tick_at_ms >= 0),
    last_error TEXT,
    created_at_ms BIGINT NOT NULL CHECK (created_at_ms >= 0),
    updated_at_ms BIGINT NOT NULL CHECK (updated_at_ms >= 0)
);

INSERT INTO llm_moderation_ai_review_loop_state (
    id,
    enabled,
    interval_seconds,
    batch_limit,
    created_at_ms,
    updated_at_ms
) VALUES (
    1,
    FALSE,
    60,
    20,
    1704067200000,
    1704067200000
) ON CONFLICT (id) DO NOTHING;
