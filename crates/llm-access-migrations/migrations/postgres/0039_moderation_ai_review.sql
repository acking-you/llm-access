-- AI-assisted moderation review workflow.
--
-- This is intentionally control-plane state, not request hot-path state. The
-- worker stores model profiles, run history, per-session review records, and
-- event logs here so the local TypeScript console can show exactly what the bot
-- saw, asked, decided, and wrote.

CREATE TABLE IF NOT EXISTS llm_moderation_ai_review_model_profiles (
    id BIGSERIAL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE CHECK (length(name) > 0),
    provider TEXT NOT NULL CHECK (provider IN ('openai-compatible', 'anthropic')),
    base_url TEXT NOT NULL CHECK (length(base_url) > 0),
    model TEXT NOT NULL CHECK (length(model) > 0),
    api_key_env TEXT NOT NULL DEFAULT '',
    temperature DOUBLE PRECISION CHECK (
        temperature IS NULL OR (temperature >= 0 AND temperature <= 2)
    ),
    max_tokens BIGINT CHECK (max_tokens IS NULL OR max_tokens > 0),
    timeout_ms BIGINT NOT NULL DEFAULT 120000 CHECK (timeout_ms > 0),
    is_default BOOLEAN NOT NULL DEFAULT FALSE,
    disabled BOOLEAN NOT NULL DEFAULT FALSE,
    last_test_status TEXT,
    last_test_latency_ms BIGINT,
    last_test_error TEXT,
    last_tested_at_ms BIGINT CHECK (last_tested_at_ms IS NULL OR last_tested_at_ms >= 0),
    created_at_ms BIGINT NOT NULL CHECK (created_at_ms >= 0),
    updated_at_ms BIGINT NOT NULL CHECK (updated_at_ms >= 0)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_llm_moderation_ai_review_profiles_one_default
    ON llm_moderation_ai_review_model_profiles ((is_default))
    WHERE is_default AND NOT disabled;

INSERT INTO llm_moderation_ai_review_model_profiles (
    name,
    provider,
    base_url,
    model,
    api_key_env,
    temperature,
    max_tokens,
    timeout_ms,
    is_default,
    created_at_ms,
    updated_at_ms
) VALUES (
    'local-antigravity',
    'openai-compatible',
    'http://127.0.0.1:8045/v1',
    'gemini-3-flash',
    'ANTIGRAVITY_MANAGER_API_KEY',
    0,
    4096,
    120000,
    TRUE,
    1704067200000,
    1704067200000
) ON CONFLICT (name) DO NOTHING;

CREATE TABLE IF NOT EXISTS llm_moderation_ai_review_runs (
    id UUID PRIMARY KEY,
    status TEXT NOT NULL CHECK (
        status IN ('queued', 'running', 'completed', 'failed', 'cancelled')
    ),
    model_profile_id BIGINT REFERENCES llm_moderation_ai_review_model_profiles(id)
        ON DELETE SET NULL,
    model_profile_snapshot_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    filter_status TEXT NOT NULL DEFAULT 'banned',
    filter_search TEXT NOT NULL DEFAULT '',
    limit_rows BIGINT NOT NULL CHECK (limit_rows > 0),
    dry_run BOOLEAN NOT NULL DEFAULT FALSE,
    rerun_reviewed BOOLEAN NOT NULL DEFAULT FALSE,
    total_sessions BIGINT NOT NULL DEFAULT 0 CHECK (total_sessions >= 0),
    reviewed_sessions BIGINT NOT NULL DEFAULT 0 CHECK (reviewed_sessions >= 0),
    unbanned_sessions BIGINT NOT NULL DEFAULT 0 CHECK (unbanned_sessions >= 0),
    kept_banned_sessions BIGINT NOT NULL DEFAULT 0 CHECK (kept_banned_sessions >= 0),
    skipped_sessions BIGINT NOT NULL DEFAULT 0 CHECK (skipped_sessions >= 0),
    keywords_inserted BIGINT NOT NULL DEFAULT 0 CHECK (keywords_inserted >= 0),
    failure_count BIGINT NOT NULL DEFAULT 0 CHECK (failure_count >= 0),
    error TEXT,
    started_at_ms BIGINT CHECK (started_at_ms IS NULL OR started_at_ms >= 0),
    completed_at_ms BIGINT CHECK (completed_at_ms IS NULL OR completed_at_ms >= 0),
    created_at_ms BIGINT NOT NULL CHECK (created_at_ms >= 0),
    updated_at_ms BIGINT NOT NULL CHECK (updated_at_ms >= 0)
);

CREATE INDEX IF NOT EXISTS idx_llm_moderation_ai_review_runs_created_at
    ON llm_moderation_ai_review_runs(created_at_ms DESC);

CREATE TABLE IF NOT EXISTS llm_moderation_ai_review_items (
    id UUID PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES llm_moderation_ai_review_runs(id) ON DELETE CASCADE,
    banned_session_id BIGINT NOT NULL,
    hit_key TEXT NOT NULL CHECK (length(hit_key) > 0),
    session_key TEXT NOT NULL DEFAULT '',
    session_id TEXT NOT NULL DEFAULT '',
    matched_keyword TEXT NOT NULL DEFAULT '',
    item_status TEXT NOT NULL CHECK (
        item_status IN (
            'queued',
            'prompted',
            'model_failed',
            'parsed',
            'action_applied',
            'action_failed',
            'skipped'
        )
    ),
    decision TEXT CHECK (decision IS NULL OR decision IN ('unban', 'keep_banned')),
    confidence DOUBLE PRECISION CHECK (
        confidence IS NULL OR (confidence >= 0 AND confidence <= 1)
    ),
    review_packet_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    prompt TEXT NOT NULL DEFAULT '',
    raw_response TEXT NOT NULL DEFAULT '',
    parsed_response_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    suggested_keywords_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    inserted_keywords_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    action_status TEXT,
    action_summary TEXT,
    error TEXT,
    created_at_ms BIGINT NOT NULL CHECK (created_at_ms >= 0),
    updated_at_ms BIGINT NOT NULL CHECK (updated_at_ms >= 0),
    UNIQUE (run_id, banned_session_id)
);

CREATE INDEX IF NOT EXISTS idx_llm_moderation_ai_review_items_run
    ON llm_moderation_ai_review_items(run_id, created_at_ms ASC);

CREATE INDEX IF NOT EXISTS idx_llm_moderation_ai_review_items_hit_key
    ON llm_moderation_ai_review_items(hit_key, created_at_ms DESC);

CREATE TABLE IF NOT EXISTS llm_moderation_ai_review_events (
    id BIGSERIAL PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES llm_moderation_ai_review_runs(id) ON DELETE CASCADE,
    item_id UUID REFERENCES llm_moderation_ai_review_items(id) ON DELETE SET NULL,
    event_type TEXT NOT NULL CHECK (length(event_type) > 0),
    level TEXT NOT NULL DEFAULT 'info' CHECK (level IN ('debug', 'info', 'warn', 'error')),
    message TEXT NOT NULL DEFAULT '',
    payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at_ms BIGINT NOT NULL CHECK (created_at_ms >= 0)
);

CREATE INDEX IF NOT EXISTS idx_llm_moderation_ai_review_events_run
    ON llm_moderation_ai_review_events(run_id, id ASC);
