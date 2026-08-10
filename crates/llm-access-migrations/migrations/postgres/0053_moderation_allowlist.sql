-- Context-scoped moderation allowlist phrases.
--
-- These phrases do not skip moderation for a whole request. The in-memory
-- matcher suppresses only blocklist hits whose exact normalized byte range is
-- fully contained by an allowlist phrase matched in the same request.

CREATE TABLE IF NOT EXISTS llm_moderation_allowlist_keywords (
    id BIGSERIAL PRIMARY KEY,
    keyword TEXT NOT NULL UNIQUE CHECK (length(keyword) > 0),
    note TEXT,
    source TEXT NOT NULL DEFAULT 'txt' CHECK (source IN ('txt', 'json')),
    created_at_ms BIGINT NOT NULL CHECK (created_at_ms >= 0)
);
