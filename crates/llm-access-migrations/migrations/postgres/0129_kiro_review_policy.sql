-- Older provider processes decode codex_fallback with deny_unknown_fields.
-- Keep new opt-ins isolated. No row rewrites or automatic activation.
SET LOCAL lock_timeout = '3s';
ALTER TABLE llm_key_route_config ADD COLUMN IF NOT EXISTS kiro_review_policy JSONB;
