-- Keep the review-only setting outside the existing fallback JSON. Older
-- independently deployed services decode that JSON with deny_unknown_fields.
ALTER TABLE llm_key_route_config
    ADD COLUMN IF NOT EXISTS review_kiro_key_id TEXT;
