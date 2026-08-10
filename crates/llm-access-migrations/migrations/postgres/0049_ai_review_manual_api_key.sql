-- Allow operator-managed model profiles to use a directly entered provider key.
-- The reviewer API never returns this value; it only exposes a presence flag.
ALTER TABLE llm_moderation_ai_review_model_profiles
    ADD COLUMN IF NOT EXISTS api_key TEXT;
