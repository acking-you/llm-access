-- Keep codex_fallback and kiro_review_policy readable by earlier binaries.
-- Existing keys keep their exact route until explicitly opted in.
ALTER TABLE llm_key_route_config
    ADD COLUMN kiro_sol_pool_fallback BOOLEAN NOT NULL DEFAULT FALSE;
