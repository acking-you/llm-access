-- Fast/priority routing costs extra upstream usage, so it is now opt-in.
-- Only the default for newly created keys changes here; existing key rows keep
-- their operator-chosen value. Codex accounts gate fast independently through
-- settings_json.codex_fast_enabled, which is absent (false) until enabled.
ALTER TABLE IF EXISTS llm_key_route_config
    ALTER COLUMN codex_fast_enabled SET DEFAULT FALSE;
