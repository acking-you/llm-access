-- Enabled injection now enters the key's independent model chain when no
-- account ticket is usable. Upgrade previously implicit passthrough/strict
-- policies explicitly rather than keeping stale cold-start behavior.
UPDATE llm_runtime_config
SET codex_turn_state_json = jsonb_set(
    codex_turn_state_json::jsonb, '{state_fallback}', '"model_chain"'::jsonb
)::text;
