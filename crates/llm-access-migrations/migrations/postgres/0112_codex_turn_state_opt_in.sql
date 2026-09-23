-- Switch the previous implicit opt-in to explicit operator consent. Existing
-- keys and the background collector start disabled once on upgrade; later
-- per-key and collector settings remain independently configurable.
ALTER TABLE llm_key_route_config
    ALTER COLUMN codex_turn_state_enabled SET DEFAULT FALSE;
UPDATE llm_key_route_config
SET codex_turn_state_enabled = FALSE
WHERE codex_turn_state_enabled;
UPDATE llm_runtime_config
SET codex_turn_state_json = jsonb_set(
    codex_turn_state_json::jsonb, '{collection_enabled}', 'false'::jsonb
)::text,
    updated_at_ms = (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT;
