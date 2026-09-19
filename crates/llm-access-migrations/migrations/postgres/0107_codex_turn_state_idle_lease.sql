-- Preserve custom longer retention, but never GC an idle account before its
-- configured ticket lifetime. Missing settings adopt the one-hour default.
UPDATE llm_runtime_config
SET codex_turn_state_json = jsonb_set(
    codex_turn_state_json::jsonb, '{idle_lifetime_seconds}',
    to_jsonb(GREATEST(
        COALESCE((codex_turn_state_json::jsonb ->> 'idle_lifetime_seconds')::bigint, 3600),
        COALESCE((codex_turn_state_json::jsonb ->> 'state_ttl_seconds')::bigint, 3600)
    ))
)::text;
