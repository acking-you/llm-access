-- Existing accounts keep their current routing until explicitly configured.
UPDATE llm_codex_accounts
SET settings_json = jsonb_set(settings_json, '{session_capacity}',
    '{"max_root_sessions":0,"window_seconds":600,"subagent_fallback_enabled":false,"max_children_per_root":8,"max_new_children_per_window":32}'::jsonb, true)
WHERE NOT settings_json ? 'session_capacity';
