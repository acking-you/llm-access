-- One-time rollout of the enabled default; migration 82 is already deployed.
-- Missing policy / exact old default -> 5 roots per 600s, bounded child mounts.
-- Customized policies -> unchanged. After this migration, an explicit zero
-- remains an opt-out because the migration ledger prevents another backfill.
UPDATE llm_codex_accounts
SET settings_json = jsonb_set(settings_json, '{session_capacity}',
    '{"max_root_sessions":5,"window_seconds":600,"subagent_fallback_enabled":true,"max_children_per_root":8,"max_new_children_per_window":32}'::jsonb, true),
    updated_at_ms = GREATEST(updated_at_ms + 1, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint)
WHERE NOT settings_json ? 'session_capacity'
   OR settings_json -> 'session_capacity' =
      '{"max_root_sessions":0,"window_seconds":600,"subagent_fallback_enabled":false,"max_children_per_root":8,"max_new_children_per_window":32}'::jsonb;
