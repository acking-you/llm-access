CREATE TABLE IF NOT EXISTS llm_codex_session_snapshots (
    account_identity TEXT PRIMARY KEY,
    state_json JSONB NOT NULL,
    updated_at_ms BIGINT NOT NULL
);

UPDATE llm_codex_accounts
SET settings_json = jsonb_set(settings_json, '{session_capacity}',
    '{"fill_subagents_first":true,"rotation_seconds":7200,"rotation_gap_seconds":300}'::jsonb
    || settings_json->'session_capacity')
WHERE jsonb_typeof(settings_json->'session_capacity') = 'object';
