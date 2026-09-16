-- Packing uses a soft root target and one synthetic child level. Remove the
-- obsolete child-creation admission limit before strict settings deserialization.
UPDATE llm_codex_accounts
SET settings_json = settings_json #- '{session_capacity,max_new_children_per_window}'
WHERE settings_json->'session_capacity' ? 'max_new_children_per_window';
