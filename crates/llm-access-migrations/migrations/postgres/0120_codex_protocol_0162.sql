-- Advance the previous default while preserving operator-pinned versions.
UPDATE llm_runtime_config
SET codex_client_version = '0.162.0'
WHERE codex_client_version = '0.159.1';
