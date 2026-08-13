UPDATE llm_runtime_config
SET codex_client_version = '0.148.0'
WHERE codex_client_version IN ('0.144.1', '0.146.0');
