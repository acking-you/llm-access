-- Graphs are stored in the existing per-key JSONB policy. Connections are shared
-- and never copied into key/auth policy payloads or public routing diagnostics.
ALTER TABLE llm_runtime_config
    ADD COLUMN fallback_services_json TEXT NOT NULL DEFAULT '[]'
    CHECK (jsonb_typeof(fallback_services_json::jsonb) = 'array');
