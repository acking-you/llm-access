-- Empty means no operator overrides. Old processes can still use the row.
ALTER TABLE llm_runtime_config
    ADD COLUMN fallback_model_mappings_json TEXT NOT NULL DEFAULT '[]'
    CHECK (jsonb_typeof(fallback_model_mappings_json::jsonb) = 'array');
