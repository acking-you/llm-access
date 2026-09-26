-- Existing Kiro keys use client settings first. Other existing keys keep
-- their forced effort; newly created keys use defaults on every provider.
ALTER TABLE llm_key_route_config
    ADD COLUMN reasoning_mode TEXT NOT NULL DEFAULT 'default'
    CHECK (reasoning_mode IN ('default', 'passthrough', 'force'));

UPDATE llm_key_route_config r SET reasoning_mode = 'force'
FROM llm_keys k WHERE k.key_id = r.key_id AND k.provider_type <> 'kiro';
