-- Opt-in: existing keys retain encrypted replay context.
ALTER TABLE llm_key_route_config
    ADD COLUMN codex_strip_encrypted_content BOOLEAN NOT NULL DEFAULT FALSE;
