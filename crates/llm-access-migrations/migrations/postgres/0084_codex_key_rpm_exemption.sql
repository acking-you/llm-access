ALTER TABLE llm_key_route_config
    ADD COLUMN codex_account_rpm_exempt BOOLEAN NOT NULL DEFAULT FALSE;
