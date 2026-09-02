-- Move Cursor onto the shared llm-access key/group/account policy model.

ALTER TABLE llm_cursor_accounts
    ADD COLUMN IF NOT EXISTS upstream_provider TEXT NOT NULL DEFAULT 'cursor'
        CHECK (upstream_provider IN ('cursor', 'grok')),
    ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'active'
        CHECK (status IN ('active', 'disabled', 'unavailable')),
    ADD COLUMN IF NOT EXISTS request_max_concurrency BIGINT
        CHECK (request_max_concurrency IS NULL OR request_max_concurrency >= 1),
    ADD COLUMN IF NOT EXISTS request_min_start_interval_ms BIGINT
        CHECK (
            request_min_start_interval_ms IS NULL
            OR request_min_start_interval_ms >= 0
        ),
    ADD COLUMN IF NOT EXISTS request_rpm_limit BIGINT NOT NULL DEFAULT 30
        CHECK (request_rpm_limit >= 1),
    ADD COLUMN IF NOT EXISTS proxy_mode TEXT NOT NULL DEFAULT 'inherit'
        CHECK (proxy_mode IN ('inherit', 'none', 'fixed')),
    ADD COLUMN IF NOT EXISTS proxy_config_id TEXT
        REFERENCES llm_proxy_configs(proxy_config_id),
    ADD COLUMN IF NOT EXISTS last_error TEXT;

-- Earlier revisions of this feature branch persisted an independent selected
-- account and ACP runtime. Shared key/group routing supersedes both concepts.
DROP INDEX IF EXISTS idx_llm_cursor_accounts_one_selected;
ALTER TABLE llm_cursor_accounts DROP COLUMN IF EXISTS selected;
DROP TABLE IF EXISTS llm_cursor_acp_sessions;
DROP TABLE IF EXISTS llm_cursor_acp_runtime;

CREATE INDEX IF NOT EXISTS idx_llm_cursor_accounts_status
    ON llm_cursor_accounts(status);

ALTER TABLE llm_keys
    DROP CONSTRAINT IF EXISTS llm_keys_provider_type_check;
ALTER TABLE llm_keys
    ADD CONSTRAINT llm_keys_provider_type_check
    CHECK (provider_type IN ('codex', 'kiro', 'cursor'));

ALTER TABLE llm_account_groups
    DROP CONSTRAINT IF EXISTS llm_account_groups_provider_type_check;
ALTER TABLE llm_account_groups
    ADD CONSTRAINT llm_account_groups_provider_type_check
    CHECK (provider_type IN ('codex', 'kiro', 'cursor'));

ALTER TABLE llm_proxy_bindings
    DROP CONSTRAINT IF EXISTS llm_proxy_bindings_provider_type_check;
ALTER TABLE llm_proxy_bindings
    ADD CONSTRAINT llm_proxy_bindings_provider_type_check
    CHECK (provider_type IN ('codex', 'kiro', 'cursor'));

ALTER TABLE llm_proxy_config_endpoint_checks
    DROP CONSTRAINT IF EXISTS llm_proxy_config_endpoint_checks_provider_type_check;
ALTER TABLE llm_proxy_config_endpoint_checks
    ADD CONSTRAINT llm_proxy_config_endpoint_checks_provider_type_check
    CHECK (provider_type IN ('codex', 'kiro', 'cursor'));
