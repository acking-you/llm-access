ALTER TABLE llm_runtime_config
    ADD COLUMN IF NOT EXISTS kiro_auth_refresh_max_concurrency BIGINT NOT NULL DEFAULT 8 CHECK (
        kiro_auth_refresh_max_concurrency BETWEEN 1 AND 256
    ),
    ADD COLUMN IF NOT EXISTS kiro_auth_refresh_per_proxy_max_concurrency BIGINT NOT NULL DEFAULT 1 CHECK (
        kiro_auth_refresh_per_proxy_max_concurrency BETWEEN 1 AND 256
    );
