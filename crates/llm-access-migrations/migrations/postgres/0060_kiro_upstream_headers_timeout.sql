ALTER TABLE llm_runtime_config
    ADD COLUMN IF NOT EXISTS kiro_upstream_headers_timeout_ms BIGINT NOT NULL DEFAULT 60000 CHECK (
        kiro_upstream_headers_timeout_ms BETWEEN 1000 AND 300000
    );
