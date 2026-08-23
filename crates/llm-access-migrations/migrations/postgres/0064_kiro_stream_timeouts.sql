ALTER TABLE llm_runtime_config
    ADD COLUMN IF NOT EXISTS kiro_stream_idle_timeout_ms BIGINT NOT NULL DEFAULT 30000 CHECK (
        kiro_stream_idle_timeout_ms BETWEEN 1000 AND 300000
    );

ALTER TABLE llm_runtime_config
    ALTER COLUMN kiro_upstream_headers_timeout_ms SET DEFAULT 30000;

-- 60000 was the sole shipped default. Move the singleton runtime row to the
-- new policy while preserving every other explicitly configured duration.
UPDATE llm_runtime_config
SET kiro_upstream_headers_timeout_ms = 30000
WHERE id = 'default'
  AND kiro_upstream_headers_timeout_ms = 60000;
