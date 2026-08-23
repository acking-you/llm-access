ALTER TABLE llm_runtime_config
    ALTER COLUMN kiro_stream_idle_timeout_ms SET DEFAULT 90000;

-- Rewrite only the 30000 value shipped by migration 0064. Preserve every
-- other operator-selected timeout while moving off that short-lived policy.
UPDATE llm_runtime_config
SET kiro_stream_idle_timeout_ms = 90000
WHERE id = 'default'
  AND kiro_stream_idle_timeout_ms = 30000;
