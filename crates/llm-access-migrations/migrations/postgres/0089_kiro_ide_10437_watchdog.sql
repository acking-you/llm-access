ALTER TABLE llm_runtime_config
    ALTER COLUMN kiro_stream_idle_timeout_ms SET DEFAULT 300000;

-- Move the previous shipped default to the IDE watchdog deadline, preserving
-- operator-selected deadlines.
UPDATE llm_runtime_config
SET kiro_stream_idle_timeout_ms = 300000
WHERE id = 'default' AND kiro_stream_idle_timeout_ms = 90000;
