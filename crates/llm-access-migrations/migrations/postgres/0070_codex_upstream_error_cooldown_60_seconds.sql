-- Migration 0050 may already be recorded on deployed databases, so changing
-- its embedded SQL does not update the existing column default or seed value.
ALTER TABLE llm_runtime_config
    ALTER COLUMN codex_upstream_error_cooldown_seconds SET DEFAULT 60;

-- Only repair the old migration's seeded value. Preserve an operator-selected
-- cooldown if it has already been changed from the former 600-second default.
UPDATE llm_runtime_config
SET codex_upstream_error_cooldown_seconds = 60
WHERE id = 'default'
  AND codex_upstream_error_cooldown_seconds = 600;
