ALTER TABLE IF EXISTS llm_key_route_config
    ADD COLUMN IF NOT EXISTS codex_fast_mode TEXT;

UPDATE llm_key_route_config
SET codex_fast_mode = CASE
    WHEN codex_fast_enabled THEN 'passthrough'
    ELSE 'force_off'
END
WHERE codex_fast_mode IS NULL
   OR codex_fast_mode NOT IN ('force_off', 'force_on', 'passthrough');

ALTER TABLE IF EXISTS llm_key_route_config
    ALTER COLUMN codex_fast_mode SET DEFAULT 'force_off',
    ALTER COLUMN codex_fast_mode SET NOT NULL;

ALTER TABLE IF EXISTS llm_key_route_config
    ADD CONSTRAINT llm_key_route_config_codex_fast_mode_check
    CHECK (codex_fast_mode IN ('force_off', 'force_on', 'passthrough'));
