ALTER TABLE llm_codex_accounts
    ADD COLUMN IF NOT EXISTS installation_id UUID;

UPDATE llm_codex_accounts
SET installation_id = gen_random_uuid()
WHERE installation_id IS NULL;

ALTER TABLE llm_codex_accounts
    ALTER COLUMN installation_id SET DEFAULT gen_random_uuid(),
    ALTER COLUMN installation_id SET NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_llm_codex_accounts_installation_id
    ON llm_codex_accounts(installation_id);
