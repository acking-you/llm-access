-- Account charges must survive analytics retention and upstream balance refresh.
-- Existing histories require an explicit, quiesced credit-only reconciliation;
-- token/pricing totals and already-applied batch markers must not be replayed.
ALTER TABLE llm_account_model_usage_rollups
    ADD COLUMN credit_total numeric NOT NULL DEFAULT 0 CHECK (credit_total >= 0),
    ADD COLUMN credit_missing_events bigint NOT NULL DEFAULT 0 CHECK (credit_missing_events >= 0),
    ADD COLUMN credit_history_complete boolean NOT NULL DEFAULT false;
