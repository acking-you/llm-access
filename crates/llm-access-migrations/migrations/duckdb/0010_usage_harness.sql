-- Older facts remain NULL. Never infer the client from the provider or prompt.
ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS harness_id VARCHAR;
ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS harness_signature VARCHAR;
ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS harness_tool_count BIGINT;
