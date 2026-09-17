ALTER TABLE llm_key_route_config ADD COLUMN IF NOT EXISTS reasoning_effort TEXT NOT NULL DEFAULT 'medium' CHECK (reasoning_effort IN ('low', 'medium', 'high', 'xhigh', 'max'));
