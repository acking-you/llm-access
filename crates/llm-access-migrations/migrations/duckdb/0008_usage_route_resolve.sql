ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS route_resolve_ms INTEGER;
ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS route_snapshot_ms INTEGER;
ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS route_account_views_ms INTEGER;
ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS rpm_normalize_ms INTEGER;
