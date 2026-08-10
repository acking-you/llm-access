ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS upstream_request_method VARCHAR;
ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS upstream_request_url VARCHAR;
ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS upstream_request_headers_json VARCHAR;
