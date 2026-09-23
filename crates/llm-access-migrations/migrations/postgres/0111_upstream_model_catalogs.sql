-- Operator-synced upstream model catalogs, one row per provider. The catalog
-- is kept as the provider-native JSON text so it round-trips unchanged into
-- the service's model registries at startup.
CREATE TABLE IF NOT EXISTS llm_upstream_model_catalogs (
    provider_type TEXT PRIMARY KEY CHECK (provider_type IN ('codex', 'kiro')),
    catalog_json TEXT NOT NULL,
    etag TEXT,
    account_name TEXT NOT NULL,
    client_version TEXT,
    synced_at_ms BIGINT NOT NULL CHECK (synced_at_ms >= 0)
);
