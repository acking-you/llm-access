-- Antigravity shares policy storage but owns its key/group/usage namespace.
ALTER TABLE llm_keys DROP CONSTRAINT llm_keys_provider_type_check;
ALTER TABLE llm_keys ADD CONSTRAINT llm_keys_provider_type_check CHECK (provider_type IN ('codex', 'kiro', 'cursor', 'antigravity'));

ALTER TABLE llm_account_groups DROP CONSTRAINT llm_account_groups_provider_type_check;
ALTER TABLE llm_account_groups ADD CONSTRAINT llm_account_groups_provider_type_check CHECK (provider_type IN ('codex', 'kiro', 'cursor', 'antigravity'));

ALTER TABLE llm_proxy_bindings DROP CONSTRAINT llm_proxy_bindings_provider_type_check;
ALTER TABLE llm_proxy_bindings ADD CONSTRAINT llm_proxy_bindings_provider_type_check CHECK (provider_type IN ('codex', 'kiro', 'cursor', 'antigravity'));

ALTER TABLE llm_proxy_config_endpoint_checks DROP CONSTRAINT llm_proxy_config_endpoint_checks_provider_type_check;
ALTER TABLE llm_proxy_config_endpoint_checks ADD CONSTRAINT llm_proxy_config_endpoint_checks_provider_type_check CHECK (provider_type IN ('codex', 'kiro', 'cursor', 'antigravity'));

ALTER TABLE llm_account_model_usage_rollups DROP CONSTRAINT llm_account_model_usage_rollups_provider_type_check;
ALTER TABLE llm_account_model_usage_rollups ADD CONSTRAINT llm_account_model_usage_rollups_provider_type_check CHECK (provider_type IN ('codex', 'kiro', 'cursor', 'antigravity'));

ALTER TABLE llm_model_token_prices DROP CONSTRAINT llm_model_token_prices_provider_type_check;
ALTER TABLE llm_model_token_prices ADD CONSTRAINT llm_model_token_prices_provider_type_check CHECK (provider_type IN ('codex', 'kiro', 'cursor', 'antigravity'));

-- Preserve the inherited proxy when separating the namespaces.
INSERT INTO llm_proxy_bindings (provider_type, proxy_config_id, updated_at_ms)
SELECT 'antigravity', proxy_config_id, updated_at_ms FROM llm_proxy_bindings
WHERE provider_type = 'cursor'
ON CONFLICT (provider_type) DO NOTHING;

-- Only explicit, exclusively Antigravity account sets change ownership.
-- Mixed or unbound Cursor groups/keys remain in the Cursor namespace.
UPDATE llm_account_groups g SET provider_type = 'antigravity'
WHERE g.provider_type = 'cursor' AND jsonb_array_length(g.account_names_json) > 0
AND NOT EXISTS (
    SELECT 1 FROM jsonb_array_elements_text(g.account_names_json) n(name)
    WHERE NOT EXISTS (SELECT 1 FROM llm_managed_accounts a
        WHERE a.account_id = n.name AND a.upstream_provider = 'antigravity')
);
WITH candidates AS (
    SELECT k.key_id,
        CASE
            WHEN g.provider_type = 'antigravity' THEN g.account_names_json
            WHEN r.account_group_id IS NOT NULL THEN NULL
            WHEN r.route_strategy = 'fixed' AND r.fixed_account_name IS NOT NULL
                THEN jsonb_build_array(r.fixed_account_name)
            WHEN COALESCE(r.route_strategy, 'auto') = 'auto' THEN r.auto_account_names_json
        END AS names
    FROM llm_keys k JOIN llm_key_route_config r USING (key_id)
    LEFT JOIN llm_account_groups g ON g.group_id = r.account_group_id
    WHERE k.provider_type = 'cursor'
)
UPDATE llm_keys k SET provider_type = 'antigravity'
FROM candidates c WHERE k.key_id = c.key_id AND jsonb_array_length(c.names) > 0
AND NOT EXISTS (
    SELECT 1 FROM jsonb_array_elements_text(c.names) n(name)
    WHERE NOT EXISTS (SELECT 1 FROM llm_managed_accounts a
        WHERE a.account_id = n.name AND a.upstream_provider = 'antigravity')
);

-- Keep the durable account total under the account's new provider identity.
-- Raw usage records retain the provider identity valid when they were emitted.
UPDATE llm_account_model_usage_rollups r SET provider_type = 'antigravity'
WHERE r.provider_type = 'cursor' AND EXISTS (
    SELECT 1 FROM llm_managed_accounts a
    WHERE a.account_id = r.account_name AND a.upstream_provider = 'antigravity'
);
