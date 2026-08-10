ALTER TABLE IF EXISTS llm_key_route_config
    DROP CONSTRAINT IF EXISTS ck_llm_key_route_config_anthropic_pool_mode;

ALTER TABLE IF EXISTS llm_key_route_config
    ADD CONSTRAINT ck_llm_key_route_config_anthropic_pool_mode
    CHECK (
        kiro_anthropic_upstream_pool_mode IN (
            'disabled',
            'preferred_before_kiro',
            'kiro_before_anthropic',
            'only'
        )
    );
