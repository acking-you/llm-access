ALTER TABLE llm_runtime_config
    ADD COLUMN IF NOT EXISTS dispatch_cache_max_bytes BIGINT NOT NULL DEFAULT 67108864 CHECK (
        dispatch_cache_max_bytes BETWEEN 8388608 AND 1073741824
    );
