ALTER TABLE llm_runtime_config
    ADD COLUMN global_request_rpm_limit BIGINT NOT NULL DEFAULT 240
    CHECK (global_request_rpm_limit BETWEEN 1 AND 1000000);
