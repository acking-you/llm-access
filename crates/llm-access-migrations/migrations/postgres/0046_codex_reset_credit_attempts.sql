CREATE TABLE IF NOT EXISTS llm_codex_reset_credit_attempts (
    idempotency_key TEXT PRIMARY KEY
        CHECK (octet_length(btrim(idempotency_key)) BETWEEN 1 AND 128),
    account_name TEXT NOT NULL
        CHECK (octet_length(btrim(account_name)) BETWEEN 1 AND 256),
    account_id TEXT
        CHECK (account_id IS NULL OR octet_length(btrim(account_id)) BETWEEN 1 AND 256),
    credit_id TEXT
        CHECK (credit_id IS NULL OR octet_length(btrim(credit_id)) BETWEEN 1 AND 256),
    state TEXT NOT NULL
        CHECK (state IN ('processing', 'completed', 'retryable', 'failed')),
    claim_token TEXT NOT NULL
        CHECK (octet_length(btrim(claim_token)) BETWEEN 1 AND 128),
    lease_expires_at_ms BIGINT NOT NULL CHECK (lease_expires_at_ms >= 0),
    upstream_attempt_count BIGINT NOT NULL CHECK (upstream_attempt_count > 0),
    actor_fingerprint TEXT NOT NULL
        CHECK (octet_length(btrim(actor_fingerprint)) BETWEEN 1 AND 256),
    client_ip TEXT
        CHECK (client_ip IS NULL OR octet_length(btrim(client_ip)) BETWEEN 1 AND 64),
    request_id TEXT
        CHECK (request_id IS NULL OR octet_length(btrim(request_id)) BETWEEN 1 AND 256),
    trace_id TEXT
        CHECK (trace_id IS NULL OR octet_length(btrim(trace_id)) BETWEEN 1 AND 256),
    upstream_request_id TEXT
        CHECK (
            upstream_request_id IS NULL
            OR octet_length(btrim(upstream_request_id)) BETWEEN 1 AND 256
        ),
    result_code TEXT
        CHECK (result_code IS NULL OR octet_length(btrim(result_code)) BETWEEN 1 AND 128),
    windows_reset BIGINT CHECK (windows_reset IS NULL OR windows_reset >= 0),
    sanitized_error TEXT
        CHECK (sanitized_error IS NULL OR octet_length(sanitized_error) <= 2048),
    started_at_ms BIGINT NOT NULL CHECK (started_at_ms >= 0),
    updated_at_ms BIGINT NOT NULL CHECK (updated_at_ms >= started_at_ms),
    finished_at_ms BIGINT CHECK (
        finished_at_ms IS NULL OR finished_at_ms >= started_at_ms
    ),
    CHECK (
        (state = 'processing' AND finished_at_ms IS NULL)
        OR (state IN ('completed', 'retryable', 'failed') AND finished_at_ms IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS idx_llm_codex_reset_credit_attempts_active_lease
    ON llm_codex_reset_credit_attempts (lease_expires_at_ms)
    WHERE state = 'processing';

CREATE INDEX IF NOT EXISTS idx_llm_codex_reset_credit_attempts_started
    ON llm_codex_reset_credit_attempts (started_at_ms DESC);
