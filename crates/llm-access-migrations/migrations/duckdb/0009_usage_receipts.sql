-- A receipt is queryable by its own ID but never a second client request.
CREATE TABLE IF NOT EXISTS usage_receipts (
    event_id VARCHAR PRIMARY KEY,
    request_id VARCHAR NOT NULL,
    created_at_ms BIGINT NOT NULL,
    payload_gzip BLOB NOT NULL,
    CHECK (event_id <> request_id)
);
