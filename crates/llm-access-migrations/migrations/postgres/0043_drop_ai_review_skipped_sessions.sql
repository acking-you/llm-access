-- Drop the always-zero `skipped_sessions` run counter.
--
-- The AI review worker never incremented this column: skip accounting lives in
-- the per-run ScanStats payload on the `run_started` event (skipped_kept /
-- backoff / exhausted / duplicate / vanished), so the run-level column only ever
-- serialized 0 and was dropped to avoid misleading operators.

ALTER TABLE llm_moderation_ai_review_runs
    DROP COLUMN IF EXISTS skipped_sessions;
