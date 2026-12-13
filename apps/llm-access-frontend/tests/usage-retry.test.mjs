import assert from "node:assert/strict";
import test from "node:test";
import { kiroRetrySummary } from "../src/console/usage-retry.ts";

function row(overrides = {}) {
  return {
    provider_type: "kiro",
    same_account_retry_count: 0,
    same_account_retry_delay_ms: 0,
    ...overrides,
  };
}

test("aggregates retry evidence and preserves suspended-account scope", () => {
  const summary = kiroRetrySummary([
    row({
      account_name: "kiro-a",
      same_account_retry_count: 2,
      same_account_retry_delay_ms: 1500,
      routing_diagnostics_json: JSON.stringify({
        kiro_runtime_response: {
          errors: [
            { retried: true, retryable: true, retry_after_milliseconds: 4000 },
            { retried: false, retryable: false },
          ],
        },
      }),
    }),
    row({
      account_name: "kiro-a",
      status_code: 403,
      error_message: "Your User ID is temporarily suspended",
      routing_diagnostics_json: JSON.stringify({ kiro_timeouts: { events: [{ retry_action: "route_failure" }] } }),
    }),
    row({ provider_type: "cursor", status_code: 403, error_message: "temporarily suspended" }),
  ]);

  assert.deepEqual(summary, {
    requests: 2,
    retryRequests: 2,
    sameAccountRetries: 2,
    sameAccountDelayMs: 1500,
    upstreamErrors: 2,
    retriedErrors: 1,
    terminalErrors: 1,
    timeoutEvents: 1,
    stallWarnings: 0,
    maxRetryAfterMs: 4000,
    suspended403: 1,
    suspendedAccounts: 1,
  });
});

test("malformed diagnostics do not create Kiro metrics", () => {
  assert.deepEqual(kiroRetrySummary([
    { provider_type: "cursor", routing_diagnostics_json: "{" },
    { routing_diagnostics_json: "[]" },
  ]), {
    requests: 0,
    retryRequests: 0,
    sameAccountRetries: 0,
    sameAccountDelayMs: 0,
    upstreamErrors: 0,
    retriedErrors: 0,
    terminalErrors: 0,
    timeoutEvents: 0,
    stallWarnings: 0,
    maxRetryAfterMs: 0,
    suspended403: 0,
    suspendedAccounts: 0,
  });
});


test("a recovered stall is neither a timeout nor a retry", () => {
  const summary = kiroRetrySummary([row({
    status_code: 200,
    routing_diagnostics_json: JSON.stringify({
      kiro_timeouts: { events: [
        { reason: "stream_stalled", phase: "response_stream_warning", retry_action: "waiting" },
      ] },
    }),
  })]);
  assert.equal(summary.stallWarnings, 1);
  assert.equal(summary.timeoutEvents, 0);
  assert.equal(summary.retryRequests, 0);
});
