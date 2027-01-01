import assert from "node:assert/strict";
import test from "node:test";
import { denialMetrics, denialRoute } from "../src/console/usage-review.ts";

const reused = {
  review_fallback: { trigger: "content_review", reason: "legacy_grok", allowed: true,
    source: "existing_review", eligible_nodes: ["grok-4.7"], requires_approval: ["kiro", "liftgate"] },
  content_screening: { state: "existing_ban", review_confirmed: true, identity_scope: "content", review_id: "synthetic" },
};
const sent = { ...reused, review_dispatch: { started: true, receiver: "grok_build", model: "grok-4.7", count: 2 } };

test("confirmed denial and a successful relay coexist on one request", () => {
  const result = denialRoute({ status_code: 200 }, sent);
  assert.equal(result.success, true);
  assert.equal(result.reused, true);
  assert.equal(result.count, 2);
  assert.equal(result.reviewId, "synthetic");
  assert.equal(result.receiver, "Grok Build");
  assert.match(result.scoped, /报文/);
  for (const row of [{ status_code: 429 }, { status_code: 200, stream_completed_cleanly: false },
    { status_code: 200, downstream_disconnect: true }, { status_code: 200, error_class: "protocol_error" }]) {
    const failed = denialRoute(row, sent);
    assert.ok(failed.sent && !failed.success && !failed.limited);
  }
});

test("a preflight or a provider choice cannot stand in for a send", () => {
  const skipped = denialRoute({ status_code: 402, error_class: "grok_balance_skipped" },
    { ...reused, moderation_fallback: { attempted: true } });
  assert.ok(skipped.limited && !skipped.sent);
  assert.equal(skipped.receiver, "");
  assert.match(skipped.reason, /额度/);
  const unconfirmed = denialRoute({ status_code: 403, session_blocked: true },
    { review_fallback: { trigger: "content_review", source: "unconfirmed_ban", reason: "unconfirmed_ban", allowed: false } });
  assert.match(unconfirmed.reason, /人工封禁/);
  assert.equal(unconfirmed.known, true);
  assert.equal(denialRoute({ status_code: 403, session_blocked: true }, {}).known, false);
  const legacy = denialRoute({ status_code: 403 }, { review_fallback: {
    trigger: "content_review", allowed: false, reason: "key_disabled" } });
  assert.match(legacy.reason, /Key/);
  assert.equal(legacy.sent, false);
  assert.equal(legacy.known, true);
  assert.equal(denialRoute({ status_code: 200 }, { review_fallback: {
    trigger: "content_review", allowed: true, reason: "legacy_content_chain" } }).known, false);
});

test("guard, reviewer, unrelated 403s and ordinary fallback stay out of denial counts", () => {
  for (const diagnostics of [{}, { review_fallback: { trigger: "thinking_guard" } },
    { moderation_fallback: { attempted: true } }, { special_request_type: "content_review", content_review: { review_action: "block" } },
    { content_review: { review_action: "allow" } }]) {
    assert.equal(denialRoute({ status_code: 403 }, diagnostics), null);
  }
  assert.equal(denialMetrics({ total: 8 }), null);
  assert.equal(denialMetrics({ total: 8, review_routes: { dispatched: 6 } }), null);
  assert.deepEqual(denialMetrics({ total: 10, events: [], review_routes: {
    dispatched: 6, succeeded: 4, grok_build: 6, limited: 2, stopped: 3, reused: 8, unverified: 1,
  } }), { total: 10, dispatched: 6, succeeded: 4, failed: 2, grok: 6, limited: 2, stopped: 3, reused: 8, unverified: 1 });
});
