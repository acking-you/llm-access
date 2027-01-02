import assert from "node:assert/strict";
import test from "node:test";
import { liveRows, sessionPriority } from "../src/console/live-usage.ts";

test("new live rows share Usage with durable rows and never override a durable receipt", () => {
  const indexed = [{ id: "old", created_at: 5 }, { id: "saved", created_at: 11, output_tokens: 82 }];
  const recent = [
    { id: "saved", created_at: 11, live_state: "completed", live_snapshot: true },
    { id: "new", created_at: 13, live_state: "running", live_snapshot: true },
    { id: "losing", created_at: 15, live_state: "unknown", live_snapshot: true },
    { id: "fake", created_at: 20, live_state: "running" },
    { id: "new", created_at: 13, live_state: "completed", live_snapshot: true, output_tokens: 4 },
  ];
  assert.deepEqual(liveRows(indexed, recent), [recent.at(-1), indexed[1], indexed[0]]);
  assert.equal(indexed.length, 2);
  assert.equal(liveRows(indexed, [recent[1]])[0].live_state, "running");
});

test("session priority shows the previous destination, return to primary and final node", () => {
  const source = "llm-usage-2bc857c4-4ce8-45fa-8a15-a591bdf11a34";
  const info = sessionPriority({ node: "grok", reason: "last_success", priority: true, age_ms: 1_500,
    status_code: 429, source_usage_id: source, resumed_chain: true, excluded: true, completed_node: "sol" });
  assert.equal(info.source, source);
  assert.equal(info.status, 429);
  assert.equal(info.label, "优先 Grok Build");
  assert.equal(info.completed, "Sol");
  assert.ok(info.excluded && info.resumed);
  const compacted = sessionPriority({ node: "liftgate", reason: "verified_compacted_batch", priority: true });
  assert.match(compacted.reason, /压缩/);
  assert.equal(compacted.label, "优先 Liftgate");
  assert.equal(compacted.resumed, false);
  const invalid = sessionPriority({ reason: "unverified_return", node: "unknown", source_usage_id: "https://example.org",
    priority: true, status_code: 0, resumed_chain: true });
  assert.equal(invalid.source, "");
  assert.equal(invalid.status, undefined);
  assert.ok(!invalid.resumed && !invalid.promoted);
  assert.equal(sessionPriority({ reason: "arbitrary input" }), null);
  assert.equal(sessionPriority(undefined), null);
});
