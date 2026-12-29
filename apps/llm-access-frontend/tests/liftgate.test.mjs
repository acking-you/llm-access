import assert from "node:assert/strict";
import test from "node:test";
import { liftgateDecision, withLiftgate } from "../src/console/liftgate.ts";

test("preview inserts one guarded handoff only for a Grok target", () => {
  const steps = ["native", "cursor:grok-4.7", "grok-4.6"];
  assert.deepEqual(withLiftgate(steps, true), ["native", "Liftgate（审核通过）", "cursor:grok-4.7", "grok-4.6"]);
  assert.deepEqual(withLiftgate(steps, false), steps);
  assert.deepEqual(withLiftgate(["other-grok", "not-grok-5"], true), ["other-grok", "not-grok-5"]);
});

test("Usage separates review, admission and downstream attempts", () => {
  const report = { provider: "liftgate-claude-code", rpm: 20, approved: true, reason: "entry_approved", model: "claude-sonnet-5-5" };
  assert.equal(liftgateDecision({}), null);
  assert.equal(liftgateDecision({ liftgate: report }), null);
  const accepted = liftgateDecision({ liftgate: report, liftgate_admission: { allowed: true } });
  assert.ok(accepted.allowed);
  assert.match(accepted.detail, /入口内容审核通过/);
  const denied = liftgateDecision({ liftgate: report,
    liftgate_admission: { allowed: false, reason: "liftgate_rpm_exceeded", retry_after_ms: 1245 } });
  assert.ok(denied.limited && !denied.allowed);
  assert.match(denied.detail, /2 秒后恢复/);
  const blocked = liftgateDecision({ liftgate: { ...report, approved: false, reason: "review_blocked" } });
  assert.equal(blocked.allowed, false);
  assert.match(blocked.detail, /内容审核拒绝/);
});
