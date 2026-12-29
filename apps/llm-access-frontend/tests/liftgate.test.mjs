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

test("Usage distinguishes an admitted busy instance from missing tool context and a quota skip", () => {
  const admission = { allowed: true };
  const event = { liftgate: { provider: "liftgate-claude-code", approved: true, reason: "handoff_approved" },
    liftgate_admission: admission };
  const busy = liftgateDecision({ ...event, liftgate_failure: { reason: "instance_busy", retryable: false } });
  assert.ok(busy.allowed && busy.failed && !busy.limited);
  assert.match(busy.label, /实例忙/);
  assert.match(busy.detail, /转发前内容审核通过.*本节点不再重试/);
  const missing = liftgateDecision({ ...event, liftgate_failure: { reason: "tool_turn_missing", retryable: false } });
  assert.match(missing.label, /未匹配活动会话/);
  const old = "upstream failed the turn (upstream_unavailable): Claude Code is busy. Finish an active turn before starting another session.";
  assert.equal(liftgateDecision(event, old).label, busy.label);
  assert.doesNotMatch(liftgateDecision(event, old).detail, /不再重试/);
  assert.equal(liftgateDecision(event, "unrelated busy error").failed, false);
  assert.equal(liftgateDecision({ ...event, liftgate_admission: { allowed: false } }, old).failed, false);
});
