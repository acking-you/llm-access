import assert from "node:assert/strict";
import test from "node:test";
import { liftgateDecision, withLiftgate } from "../src/console/liftgate.ts";

test("preview inserts one guarded handoff only for a Grok target", () => {
  const steps = ["native", "cursor:grok-4.7", "grok-4.6"];
  assert.deepEqual(withLiftgate(steps, true), ["native", "Liftgate（审核通过）", "cursor:grok-4.7", "grok-4.6"]);
  assert.deepEqual(withLiftgate(steps, false), steps);
  assert.deepEqual(withLiftgate(["other-grok", "not-grok-5"], true), ["other-grok", "not-grok-5"]);
  assert.deepEqual(withLiftgate(["grok-4.7"], true, "claude-opus-5-6"), ["Liftgate（审核通过） claude-opus-5-6", "grok-4.7"]);
});

test("an exhausted window separates the initial refusal from unattempted requests", () => {
  const quota = { reason: "liftgate_quota_window", reset_ms: Date.UTC(2026, 1, 17, 1, 30) };
  const issued = { provider: "liftgate-claude-code", approved: true, reason: "keyword_clear" };
  const denied = liftgateDecision({ liftgate: issued, liftgate_admission: { allowed: true }, liftgate_quota: quota });
  assert.match(denied.label, /订阅额度已耗尽/);
  assert.equal(denied.failed, true);
  assert.equal(denied.limited, false);
  const actual = liftgateDecision({ liftgate: { ...issued, approved: false, reason: quota.reason, quota }, moderation_fallback: { target_provider: "cursor" } });
  assert.equal(actual.limited, false);
  const skipped = liftgateDecision({ liftgate: { ...issued, approved: false, reason: quota.reason, quota } });
  assert.equal(skipped.allowed, false);
  assert.equal(skipped.failed, false);
  assert.match(skipped.detail, /订阅额度已耗尽.*未向该节点发送.*预计恢复/);
  const priority = { priority: true, reason: "verified_tool_batch", session_ref: "1".repeat(24), source_usage_id: "llm-usage-5b7ac3f7-a6e4-4366-86d3-000000000008", age_ms: 3412 };
  const linked = () => liftgateDecision({ liftgate: issued, liftgate_admission: { allowed: true }, liftgate_affinity: priority });
  assert.equal(linked().priority.age, 3412);
  priority.source_usage_id = "unverified";
  assert.equal(linked().priority, null);
});

test("blocked handoffs retain rationale, audit link and planned model separately from Grok", () => {
  const report = { provider: "liftgate-claude-code", approved: false, reason: "review_blocked",
    requested_model: "fable", model: "claude-opus-5-6", mapping: { family: "fable", override: false },
    review: { review_model: "reviewer", review_usage_event_id: "review-1", review_policy: "liftgate_content_v1",
      review_rationale: "example explanation" } };
  const decision = liftgateDecision({ liftgate: report });
  assert.equal(decision.reviewUsageId, "review-1");
  assert.equal(decision.rationale, "example explanation");
  assert.equal(decision.allowed, false);
  assert.equal(decision.original, "fable");
  assert.equal(decision.mapped, "claude-opus-5-6");
  assert.match(decision.detail, /仅内容审核/);
  assert.doesNotMatch(liftgateDecision({ liftgate: { ...report, review: {} } }).detail, /仅内容审核/);
});

test("Usage separates review, admission and downstream attempts", () => {
  const report = { provider: "liftgate-claude-code", rpm: 20, approved: true, reason: "entry_approved", model: "claude-sonnet-5-6" };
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

test("Usage distinguishes a checked keyword miss, a real model review and a missing snapshot", () => {
  const review = { review_policy: "liftgate_keywords_v2", keyword_checked: true, keyword_scan_ms: 5,
    tool_scan_ms: 1, matched: false, review_attempted: false, keyword_action: "allow" };
  const report = { provider: "liftgate-claude-code", approved: true, reason: "keyword_clear", review };
  const shown = () => liftgateDecision({ liftgate: report, liftgate_admission: { allowed: true } });
  assert.equal(shown().label, "Liftgate · 规则通过");
  assert.match(shown().detail, /规则扫描 6 ms · 模型复核 0 次/);
  assert.equal(shown().reviewUsageId, "");
  report.reason = "handoff_approved";
  report.review = { ...review, matched: true, match_scope: "tool_call", review_attempted: true,
    review_usage_event_id: "review-1", review_latency_ms: 620, review_model: "reviewer" };
  assert.equal(shown().label, "Liftgate · 复核通过");
  assert.match(shown().detail, /工具参数命中关键词 · 模型复核 620 ms/);
  assert.equal(shown().reviewUsageId, "review-1");
  report.reason = "handoff_reused";
  report.review = { ...review, matched: true, review_completed: true, review_reused: true, review_outcome: "allow",
    review_usage_event_id: "review-1", review_model: "reviewer", upstream_allowed: true, prior_messages: 322,
    prior_tool_calls: 122, new_tool_calls: 1, review_age_ms: 12_300 };
  assert.equal(shown().label, "Liftgate · 沿用审核");
  assert.equal(shown().reviewUsageId, "review-1");
  assert.match(shown().detail, /历史 322 条 · 工具调用 122 次 · 新增 1 次工具调用未命中 · 本轮模型复核 0 次/);
  assert.doesNotMatch(shown().detail, /入口命中|工具参数命中|模型复核 [0-9,]+ ms/);
  assert.equal(liftgateDecision({ liftgate: report, liftgate_admission: { allowed: false, reason: "liftgate_rpm_exceeded" } }).allowed, false);
  const skipped = liftgateDecision({ liftgate: { ...report, approved: false, review: null, reason: "keyword_snapshot_stale" } });
  assert.equal(skipped.allowed, false);
  assert.match(skipped.detail, /词库刷新失败/);
});
