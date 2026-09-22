import assert from "node:assert/strict";
import test from "node:test";
import { accountPlanName, grokQuotaState, grokRefreshFeedback } from "../src/console/grok-account-snapshot.ts";

const account = (usage, extra = {}) => ({
  upstream_provider: "grok",
  upstream_snapshot: {
    identity: { subscription_tier: "SuperGrokPro" },
    plan: { name: "SuperGrok Heavy" },
    usage,
  },
  ...extra,
});

test("public plan name takes precedence and raw Grok enums never label Heavy as Pro", () => {
  assert.equal(accountPlanName(account({})), "SuperGrok Heavy");
  assert.equal(accountPlanName(account({}, { upstream_snapshot: { plan: { name: "SuperGrokPro" } } })), "SuperGrok Heavy");
  assert.equal(accountPlanName(account({}, { upstream_snapshot: { identity: { subscription_tier: "SuperGrokPro" } } })), "SuperGrok Heavy");
  assert.equal(accountPlanName(account({}, { upstream_snapshot: { plan: { name: "A new upstream plan" } } })), "A new upstream plan");
  assert.equal(accountPlanName(account({}, { upstream_snapshot: { plan: { name: "__proto__" } } })), "__proto__");
  assert.equal(accountPlanName(account({}, { upstream_provider: "cursor", upstream_snapshot: { plan: { name: "Pro" } } })), "Pro");
  // Must stay aligned with grok_public_plan_name in llm-access-cursor-protocol.
  for (const [tier, label] of [["GrokPro", "SuperGrok"], ["SuperGrokLite", "SuperGrok Lite"], ["SuperGrokPlus", "SuperGrok Plus"], ["XPremiumPlus", "X Premium+"], ["XPremium", "X Premium"], ["XBasic", "X Basic"]]) {
    assert.equal(accountPlanName(account({}, { upstream_snapshot: { plan: { name: tier } } })), label);
  }
});

test("a weekly window without creditUsagePercent is proto3 zero used, not unknown", () => {
  const current = account({
    credit_usage_percent: null,
    period_type: "USAGE_PERIOD_TYPE_WEEKLY",
    on_demand_cap_cents: 0,
    on_demand_used_cents: 0,
    prepaid_balance_cents: 0,
    period_start: "2026-09-13T17:33:23Z",
    period_end: "2026-09-20T17:33:23Z",
  });
  const state = grokQuotaState(current, Date.parse("2026-09-15T00:00:00Z"));
  assert.equal(state.kind, "reported");
  assert.equal(state.remainingPercent, 100);
  assert.equal(state.remainingLabel, "周限额剩余");
  assert.equal(state.nextResetMs, Date.parse("2026-09-20T17:33:23Z"));
  assert.equal(accountPlanName(current), "SuperGrok Heavy");
});

test("explicit zero usage and exhaustion remain distinct from missing or invalid numbers", () => {
  for (const value of [undefined, null, "0", -1, NaN, Infinity]) {
    assert.equal(grokQuotaState(account({ credit_usage_percent: value })).remainingPercent, null);
  }
  assert.equal(grokQuotaState(account({ credit_usage_percent: 0 })).remainingPercent, 100);
  assert.equal(grokQuotaState(account({ credit_usage_percent: 96 })).remainingPercent, 4);
  assert.equal(grokQuotaState(account({ credit_usage_percent: 100 })).remainingPercent, 0);
  assert.equal(grokQuotaState(account({ credit_usage_percent: 120 })).remainingPercent, 0);
});

test("a failed refresh keeps the previous value visibly separate from current quota", () => {
  const state = grokQuotaState(account({ credit_usage_percent: 96 }, { upstream_snapshot_error: "upstream HTTP 503" }));
  assert.equal(state.kind, "refresh_failed");
  assert.equal(state.remainingPercent, 4);
  assert.match(state.description, /上次/);
  assert.equal(state.tone, "warning");
});

test("first refresh, failed billing and successful but omitted usage have distinct states", () => {
  assert.equal(grokQuotaState({ upstream_provider: "grok" }).kind, "not_refreshed");
  assert.equal(grokQuotaState({ upstream_snapshot_error: "timeout" }).kind, "refresh_failed");
  assert.equal(grokQuotaState(account(null)).kind, "billing_failed");
  assert.equal(grokQuotaState(account({})).kind, "not_reported");
});

test("expired billing periods cannot be presented as current remaining quota", () => {
  const current = account({ credit_usage_percent: 25, period_end: "2026-09-20T17:33:23Z" });
  assert.equal(grokQuotaState(current, Date.parse("2026-09-20T17:33:22Z")).kind, "reported");
  const expired = grokQuotaState(current, Date.parse("2026-09-20T17:33:23Z"));
  assert.equal(expired.kind, "expired");
  assert.equal(expired.remainingPercent, 75);
});

test("refresh feedback does not claim complete quota success for missing data or partial errors", (context) => {
  context.mock.timers.enable({ apis: ["Date"], now: Date.parse("2026-09-19T00:00:00Z") });
  assert.equal(grokRefreshFeedback(account({})).tone, "info");
  assert.match(grokRefreshFeedback(account({})).message, /未知/);
  assert.equal(grokRefreshFeedback(account({ credit_usage_percent: 0 })).tone, "success");
  assert.equal(grokRefreshFeedback(account({
    period_type: "USAGE_PERIOD_TYPE_WEEKLY",
    period_end: "2026-09-20T17:33:23Z",
  })).tone, "success");
  const partial = account({}, { upstream_snapshot: { usage: { credit_usage_percent: 15 }, warnings: ["Grok settings failed"] } });
  assert.equal(grokRefreshFeedback(partial).tone, "warning");
  assert.equal(grokRefreshFeedback(account(null)).tone, "warning");
});
