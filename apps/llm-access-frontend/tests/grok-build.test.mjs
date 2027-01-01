import assert from "node:assert/strict";
import test from "node:test";
import {
  activityPath, allowance, inventoryChanged, inventoryPath, nextCheck, operation, percentText, positive, remaining, stamp, verified,
} from "../src/console/grok-build.ts";

const start = "2026-12-27T17:33:23.896707+00:00";
const end = "2027-01-03T17:33:23.896707+00:00";
const now = Date.parse("2027-01-01T18:00:00Z");
const weekly = { period: "USAGE_PERIOD_TYPE_WEEKLY", used_percent: 100, start, end, prepaid_cents: 900 };
const account = { name: "g1", updated_at: 41, status: "active", has_login: true, automatic: true, rpm_limit: 20, observed_at: now };
const schedule = { next_inventory_ms: now + 1800_000, next_policy_ms: now + 60_000, policy_running: false };
const activity = { generation: 1, accounts: [{ name: "g1", limit: 20, enabled: true }], schedule };
const inventory = { accounts: [account], logins: [] };

test("Grok Build keeps weekly, legacy monthly and missing billing separate", () => {
  const sample = allowance(weekly, now);
  assert.equal(sample.label, "周额度");
  assert.equal(sample.exhausted, true);
  assert.equal(sample.percent, 100);
  assert.equal(stamp(sample.end), "2027-01-04 01:33:23");
  assert.equal(stamp(sample.end, true), "01-04 01:33");
  assert.equal(allowance({ ...weekly, used_percent: 0 }, now).percent, 0);
  assert.equal(allowance({ ...weekly, used_percent: 110 }, now).percent, 110);
  assert.equal(allowance({ ...weekly, period: null, included_limit_cents: 1000 }, now).label, "月额度");
  assert.equal(allowance({ period: "USAGE_PERIOD_TYPE_MONTHLY", used_percent: 11.5 }, now).label, "月额度");
  assert.equal(allowance(null, now).percent, null);
  assert.equal(allowance({ prepaid_cents: 523 }, now).label, "周期额度");
  assert.equal(allowance({ ...weekly, end: "2027-01-02T12:00:00" }, now).end, null);
  assert.equal(allowance({ ...weekly, used_percent: NaN }, now).percent, null);
  assert.equal(allowance({ ...weekly, end: "unknown" }, now).reset, "未提供重置时间");
  assert.equal(allowance(weekly, sample.end).exhausted, false);
  assert.equal(allowance(weekly, sample.end).historical, true);
  assert.equal(allowance({ ...weekly, start: end, end: start }, now).reset, "周期异常");
  assert.equal(percentText(99.999), ">99.99%");
  assert.equal(percentText(0.001), "<0.01%");
  assert.equal(remaining(500), "1 秒");
  assert.equal(remaining(91_000), "1 分 31 秒");
});

test("Grok next check follows server loops and reloads inventory on their completion, not every meter sample", () => {
  assert.equal(nextCheck(account, schedule), "01-02 02:01:00");
  assert.equal(nextCheck({ ...account, automatic: false }, schedule), "01-02 02:30:00");
  assert.equal(nextCheck(account, { ...schedule, next_policy_ms: null }), "01-02 02:30:00");
  assert.equal(nextCheck(account, { ...schedule, policy_running: true, next_policy_ms: null }), "同步中");
  assert.equal(nextCheck({ ...account, status: "disabled" }, schedule), "已暂停");
  assert.equal(nextCheck(account, undefined), "时间未知");
  assert.equal(inventoryChanged(activity, { ...activity, generated_at: now }, [account]), false);
  const updated = { ...activity, schedule: { ...schedule, next_policy_ms: now + 120_000 } };
  assert.equal(inventoryChanged(activity, updated, [account]), true);
  assert.equal(inventoryChanged(activity, updated, [{ ...account, automatic: false }]), false);
  assert.equal(inventoryChanged(activity, { ...activity, generation: 2 }, []), true);
});

test("Grok writes require observed version, safe integers and independent dispatch read-back", () => {
  for (const bad of ["", "0", "0.5", "-2", "4e1", "42 ", "9007199254740992"]) assert.equal(positive(bad), null);
  assert.equal(positive("1025", 1024), null);
  assert.equal(positive("1"), 1);
  assert.equal(activityPath, "/admin/cursor-gateway/grok/activity");
  const rate = { kind: "rpm", account, rpm: 8 };
  const call = operation(rate);
  assert.equal(call.path, inventoryPath + "/g1");
  assert.equal(call.init.method, "PATCH");
  assert.deepEqual(JSON.parse(call.init.body), { expected_updated_at: 41, rpm_limit: 8 });
  const changed = { ...inventory, accounts: [{ ...account, rpm_limit: 8 }] };
  assert.equal(verified(rate, changed, activity), false);
  assert.equal(verified(rate, changed, { ...activity, accounts: [{ name: "g1", limit: 8 }] }), true);
  const status = { kind: "status", account, status: "disabled" };
  assert.deepEqual(JSON.parse(operation(status).init.body), { expected_updated_at: 41, status: "disabled" });
  assert.equal(verified(status, inventory, activity), false);
  const paused = { accounts: [{ ...account, status: "disabled" }] };
  assert.equal(verified(status, paused, activity), false);
  assert.equal(verified(status, paused, { accounts: [{ name: "g1", enabled: false }] }), true);
  const sync = { kind: "sync", account };
  assert.deepEqual(operation(sync), { path: inventoryPath + "/g1/sync", init: { method: "POST" } });
  assert.equal(verified(sync, { accounts: [{ ...account, sync_failed: true }] }, activity), false);
});

test("Grok creates only from the selected stored OAuth and confirms the exact binding", () => {
  const settings = { name: "g1", label: null, request_rpm_limit: 20, request_max_concurrency: null };
  const change = { kind: "bind", login: { id: "a", email: "user@example.test" }, settings };
  const call = operation(change);
  assert.equal(call.path, "/admin/cursor-gateway/grok/logins/a/bind");
  assert.deepEqual(JSON.parse(call.init.body), settings);
  const data = { accounts: [{ ...account, max_concurrency: null }], logins: [{ id: "b", account: "g1" }] };
  assert.equal(verified(change, data, activity), false);
  data.logins[0].id = "a";
  assert.equal(verified(change, data, activity), true);
});
