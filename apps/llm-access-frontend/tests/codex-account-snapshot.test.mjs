import assert from "node:assert/strict";
import test from "node:test";
import { quotaResetTime, quotaWindowLabel, snapshotTime } from "../src/console/codex-account-snapshot.ts";

test("quota reset seconds are converted once and expired snapshots retain their recorded date", () => {
  assert.equal(quotaResetTime({ resets_at: 1788500000 }), 1788500000000);
  assert.equal(quotaResetTime({ resets_at: 1 }), 1000);
  for (const resets_at of [null, undefined, 0, -1, "1788500000", Infinity]) {
    assert.equal(quotaResetTime({ resets_at }), null);
  }
  assert.equal(snapshotTime(null), "未提供");
  assert.equal(snapshotTime(Infinity), "未提供");
});

test("window names use actual upstream duration rather than assuming every primary is 5 hours", () => {
  assert.equal(quotaWindowLabel(300, "主窗口"), "5 小时");
  assert.equal(quotaWindowLabel(10080, "次窗口"), "周");
  assert.equal(quotaWindowLabel(1440, "主窗口"), "1 天");
  assert.equal(quotaWindowLabel(60, "主窗口"), "1 小时");
  assert.equal(quotaWindowLabel(null, "主窗口"), "主窗口");
});
