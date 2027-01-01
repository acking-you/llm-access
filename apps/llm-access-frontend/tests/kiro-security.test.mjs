import test from "node:test";
import assert from "node:assert/strict";
import {
  dayMs, midnight, securityCount, securityDate, securitySource, securityState, securityWeek,
} from "../src/console/kiro-security.ts";
import { allAccounts, matchesAccount } from "../src/console/claude-access.ts";

test("security changes use UTC+8 dates including leap years and partial rollouts", () => {
  const start = midnight("2028-03-01");
  assert.equal(start, Date.UTC(2028, 1, 29, 16));
  assert.equal(securityDate(start - 1), "2028-02-29");
  const brief = { tracking_since_ms: start - 1, day_start_ms: start, counts: [
    { day_start_ms: start, kind: null, accounts: 1, changes: 3 },
    { day_start_ms: start, kind: "claude_lost", accounts: 1, changes: 2 },
    { day_start_ms: start, kind: "claude_recovered", accounts: 1, changes: 1 },
  ] };
  assert.equal(securityCount(brief, "claude_lost").accounts, 1);
  assert.equal(securityCount(brief, "claude_lost").changes, 2);
  assert.equal(securityCount(brief, "auth_warning").changes, 0);
  assert.equal(securityCount(brief, null, start - 2 * dayMs), null);
  const week = securityWeek(brief);
  assert.equal(week.length, 7);
  assert.ok(week.slice(0, 5).every(row => row.count === null));
  assert.equal(week[5].count.accounts, 0);
  assert.equal(week[6].count.changes, 3);
  assert.equal(week[6].count.accounts, 1);
});

test("the console separates confirmed reauth from 401 and never displays untrusted source labels", () => {
  const current = { ...allAccounts, status: "reauth" };
  assert.ok(matchesAccount({ issue_kind: "reauth" }, current));
  assert.equal(matchesAccount({ issue_kind: "auth_401" }, current), false);
  assert.equal(matchesAccount({ issue_kind: "disabled" }, current), false);
  assert.equal(securitySource("request"), "请求时核验");
  assert.equal(securitySource("nightly"), "夜间核验");
  assert.equal(securitySource("private upstream message"), "来源未知");
  assert.equal(securityState("unknown account"), "未知");
});
