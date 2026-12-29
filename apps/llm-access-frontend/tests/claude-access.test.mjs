import test from "node:test";
import assert from "node:assert/strict";
import { account, accessPage, now } from "./claude-access.fixture.mjs";
import {
  allAccounts, applyChecks, compareAccounts, counts, describeAccount, failedRequest, loadInventory,
  loginLabel, matchesAccount,
} from "../src/console/claude-access.ts";
import { accountSends } from "../src/console/usage-chain.ts";

const rows = Array.from({ length: 450 }, (_, i) => account(i));
const load = (list = rows) => loadInventory(async offset => accessPage(list, offset), new AbortController().signal);

test("reads all pages and refuses partial, duplicate or changing inventories", async () => {
  const pages = [];
  const view = await loadInventory(async offset => {
    pages.push(offset);
    return accessPage(rows, offset);
  }, new AbortController().signal);
  assert.deepEqual(pages, [0, 200, 400]);
  const list = view.rows.map(row => describeAccount(row, now, "current"));
  assert.deepEqual(counts(list), { available: 12, limited: 3, absent: 105, skipped: 289, unknown: 41 });
  assert.equal(list.filter(row => row.canCheck).length, 41);
  assert.equal(list.filter(row => matchesAccount(row, { ...allAccounts, status: "enabled" })).length, 251);
  assert.equal(list.filter(row => row.active24h).length, 125);
  await assert.rejects(load([account(1), account(1)]), /账号列表/);
  await assert.rejects(loadInventory(async offset => ({ ...accessPage(rows, offset), total: offset ? 449 : 450 }), new AbortController().signal));
  await assert.rejects(loadInventory(async () => ({ ...accessPage(rows, 0), accounts: [] }), new AbortController().signal));
  const abort = new AbortController();
  await assert.rejects(loadInventory(async () => { abort.abort(); return accessPage(rows, 0); }, abort.signal), { name: "AbortError" });
  assert.equal((await load([])).rows.length, 0);
});

test("stale, empty, unknown, disabled and depleted never prove a loss of Claude", async () => {
  const empty = { ...account(1), catalog: { age_ms: 0, claude: [], model_count: 0 } };
  const unknown = { ...account(5), remaining: null, skip_reason: "unknown_balance", catalog: null };
  const view = await load([account(120), empty, unknown, account(256), account(190)]);
  const list = view.rows.map(row => describeAccount(row, now, "current"));
  assert.deepEqual(list.map(r => r.access), ["unknown", "unknown", "skipped", "skipped", "skipped"]);
  assert.deepEqual(list.map(r => r.canCheck), [true, false, false, false, false]);
  assert.equal(describeAccount(view.rows[0], now - 1, "current").access, "absent");
  const previous = describeAccount(view.rows[0], now, "latest");
  assert.equal(previous.access, "absent");
  assert.ok(previous.stale);
  assert.equal(describeAccount(view.rows[1], now + 30_000, "current").canCheck, true);
  assert.equal(describeAccount(view.rows[1], now + 30_000, "latest").access, "unknown");
});

test("a failed scan keeps older evidence and unordered results map only to the submitted account", async () => {
  const view = await load([account(120), account(121)]);
  const result = { generated_at: now, results: [
    { name: "sample-121", outcome: "refreshed", catalog: account(1).catalog },
    { name: "sample-120", outcome: "timeout", catalog: null },
  ] };
  const changed = applyChecks(view, ["sample-120", "sample-121"], result);
  assert.equal(changed.rows[0].checkedAt, view.rows[0].checkedAt);
  assert.equal(describeAccount(changed.rows[0], now, "current").access, "unknown");
  assert.equal(describeAccount(changed.rows[1], now, "current").access, "available");
  assert.throws(() => applyChecks(view, ["missing", "sample-121"], result), /不完整/);
});

test("login, issue, runtime capacity and activity filter independently from Claude access", async () => {
  assert.equal(loginLabel("Github", "social"), "GitHub");
  assert.equal(loginLabel("AWS_Builder-ID", "idc"), "Builder ID");
  assert.equal(loginLabel("aws", "idc"), "AWS");
  const view = await load([account(0), account(1), account(4), account(120), account(256)]);
  const [first, retry, cooling, reserve, disabled] = view.rows.map(row => describeAccount(row, now, "current"));
  assert.equal(retry.state, "ready");
  assert.ok(matchesAccount(retry, { ...allAccounts, login: "AWS", access: "available", status: "failed", search: "IDc" }));
  assert.ok(matchesAccount({ ...disabled, issue_kind: "suspended" }, { ...allAccounts, status: "suspended" }));
  assert.ok(matchesAccount({ ...disabled, issue_kind: "auth_401" }, { ...allAccounts, status: "auth_401" }));
  assert.equal(cooling.state, "cooling");
  assert.equal(describeAccount(cooling, now + 60_000, "current").state, "ready");
  assert.equal(describeAccount({ ...first, in_flight: 2 }, now, "current").state, "busy");
  assert.equal(describeAccount({ ...first, rpm: { started: 2, pending: 0, retry_after_ms: 1200 } }, now, "current").state, "rpm");
  assert.equal(reserve.state, "reserve");
  assert.ok(reserve.canCheck);
  assert.ok(matchesAccount(reserve, { ...allAccounts, status: "blocked" }));
  assert.ok(reserve.active24h);
  assert.ok(!describeAccount(reserve, now + 86400000, "current").active24h);
  assert.ok(!disabled.active24h);
  assert.equal([reserve, first, disabled].sort(compareAccounts("recent"))[0], first);
});

test("only a matching physical send is attributed to the account before fallback", () => {
  const a = { ...account(1).last_request, account_name: "first" };
  const b = { ...a, account_name: "second", status_code: 200, protocol: "kiro_generate" };
  const managed = { ...b, account_name: "first", protocol: "openai_responses", scope: "managed_hop" };
  const attempts = [
    { account_name: "second", status_code: 502, routing_diagnostics_json: { protocol_attempts: [a, b] } },
    { account_name: "first", status_code: 200, routing_diagnostics_json: { protocol_attempts: [managed] } },
  ];
  const events = [{ id: "root", status_code: 200, routing_diagnostics_json: JSON.stringify({
    protocol_attempts: [managed], request_chain: { record_kind: "request", attempts },
  }) }];
  const first = accountSends(events, "first");
  assert.equal(first.length, 1);
  assert.equal(first[0].status_code, 429);
  assert.equal(first[0].layer_status, null);
  assert.equal(first[0].usage_id, "root");
  const [second] = accountSends(events, "second");
  assert.equal(second.status_code, 200);
  assert.equal(second.layer_status, 502);
  assert.ok(failedRequest(second));
  assert.deepEqual(accountSends([{ account_name: "first", status_code: 200, routing_diagnostics_json: "malformed" }], "first"), []);
});
