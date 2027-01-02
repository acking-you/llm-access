import test from "node:test";
import assert from "node:assert/strict";
import { account, accessPage, now } from "./claude-access.fixture.mjs";
import {
  allAccounts, applyChecks, compareAccounts, counts, describeAccount, failedRequest, loadAccountEmails, loadInventory,
  absenceTime, dayMs, loginLabel, matchesAccount, nextDashboardRead,
} from "../src/console/claude-access.ts";
import { accountSends } from "../src/console/usage-chain.ts";

const rows = Array.from({ length: 450 }, (_, i) => account(i));
const load = (list = rows) => loadInventory(async offset => accessPage(list, offset), new AbortController().signal);

test("a dormant board reads once after the Beijing midnight window, no 30 s polling", () => {
  const midnight = Date.parse("2026-07-01T00:00:00+08:00");
  const due = midnight + 1815000;
  assert.equal(nextDashboardRead(midnight - 1), due);
  assert.equal(nextDashboardRead(midnight + 60000), due);
  assert.equal(nextDashboardRead(due - 1), due);
  assert.equal(nextDashboardRead(due), due + dayMs);
  assert.equal(nextDashboardRead(due + 30_000), due + dayMs);
  assert.equal(absenceTime({ first_at_ms: midnight, through_ms: midnight + 179999 }), "2026-07-01 00:00–00:02");
  assert.equal(absenceTime({ first_at_ms: midnight, through_ms: midnight }), "2026-07-01 00:00:00");
});

test("daily evidence, historic absence and recovery stay independent of the model cooldown", async () => {
  const view = await load([account(0), account(1), account(120)]);
  assert.equal(view.rotation.interval_ms, 11180);
  assert.ok(view.absenceHistoryAvailable);
  const filter = status => row => matchesAccount(row, { ...allAccounts, status });
  const list = view.rows.map(row => describeAccount(row, now + 180001, "latest"));
  assert.equal(list.filter(filter("everAbsent")).length, 2);
  assert.equal(list.filter(filter("recovered")).length, 1);
  assert.equal(list.filter(filter("denied")).length, 1);
  assert.equal(list[0].stale, false);
  assert.ok(list[0].canCheck);
  assert.equal(list[2].access, "absent");
  assert.equal(describeAccount(view.rows[2], now, "day").access, "unknown");
  assert.equal(describeAccount(view.rows[2], now - 1, "day").access, "absent");
  assert.equal([...list].sort(compareAccounts("absence")).at(-1), list[0]);
});

test("reads all pages and refuses partial, duplicate or changing inventories", async () => {
  const pages = [];
  const inventory = rows.map((row, index) => index === 449
    ? { ...row, email: "Alias+Test@Example.org" }
    : { ...row, email: null });
  const view = await loadInventory(async offset => {
    pages.push(offset);
    return accessPage(rows, offset);
  }, new AbortController().signal);
  assert.deepEqual(pages, [0, 200, 400]);
  const names = new Set(view.rows.map(row => row.name));
  const signal = new AbortController().signal;
  const emails = await loadAccountEmails(async offset => accessPage(inventory, offset), names, signal);
  await assert.rejects(loadAccountEmails(async () => accessPage(inventory, 0), names, signal));
  await assert.rejects(loadAccountEmails(async () => accessPage([account(1), account(1)], 0),
    new Set([account(1).name, account(2).name]), signal));
  const list = view.rows.map(row => ({ ...describeAccount(row, now, "day"), email: emails.get(row.name) }));
  for (const search of ["  ALIAS+test@example.org ", "alias+", "@EXAMPLE.org"]) {
    assert.deepEqual(list.filter(row => matchesAccount(row, { ...allAccounts, search })), [list[449]]);
    assert.ok(!matchesAccount(list[449], { ...allAccounts, search, status: "enabled" }));
  }
  assert.deepEqual(counts(list), { available: 12, limited: 3, absent: 105, skipped: 289, unknown: 41 });
  assert.equal(list.filter(row => row.canCheck).length, 109);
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
  const list = view.rows.map(row => describeAccount(row, now, "day"));
  assert.deepEqual(list.map(r => r.access), ["unknown", "unknown", "skipped", "skipped", "skipped"]);
  // A forced check bypasses catalog age, never the reserve or live limits.
  assert.deepEqual(list.map(r => r.canCheck), [false, true, false, false, false]);
  assert.equal(describeAccount(view.rows[0], now - 1, "day").access, "absent");
  const previous = describeAccount(view.rows[0], now, "latest");
  assert.equal(previous.access, "absent");
  assert.ok(previous.stale);
  assert.equal(describeAccount(view.rows[1], now + 30_000, "day").canCheck, true);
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
  assert.equal(describeAccount(changed.rows[0], now, "day").access, "unknown");
  assert.equal(describeAccount(changed.rows[1], now, "day").access, "available");
  assert.throws(() => applyChecks(view, ["missing", "sample-121"], result), /不完整/);
});

test("login, issue, runtime capacity and activity filter independently from Claude access", async () => {
  assert.equal(loginLabel("Github", "social"), "GitHub");
  assert.equal(loginLabel("AWS_Builder-ID", "idc"), "Builder ID");
  assert.equal(loginLabel("aws", "idc"), "AWS");
  const view = await load([account(0), account(1), account(4), account(120), account(256)]);
  const [first, retry, cooling, reserve, disabled] = view.rows.map(row => describeAccount(row, now, "day"));
  assert.equal(retry.state, "ready");
  assert.ok(matchesAccount(retry, { ...allAccounts, login: "AWS", access: "available", status: "failed", search: "IDc" }));
  assert.ok(matchesAccount({ ...disabled, issue_kind: "suspended" }, { ...allAccounts, status: "suspended" }));
  assert.ok(matchesAccount({ ...disabled, issue_kind: "auth_401" }, { ...allAccounts, status: "auth_401" }));
  assert.equal(cooling.state, "cooling");
  assert.equal(describeAccount(cooling, now + 60_000, "day").state, "ready");
  assert.equal(describeAccount({ ...first, in_flight: 2 }, now, "day").state, "busy");
  assert.equal(describeAccount({ ...first, rpm: { started: 2, pending: 0, retry_after_ms: 1200 } }, now, "day").state, "rpm");
  assert.equal(reserve.state, "reserve");
  assert.equal(reserve.canCheck, false, "forced refresh still respects the credit reserve");
  assert.equal(cooling.canCheck, false);
  assert.equal(describeAccount(cooling, now + 60_000, "day").canCheck, true);
  assert.ok(matchesAccount(reserve, { ...allAccounts, status: "blocked" }));
  assert.ok(reserve.active24h);
  assert.ok(!describeAccount(reserve, now + 86400000, "day").active24h);
  assert.ok(!disabled.active24h);
  assert.equal([reserve, first, disabled].sort(compareAccounts("recent"))[0], first);
});

test("review sends link to their own event and are not repeated from the pool summary", () => {
  const a = { ...account(1).last_request, scope: "review", account_name: "first" };
  const b = { ...a, account_name: "another", status_code: 200, protocol: "kiro_generate", started_at_ms: a.started_at_ms + 1200 };
  const pool = { usage_event_id: "review", protocol_attempts: [a, b] };
  const event = { id: "review", status_code: 200, account_name: "another" };
  for (const kind of ["kiro_thinking_guard_review", "content_review"]) {
    const data = { special_request_type: kind, review_pool: pool, review_kiro_attempts: [
      { protocol_attempts: [a] }, { protocol_attempts: [b] },
    ] };
    const row = { ...event, routing_diagnostics_json: JSON.stringify(data) };
    const parent = { id: "parent", routing_diagnostics_json: { content_review: data, review_pool: pool } };
    const peer = { id: "second-review", routing_diagnostics_json: { special_request_type: kind, review_pool: pool } };
    const first = accountSends([parent, peer, row], "first");
    assert.equal(first.length, 1);
    assert.equal(first[0].usage_id, "review");
    assert.equal(first[0].status_code, 429);
    assert.equal(first[0].layer_status, null);
    assert.equal(first[0].scope, "review");
    assert.equal(accountSends([row], "another")[0].layer_status, 200);
    assert.equal(accountSends([{ ...event, routing_diagnostics_json: { ...data, protocol_attempts: [a, b] } }], "first").length, 1);
    assert.equal(accountSends([{ ...event, routing_diagnostics_json: { special_request_type: kind, review_pool: pool } }], "first").length, 1);
    assert.equal(accountSends([{ ...event, routing_diagnostics_json: { special_request_type: kind, review_kiro_attempt: { protocol_attempts: [a] } } }], "first").length, 1);
  }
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
