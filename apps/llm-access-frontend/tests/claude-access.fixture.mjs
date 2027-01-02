import assert from "node:assert/strict";

export const now = Date.now();
const midnight = Math.floor((now + 8 * 3600000) / 86400000 + 1) * 86400000 - 8 * 3600000;
export function account(index) {
  const active = index < 251;
  const funded = index < 161;
  const available = index < 12;
  const limited = index >= 12 && index < 15;
  const provider = ["BuilderId", "aws", "Google", "github", "Github", "github", "github", "github"][index % 8];
  const request = {
    protocol: "kiro_responses", scope: index === 1 ? "review" : "inference", model: index === 1 ? "gpt-5.6-sol" : "claude-opus-5.5", started_at_ms: now - (index + 1) * 31000,
    elapsed_ms: 1260, status_code: index === 1 ? 429 : 200, outcome: "headers_received", layer_status: index === 1 ? null : 200,
    usage_id: "demo-chain",
  };
  return {
    name: index === 2 ? "example-of-a-long-name-with-45-letters-0000001" : "sample-" + String(index).padStart(3, "0"),
    auth_method: index % 8 < 2 ? "idc" : "social", provider, enabled: active,
    remaining: !active ? null : !funded ? 0 : index < 110 ? 48.39 : 1.23,
    credit_floor: 3, skip_reason: !active ? "disabled" : !funded ? "depleted" : null,
    issue_kind: active ? null : "disabled", issue_at_ms: null, cache_status: active ? "ready" : "unknown",
    last_checked_at: now - 5000, last_success_at: now - 7000,
    in_flight: index < 2 ? 1 : 0, concurrency_limit: 2, rpm_limit: 2,
    rpm: { started: index < 2 ? 1 : 0, pending: 0, retry_after_ms: 0 },
    pacing_ms: 0, account_cooldown_ms: index === 4 ? 60_000 : 0, proxy_cooldown_ms: 0,
    last_metered: index < 125 ? { model: "glm-5", last_used_at_ms: now - (index + 1) * 80_000 } : null,
    last_request: index < 6 ? request : null,
    first_claude_absence: index === 1 || (index >= 15 && index <= 120)
      ? { first_at_ms: now - 2 * 86400000, through_ms: now - 2 * 86400000 + 120000, source: "archive" } : null,
    last_claude_denial: index === 1 ? { model: "claude-opus-5.5", at_ms: now - 2 * 86400000 } : null,
    next_catalog_check_at_ms: funded ? midnight + 11180 * index : null,
    catalog: index > 120 ? null : {
      age_ms: index === 120 ? 86400000 : 21000, model_count: 11,
      claude: available ? [{ id: "claude-opus-5.5", condition: "available" }, { id: "claude-sonnet-4.6", condition: "cooldown" }]
        : limited ? [{ id: "claude-opus-5.5", condition: "consent" }] : [],
    },
  };
}

export function accessPage(rows, offset, limit = 200) {
  return { accounts: rows.slice(offset, offset + limit), total: rows.length, offset, has_more: offset + limit < rows.length,
    absence_history_available: true,
    rotation: { enabled: true, window_seconds: 1800, eligible: 161, interval_ms: 11180, inventory_stale: false,
      window_start_ms: midnight, refreshed: 161, failed: 0, skipped: 0 },
    generated_at: now, catalog_ttl_seconds: 180, empty_ttl_seconds: 30, history_available: true, batch_size: 12 };
}

export function boardFixture() {
  const rows = Array.from({ length: 450 }, (_, i) => account(i));
  const checks = [];
  const reads = [];
  let clock = now;
  let persisted = false;
  function usage(name) {
    const row = rows[1];
    if (name !== row.name) return { events: [] };
    if (!persisted) {
      persisted = true;
      return { events: [] };
    }
    const wire = { ...row.last_request, account_name: name };
    return { events: [{ id: "persisted-review", status_code: 429, account_name: name,
      routing_diagnostics_json: { special_request_type: "content_review",
        review_kiro_attempts: [{ protocol_attempts: [wire] }],
        review_pool: { usage_event_id: "persisted-review", protocol_attempts: [wire] } } }] };
  }
  function respond(url, body) {
    if (!url.pathname.endsWith("/refresh")) {
      reads.push(Number(url.searchParams.get("offset")));
      return { ...accessPage(rows, reads.at(-1)), generated_at: clock };
    }
    const { accounts: names, force } = JSON.parse(body);
    assert.equal(force, true);
    assert.ok(names.length > 0 && names.length <= 12);
    checks.push(...names);
    const results = names.map(name => {
      const row = rows.find(r => r.name === name);
      assert.equal(row.skip_reason, null);
      assert.ok(row.remaining > row.credit_floor);
      row.catalog = { age_ms: 0, model_count: 5, claude: [] };
      return { name, catalog: row.catalog, outcome: "refreshed" };
    });
    return { generated_at: now, results: results.reverse() };
  }
  return { reads, checks, respond, usage, setClock: time => { clock = time; } };
}

export async function verifyBoard(page, address, fixture, shot) {
  const pool = Array.from({ length: 450 }, (_, i) => ({
    name: account(i).name, email: i === 449 ? "Alias+Test@example.org" : null,
  }));
  const offsets = [];
  const routePattern = "**/admin/kiro-gateway/accounts?*";
  await page.route(routePattern, route => {
    const offset = Number(new URL(route.request().url()).searchParams.get("offset"));
    offsets.push(offset);
    return route.fulfill({ json: accessPage(pool, offset) });
  });
  await page.goto(address + "/kiro/claude-access");
  const grid = page.locator(".ka-matrix button");
  const table = page.locator(".ka-table");
  await grid.nth(449).waitFor();
  assert.equal(await grid.count(), 450);
  assert.equal(await table.locator("tbody tr").count(), 24);
  assert.equal(fixture.checks.length, 0);
  await page.getByText("每日 00:00–00:30").waitFor();
  assert.equal(await page.getByText(/自动刷新 30s/).count(), 0);
  assert.deepEqual(fixture.reads, [0, 200, 400]);
  await page.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
  await shot("accounts");
  assert.equal(fixture.reads.length, 3);
  await page.getByRole("button", { name: "读取最新记录" }).click();
  await page.waitForFunction(() => !document.querySelector(".ka-page .spin"));
  assert.deepEqual(fixture.reads, [0, 200, 400, 0, 200, 400]);
  assert.equal(fixture.checks.length, 0);
  assert.deepEqual(offsets, []);
  const search = page.getByLabel("搜索账号", { exact: true });
  await search.fill("  ALIAS+test@EXAMPLE.org ");
  await table.getByText("Alias+Test@example.org").waitFor();
  assert.equal(await table.locator("tbody tr").count(), 1);
  await table.getByText("sample-449").click();
  await page.getByRole("dialog").getByText("Alias+Test@example.org", { exact: true }).waitFor();
  await page.keyboard.press("Escape");
  await search.fill("@example.org");
  assert.deepEqual(offsets, [0, 200, 400]);
  await search.clear();
  await grid.first().focus();
  await page.keyboard.press("ArrowRight");
  await page.keyboard.press("Enter");
  const dialog = page.getByRole("dialog", { name: "账号详情" });
  await dialog.getByText("sample-001", { exact: true }).waitFor();
  await dialog.getByText("HTTP 429").waitFor();
  await dialog.getByText("首次发现无 Claude").waitFor();
  await dialog.getByText(/最近单模型拒绝/).waitFor();
  await dialog.getByText("下次预计核验").waitFor();
  await dialog.getByText("未匹配 Usage · 重新核对").waitFor();
  assert.equal(await dialog.locator('a[href*="usage_id=demo-chain"]').count(), 0);
  await dialog.getByRole("button", { name: "未匹配 Usage · 重新核对" }).click();
  const review = dialog.locator('a[href*="usage_id=persisted-review"]');
  await review.waitFor();
  assert.equal(await review.count(), 1);
  assert.equal(await dialog.getByText("HTTP 429").count(), 1);
  assert.equal(fixture.checks.length, 0);
  await shot("account-detail");
  await page.keyboard.press("Escape");
  await page.locator(".ka-totals").getByRole("button", { name: /有 Claude/ }).click();
  assert.equal(await table.locator("tbody tr").count(), 12);
  await page.locator(".ka-logins").getByRole("button", { name: /Google/ }).click();
  assert.equal(await table.locator("tbody tr").count(), 2);
  await page.getByRole("button", { name: "重置", exact: true }).click();
  await page.getByLabel("账号状态", { exact: true }).selectOption("failed");
  assert.equal(await table.locator("tbody tr").count(), 1);
  await page.getByRole("button", { name: "重置", exact: true }).click();
  await page.getByRole("button", { name: "最近核验", exact: true }).click();
  assert.equal(await page.locator(".ka-matrix .ka-stale").count(), 1);
  await page.getByRole("button", { name: "24h 内", exact: true }).click();
  await page.getByLabel("搜索账号", { exact: true }).fill("sample-09");
  await page.getByRole("button", { name: "强制刷新 (10)" }).click();
  await page.getByText("核验结束 10 / 10").waitFor();
  assert.equal(fixture.checks.length, 10);
  assert.ok(fixture.checks.every(name => name.startsWith("sample-09")));
  await page.getByRole("button", { name: "重置", exact: true }).click();
  await page.getByRole("button", { name: "强制刷新 (109)" }).click();
  await page.getByText("核验结束 109 / 109").waitFor();
  assert.equal(new Set(fixture.checks).size, 109);
  assert.equal(fixture.checks.length, 119);
  await page.unroute(routePattern);
}

export async function verifyNarrowBoard(page, address, shot) {
  await page.goto(address + "/kiro/claude-access");
  await page.locator(".ka-matrix button").nth(449).waitFor();
  await shot("mobile-accounts");
  const account = page.locator(".ka-account", { hasText: "example-of-a-long-name" });
  await account.evaluate(el => el.scrollIntoView({ block: "start" }));
  await shot("mobile-accounts-table");
  await account.click();
  await page.getByRole("dialog", { name: "账号详情" }).waitFor();
  await shot("mobile-account-detail");
  await page.keyboard.press("Escape");
}

export async function verifyIdleBoard(browser, address, fixture) {
  const page = await browser.newPage();
  page.setDefaultTimeout(6000);
  const noon = Date.parse("2026-07-03T12:00:00+08:00");
  const from = fixture.reads.length;
  const checks = fixture.checks.length;
  fixture.setClock(noon);
  try {
    await page.clock.install({ time: new Date(noon) });
    await page.goto(address + "/kiro/claude-access");
    await page.locator(".ka-matrix button").nth(449).waitFor();
    await page.clock.fastForward(11 * 3600000);
    await page.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
    await page.clock.fastForward(3600000 + 25 * 60000);
    assert.deepEqual(fixture.reads.slice(from), [0, 200, 400]);
    fixture.setClock(noon + 13 * 3600000);
    const completed = page.waitForResponse(response => response.url().includes("claude-access?limit=200&offset=400"));
    await page.clock.fastForward(35 * 60000);
    await completed;
    await page.waitForFunction(() => !document.querySelector(".ka-page .spin"));
    await page.clock.fastForward(12 * 3600000);
    assert.deepEqual(fixture.reads.slice(from), [0, 200, 400, 0, 200, 400]);
    assert.equal(fixture.checks.length, checks);
  } finally {
    fixture.setClock(now);
    await page.close();
  }
}
