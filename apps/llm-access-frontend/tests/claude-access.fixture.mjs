import assert from "node:assert/strict";

export const now = Date.now();
export function account(index) {
  const active = index < 251;
  const funded = index < 161;
  const available = index < 12;
  const limited = index >= 12 && index < 15;
  const provider = ["BuilderId", "aws", "Google", "github", "Github", "github", "github", "github"][index % 8];
  const request = {
    protocol: "kiro_responses", scope: "inference", model: "claude-opus-5.5", started_at_ms: now - (index + 1) * 31000,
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
    catalog: index > 120 ? null : {
      age_ms: index === 120 ? 180000 : 21000, model_count: 11,
      claude: available ? [{ id: "claude-opus-5.5", condition: "available" }, { id: "claude-sonnet-4.6", condition: "cooldown" }]
        : limited ? [{ id: "claude-opus-5.5", condition: "consent" }] : [],
    },
  };
}

export function accessPage(rows, offset, limit = 200) {
  return { accounts: rows.slice(offset, offset + limit), total: rows.length, offset, has_more: offset + limit < rows.length,
    generated_at: now, catalog_ttl_seconds: 180, empty_ttl_seconds: 30, history_available: true, batch_size: 12 };
}

export function boardFixture() {
  const rows = Array.from({ length: 450 }, (_, i) => account(i));
  const checks = [];
  function respond(url, body) {
    if (!url.pathname.endsWith("/refresh")) return accessPage(rows, Number(url.searchParams.get("offset")));
    const names = JSON.parse(body).accounts;
    assert.ok(names.length > 0 && names.length <= 12);
    checks.push(...names);
    const results = names.map(name => {
      const row = rows.find(r => r.name === name);
      assert.equal(row.skip_reason, null);
      assert.ok(!row.catalog || row.catalog.age_ms >= 180000);
      row.catalog = { age_ms: 0, model_count: 5, claude: [] };
      return { name, catalog: row.catalog, outcome: "refreshed" };
    });
    return { generated_at: now, results: results.reverse() };
  }
  return { checks, respond };
}

export async function verifyBoard(page, address, fixture, shot) {
  await page.goto(address + "/kiro/claude-access");
  const grid = page.locator(".ka-matrix button");
  const table = page.locator(".ka-table");
  await grid.nth(449).waitFor();
  assert.equal(await grid.count(), 450);
  assert.equal(await table.locator("tbody tr").count(), 24);
  assert.equal(fixture.checks.length, 0);
  await shot("accounts");
  await grid.first().focus();
  await page.keyboard.press("ArrowRight");
  await page.keyboard.press("Enter");
  const dialog = page.getByRole("dialog", { name: "账号详情" });
  await dialog.getByText("sample-001", { exact: true }).waitFor();
  await dialog.getByText("HTTP 429").waitFor();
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
  await page.getByRole("button", { name: "最近记录", exact: true }).click();
  assert.equal(await page.locator(".ka-matrix .ka-stale").count(), 1);
  await page.getByRole("button", { name: "当前有效", exact: true }).click();
  await page.getByLabel("搜索账号", { exact: true }).fill("sample-12");
  await page.getByRole("button", { name: "核验目录 (10)" }).click();
  await page.getByText("核验结束 10 / 10").waitFor();
  assert.equal(fixture.checks.length, 10);
  assert.ok(fixture.checks.every(name => name.startsWith("sample-12")));
  await page.getByRole("button", { name: "重置", exact: true }).click();
  await page.getByRole("button", { name: "核验目录 (31)" }).click();
  await page.getByText("核验结束 31 / 31").waitFor();
  assert.equal(new Set(fixture.checks).size, 41);
  assert.equal(fixture.checks.length, 41);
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
