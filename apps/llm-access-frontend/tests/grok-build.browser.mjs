// Run against a local Vite preview or the embedded CLI. All service calls,
// including the external login window, are intercepted by fake peers.
import assert from "node:assert/strict";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";

const { chromium } = await import(process.env.PLAYWRIGHT_MODULE ?? "playwright");
const base = new URL(process.env.CONSOLE_ORIGIN);
assert.equal(base.hostname, "127.0.0.1");
const path = "/admin/cursor-gateway/grok/";
const now = Date.parse("2027-01-01T19:30:00Z");
function fixture() {
  const accounts = ["grok-alpha", "grok-beta", "trial"].map((name, i) => ({
    name, email: name + "@example.test", label: ["研发", "产品", "备用"][i], status: i === 2 ? "disabled" : "active",
    plan: i === 0 ? "SuperGrok Heavy" : "SuperGrok", has_login: true, models: ["grok-4.7", "grok-code-fast-1"],
    updated_at: now - 10, observed_at: i === 2 ? null : now - 60_000, sync_failed: i === 1, automatic: i === 0,
    rpm_limit: 20, max_concurrency: i ? null : 8,
    billing: i === 2 ? null : {
      used_percent: i ? 37.5 : 100, period: i ? "USAGE_PERIOD_TYPE_MONTHLY" : "USAGE_PERIOD_TYPE_WEEKLY",
      start: "2026-12-27T17:33:23.896707+00:00", end: i ? "2027-01-27T17:33:23Z" : "2027-01-03T17:33:23.896707+00:00",
      prepaid_cents: i ? 50 : null, included_limit_cents: i ? 2000 : null, included_used_cents: i ? 750 : null,
    },
  }));
  const login = (name, email, i) => ({ id: "oauth-0" + i, account: name, email, status: "active", checked_at: now - 900_000, created_at: now - 3600_000, needs_attention: false });
  const logins = accounts.map((a, i) => login(a.name, a.email, i));
  const activity = {
    generated_at: now, generation: 8,
    accounts: accounts.map((a, i) => ({
      name: a.name, enabled: a.status === "active", limit: 20, key_count: i ? 0 : 3, started: [7,20,0][i], pending: i ? 0 : 1,
      retry_after_ms: i === 1 ? 12_340 : 0, in_flight: i ? 0 : 2,
    })),
    schedule: { next_inventory_ms: now + 1800_000, next_policy_ms: now + 30_000, policy_running: false, inventory_interval_secs: 1800 },
  };
  return { inventory: { accounts, logins, default_rpm: 30, generated_at: now }, activity, login };
}

const errors = [];
if (process.env.SHOTS) await mkdir(process.env.SHOTS, { recursive: true });
const browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_BIN || undefined });
try {
  for (const [width, height, colorScheme] of [[1440, 1000, "light"], [390, 844, "dark"], [820, 1020, "dark"], [360, 800, "light"], [1120, 970, "light"]]) {
    const ctx = await browser.newContext({ viewport: { width, height }, colorScheme, reducedMotion: "reduce", timezoneId: "America/New_York" });
    const page = await ctx.newPage();
    page.setDefaultTimeout(7500);
    page.on("pageerror", error => errors.push(error.message));
    const { inventory, activity, login } = fixture();
    const calls = [];
    let conflict = false, offline = false, unavailable = false, stale = false;
    await ctx.route("**/*", async route => {
      const req = route.request();
      const url = new URL(req.url());
      if (url.origin === "http://127.0.0.1:19194") {
        return route.fulfill({ contentType: "text/html", body: "<title>OAuth fixture</title>" });
      }
      if (url.origin !== base.origin) return route.abort();
      if (!/^\/(admin\/|api\/|healthz|version)/.test(url.pathname)) return route.continue();
      if (url.pathname === "/healthz" || url.pathname === "/version") return route.fulfill({ json: { status: "ok" } });
      const method = req.method();
      const body = req.postData() ? req.postDataJSON() : null;
      const key = method + " " + url.pathname.replace(path, "");
      calls.push({ key, body });
      if (key === "GET activity") return route.fulfill(offline ? { status: 503, json: {} } : { json: activity });
      if (key === "GET accounts") return route.fulfill(unavailable ? { status: 503, json: {} } : { json: inventory });
      if (key === "POST /admin/cursor-gateway/oauth/browser-session") {
        assert.deepEqual(body, { audience: "http://127.0.0.1:19194" });
        return route.fulfill({ json: { ticket: "fixture-ticket" } });
      }
      if (key === "PATCH accounts/grok-alpha") {
        if (conflict) return route.fulfill({ status: 409, json: { error: "Grok account changed" } });
        const row = inventory.accounts[0];
        assert.equal(body.expected_updated_at, row.updated_at);
        row.updated_at++;
        if (body.rpm_limit) {
          row.rpm_limit = body.rpm_limit;
          if (!stale) activity.accounts[0].limit = body.rpm_limit;
        } else {
          row.status = body.status;
          activity.accounts[0].enabled = row.status === "active";
        }
        return route.fulfill({ json: { saved: true } });
      }
      if (key === "POST accounts/grok-beta/sync") {
        assert.equal(body, null);
        inventory.accounts[1].sync_failed = false;
        inventory.accounts[1].observed_at = now;
        inventory.accounts[1].billing.used_percent = 0;
        return route.fulfill({ json: inventory.accounts[1] });
      }
      if (key === "POST logins/oauth-04/bind") {
        assert.deepEqual(body, { name: "grok-new", label: "工作", request_rpm_limit: 12, request_max_concurrency: 3 });
        inventory.logins.at(-1).account = body.name;
        inventory.accounts.push({ ...inventory.accounts[2], status: "active", name: body.name, email: inventory.logins.at(-1).email, label: body.label, rpm_limit: 12, max_concurrency: 3 });
        activity.accounts.push({ ...activity.accounts[2], name: body.name, enabled: true, limit: 12 });
        return route.fulfill({ json: { name: body.name, oauth_id: "oauth-04" } });
      }
      errors.push(key);
      return route.fulfill({ status: 501, json: {} });
    });
    const button = (label, parent = page) => parent.getByRole("button", { name: label, exact: true });
    const shot = async name => {
      await page.evaluate(() => document.fonts.ready);
      const overflow = await page.evaluate(() => Array.from(document.querySelectorAll(
        "html,.console-main,.gb-page,.gb-account,.gb-summary,.gb-measure,.gb-unbound,.gb-more,.gb-stats,.gb-editor,.console-drawer"))
        .filter(el => el.scrollWidth > el.clientWidth + 2).map(el => [el.className, el.scrollWidth, el.clientWidth]));
      assert.deepEqual(overflow, [], name + " " + width + " " + JSON.stringify(overflow));
      if (process.env.SHOTS) await page.screenshot({ path: join(process.env.SHOTS, "grok-" + width + "-" + name + ".png"), animations: "disabled" });
    };
    await page.goto(base.origin + "/console/grok/accounts");
    const alpha = page.getByRole("article", { name: "账号 grok-alpha" });
    const beta = page.getByRole("article", { name: "账号 grok-beta" });
    const dialog = page.getByRole("dialog");
    await alpha.waitFor();
    assert.match(await alpha.innerText(), /周额度/);
    assert.match(await alpha.innerText(), /已用尽/);
    assert.match(await alpha.innerText(), /01-04 01:33/);
    assert.match(await beta.innerText(), /37.5%/);
    assert.match(await beta.innerText(), /月额度/);
    assert.match(await beta.innerText(), /同步失败/);
    assert.match(await page.locator(".gb-summary").innerText(), /27/);
    assert.equal(calls.filter(c => c.key.startsWith("POST")).length, 0);
    await shot("list");
    await alpha.locator("summary").click();
    await shot("expanded");
    await button("调整 grok-alpha 的 RPM").click();
    const rpm = dialog.getByLabel(/每分钟请求上限/);
    await rpm.fill("0");
    assert.ok(await button("保存上限", dialog).isDisabled());
    await rpm.fill("14");
    await shot("limit");
    await button("保存上限", dialog).click();
    await dialog.waitFor({ state: "hidden" });
    assert.deepEqual(calls.find(c => c.key.startsWith("PATCH")).body, { rpm_limit: 14, expected_updated_at: now - 10 });
    assert.match(await alpha.innerText(), /\/ 14/);
    await button("停用", alpha).click();
    await button("确认停用账号").click();
    await button("启用", alpha).waitFor();
    await button("启用", alpha).click();
    await button("确认启用账号").click();
    await button("停用", alpha).waitFor();
    await button("同步额度", beta).click();
    await beta.getByText("剩余 100%").waitFor();
    const next = ctx.waitForEvent("page");
    await button("新增登录").click();
    const popup = await next;
    await popup.waitForURL(/19194.+provider=grok/);
    const link = new URL(popup.url());
    assert.equal(link.searchParams.get("provider"), "grok");
    assert.equal(link.searchParams.get("action"), "login");
    assert.equal(link.searchParams.has("ticket"), false);
    assert.equal(new URLSearchParams(link.hash.slice(1)).get("ticket"), "fixture-ticket");
    assert.equal(await popup.evaluate(() => window.opener), null);
    await popup.close();
    inventory.logins.push(login(null, "team@example.test", 3), login(null, "work@example.test", 4));
    await button("刷新列表").click();
    const pending = page.locator(".gb-login").filter({ hasText: "work@example.test" });
    await button("加入账号池", pending).click();
    assert.ok(await button("确认加入账号池").isDisabled());
    await dialog.getByLabel(/账号名/).fill("grok-new");
    await dialog.getByLabel(/显示备注/).fill("工作");
    await dialog.getByLabel(/每分钟请求上限/).fill("12");
    await dialog.getByLabel(/并发上限/).fill("3");
    await shot("bind");
    await button("确认加入账号池").click();
    await dialog.waitFor({ state: "hidden" });
    assert.equal(await page.locator(".gb-login").count(), 1);
    await page.getByRole("searchbox").fill("grok-new");
    assert.equal(await page.locator(".gb-account").count(), 1);
    await page.getByRole("searchbox").fill("");
    if (width === 1440) {
      await page.clock.install();
      await button("刷新列表").click();
      await page.waitForFunction(() => !document.querySelector(".gb-page .console-page-actions button").disabled);
      const before = calls.length;
      activity.accounts[0].started = 11;
      await page.clock.fastForward(5500);
      await alpha.getByText("11", { exact: true }).waitFor();
      assert.deepEqual(calls.slice(before).map(c => c.key), ["GET activity"]);
      await page.evaluate(() => {
        Object.defineProperty(document, "hidden", { configurable: true, value: true });
        document.dispatchEvent(new Event("visibilitychange"));
      });
      const count = calls.length;
      await page.clock.fastForward(30_000);
      assert.equal(calls.length, count);
      await page.evaluate(() => {
        delete document.hidden;
        document.dispatchEvent(new Event("visibilitychange"));
      });
      await button("刷新列表").click();
      conflict = true;
      await button("调整 grok-alpha 的 RPM").click();
      await rpm.fill("10");
      await button("保存上限").click();
      await dialog.getByText(/登录已变更/).waitFor();
      await button("取消", dialog).click();
      conflict = false;
      stale = true;
      await button("调整 grok-alpha 的 RPM").click();
      await rpm.fill("10");
      await button("保存上限").click();
      await dialog.getByText(/未能确认/).waitFor();
      await button("取消", dialog).click();
      offline = true;
      await button("刷新列表").click();
      await page.getByText(/实时采样中断/).waitFor();
      assert.match(await alpha.innerText(), /—\s*\/ 10/);
      offline = false;
      await button("调整 grok-alpha 的 RPM").click();
      unavailable = true;
      await page.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
      await dialog.getByText(/无法核对最新账号信息/).waitFor();
      assert.ok(await button("保存上限").isDisabled());
      await button("取消", dialog).click();
      await page.getByText(/无法读取 Grok 账号/).waitFor();
      assert.ok(await button("调整 grok-alpha 的 RPM").isDisabled());
    }
    console.log("Grok Build OK", width, colorScheme);
    await ctx.close();
  }
  assert.deepEqual(errors, []);
} finally {
  await browser.close();
}
