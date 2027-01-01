// Set CONSOLE_ORIGIN to a loopback build. No live gateway calls.
import assert from "node:assert/strict";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { account, accessPage } from "./claude-access.fixture.mjs";

const { chromium } = await import(process.env.PLAYWRIGHT_MODULE ?? "playwright");
const base = new URL(process.env.CONSOLE_ORIGIN);
assert.equal(base.protocol, "http:");
assert.equal(base.hostname, "127.0.0.1");
const start = Date.UTC(2026, 11, 30, 16);
const dayMs = 86400000;
const now = start + 17 * 3600_000;
const rows = Array.from({ length: 274 }, (_, i) => account(i));
rows[251].issue_kind = "reauth";
rows[252].issue_kind = "auth_401";
rows[253].issue_kind = "suspended";
const transitions = [
  ["auth_invalid", 251, "refresh", "auth_warning", "auth_invalid"],
  ["claude_lost", 2, "nightly", "available", "absent"],
  ["claude_recovered", 3, "request", "absent", "available"],
  ["auth_recovered", 4, "balance", "auth_invalid", "verified"],
  ["claude_restricted", 5, "manual", "available", "restricted"],
  ["claude_first_missing", 6, "manual", null, "absent"],
  ["suspended", 253, "upstream", null, "suspended"],
  ["auth_warning", 252, "balance", null, "auth_warning"],
  ...Array.from({ length: 7 }, (_, i) => i % 2
    ? ["claude_lost", 7, "request", "available", "absent"]
    : ["claude_recovered", 7, "request", "absent", "available"]),
];
const events = transitions.map(([kind, idx, source, previous_state, state], i) => ({
  id: 108 - i, kind, source, previous_state, state, observed_at_ms: now - 112000 - i * 3600000,
  previous_at_ms: previous_state ? now - 3712000 - i * 3600000 : null, account_name: rows[idx].name,
}));
function brief(params) {
  const day_start_ms = Date.parse(params.get("day") + "T00:00:00+08:00");
  const counts = [];
  const limit = Number(params.get("limit"));
  const offset = Number(params.get("offset"));
  assert.equal(limit, 12);
  const kind = params.get("kind");
  const day = start === day_start_ms ? events : [];
  for (const action of new Set([null, ...day.map(e => e.kind)])) {
    const matches = day.filter(e => !action || e.kind === action);
    counts.push({ day_start_ms, kind: action, accounts: new Set(matches.map(e => e.account_name)).size, changes: matches.length });
  }
  [12, 7, 22, 3, 16, 0].forEach((n, i) => counts.push({
    day_start_ms: day_start_ms - (i + 1) * dayMs, accounts: n, changes: n + 1, kind: null,
  }));
  const matches = day.filter(e => !kind || e.kind === kind);
  return { tracking_since_ms: start - 6 * dayMs + 2000, day_start_ms, through_id: 108, counts, limit, offset,
    total: matches.length, events: matches.slice(offset, offset + limit) };
}

const browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_BIN || undefined });
const errors = [];
if (process.env.SHOTS) await mkdir(process.env.SHOTS, { recursive: true });
try {
  for (const [width, height, colorScheme] of [[1480, 1000, "light"], [390, 844, "dark"], [820, 956, "light"], [1110, 900, "dark"], [360, 840, "light"]]) {
    const ctx = await browser.newContext({ viewport: { width, height }, colorScheme, reducedMotion: "reduce", timezoneId: "America/New_York" });
    const page = await ctx.newPage();
    page.setDefaultTimeout(7500);
    page.on("pageerror", error => errors.push(error.message));
    let fail = false;
    const calls = [];
    await ctx.route("**/*", route => {
      const req = route.request();
      const url = new URL(req.url());
      if (url.origin !== base.origin) return route.abort();
      if (!/^\/(admin\/|api\/|healthz|version)/.test(url.pathname)) return route.continue();
      if (req.method() !== "GET") errors.push(req.method() + " " + url.pathname);
      if (url.pathname.endsWith("/claude-access")) return route.fulfill({
        json: { ...accessPage(rows, Number(url.searchParams.get("offset"))), generated_at: now },
      });
      if (url.pathname.endsWith("/security-brief")) {
        calls.push(url.searchParams);
        if (fail) return route.fulfill({ json: {}, status: 503 });
        return route.fulfill({ json: brief(url.searchParams) });
      }
      if (url.pathname.endsWith("/llm-gateway/usage")) return route.fulfill({ json: { events: [] } });
      if (url.pathname.startsWith("/admin/")) errors.push(url.pathname);
      return route.fulfill({ json: { status: "ok" } });
    });
    const panel = page.locator(".kb-panel");
    const shot = async name => {
      await page.evaluate(() => document.fonts.ready);
      const overflows = await page.evaluate(() => Array.from(
        document.querySelectorAll(".console-main,.kb-panel,.kb-event,.kb-metrics button,.kb-other button,.kb-stock,.kb-week button"),
      ).filter(el => el.scrollWidth > el.clientWidth + 2).map(el => [el.className, el.scrollWidth - el.clientWidth]));
      assert.deepEqual(overflows, [], name + " " + width + " " + JSON.stringify(overflows));
      if (process.env.SHOTS) await panel.screenshot({ path: join(process.env.SHOTS, name + "-" + width + ".png"), animations: "disabled" });
    };
    await page.clock.install({ time: new Date(now) });
    await page.goto(base.origin + "/console/kiro/claude-access");
    await panel.getByText("9 个账号 · 15 次变动").waitFor();
    assert.equal(await panel.getByLabel("简报日期").inputValue(), "2026-12-31");
    const loaded = calls.length;
    await page.clock.fastForward(3600_000);
    await page.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
    assert.equal(calls.length, loaded);
    await shot("security");
    await panel.getByRole("button", { name: "查看明细" }).click();
    assert.equal(await panel.locator(".kb-event").count(), 12);
    await shot("changes");
    await panel.getByRole("button", { name: "下一页" }).click();
    await panel.getByText(/第 2 \/ 2 页/).waitFor();
    assert.equal(calls.at(-1).get("through_id"), "108");
    assert.equal(await panel.locator(".kb-event").count(), 3);
    await panel.locator("button[data-kind=auth_invalid]").click();
    await panel.getByText("新增认证失效 · 1 次").waitFor();
    assert.equal(calls.at(-1).get("offset"), "0");
    await panel.getByRole("button", { name: "sample-251" }).click();
    await page.getByRole("dialog").getByText(/用原登录方式重新授权/).waitFor();
    await page.keyboard.press("Escape");
    await panel.getByRole("button", { name: "查看全部" }).click();
    await panel.getByText("全部变动 · 15 次").waitFor();
    await panel.getByRole("button", { name: "前一天" }).click();
    await panel.getByText("所选日期没有变动记录。").waitFor();
    await panel.getByLabel("简报日期").fill("2026-12-24");
    await panel.getByText(/所选日期尚未采集/).waitFor();
    fail = true;
    await panel.getByRole("button", { name: "今天" }).click();
    await panel.getByText(/暂时无法读取安全变动/).waitFor();
    fail = false;
    await panel.getByRole("button", { name: "重试" }).click();
    await panel.getByText("9 个账号 · 15 次变动").waitFor();
    await panel.getByRole("button", { name: /需重登/ }).click();
    assert.equal(await page.getByLabel("账号状态", { exact: true }).inputValue(), "reauth");
    assert.equal(await page.locator(".ka-table tbody tr").count(), 1);
    assert.equal(calls.filter(params => params.get("kind") === "auth_invalid").length, 1);
    await ctx.close();
    console.log("Security brief and account drill-down OK", width, colorScheme);
  }
  assert.deepEqual(errors, []);
} finally {
  await browser.close();
}
