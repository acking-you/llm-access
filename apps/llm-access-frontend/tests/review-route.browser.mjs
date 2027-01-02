// Run against an isolated local console. All management and model traffic
// is intercepted, including accidental writes.
import assert from "node:assert/strict";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
const { chromium } = await import(process.env.PLAYWRIGHT_MODULE ?? "playwright");
const base = new URL(process.env.CONSOLE_ORIGIN);
assert.equal(base.protocol, "http:");
assert.equal(base.hostname, "127.0.0.1");
const key = { id: "test-key", name: "Project Demo", status: "active", provider_type: "kiro",
  moderation_enabled: true, moderation_fallback_enabled: true,
  fallback: { targets: [{ provider_type: "cursor", model: "grok-4.7" }], enabled: false } };
const plan = { allowed: true, trigger: "content_review", reason: "legacy_grok",
  eligible_nodes: ["grok-4.7"], excluded_nodes: [], requires_approval: ["kiro", "liftgate"], source: "existing_review" };
const scan = { state: "existing_ban", review_confirmed: true, review_id: "0123456789abcdef".repeat(4) };
const sent = { started: true, receiver: "grok_build", model: "grok-4.7", count: 1 };
const batch = [
  [200, { review_fallback: plan, content_screening: scan, review_dispatch: sent }],
  [403, { review_fallback: { ...plan, source: "review", allowed: false, reason: "key_disabled", eligible_nodes: [] },
    content_review: { matched: true, review_action: "block", review_attempted: true,
      review_block_scope: "session", review_id: scan.review_id, review_model: "reviewer" } }],
  [402, { review_fallback: plan, content_screening: scan }, "grok_balance_skipped"],
  [503, { review_fallback: plan, review_dispatch: sent, content_screening: scan }, "moderation_fallback_transport"],
  [403, {}, undefined, true],
];
function example(index) {
  const [status, info, error, blocked] = batch[index % batch.length];
  return {
    id: "fixture-review-" + index, provider_type: "kiro", key_id: key.id, key_name: key.name,
    model: "claude-opus-5.5", mapped_model: info.review_dispatch ? "grok-4.7" : null,
    account_name: info.review_dispatch ? "moderation-fallback/cursor" : null,
    status_code: status, session_blocked: !!blocked, error_class: error,
    endpoint: "/v1/messages", request_method: "POST", request_url: "/v1/messages",
    created_at: Date.UTC(2027, 0, 1, 19, 15, 20) - index * 25000, latency_ms: 77,
    routing_diagnostics_json: JSON.stringify({ ...info, harness: { id: "codex", reason: "tool_signature", tool_count: 8 } }),
  };
}
const browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_BIN || undefined });
if (process.env.SHOTS) await mkdir(process.env.SHOTS, { recursive: true });
try {
  for (const [width, height, colorScheme] of [[1440, 960, "light"], [390, 844, "light"], [1280, 890, "dark"]]) {
    const ctx = await browser.newContext({ viewport: { width, height }, colorScheme, reducedMotion: "reduce", serviceWorkers: "block" });
    const page = await ctx.newPage();
    const errors = [], reads = [];
    let scans = 0, resume;
    const reading = new Promise(resolve => { resume = resolve; });
    page.setDefaultTimeout(6500);
    page.on("pageerror", e => errors.push(e.message));
    await ctx.route("**/*", async route => {
      const req = route.request(), url = new URL(req.url()), path = url.pathname;
      if (url.origin !== base.origin || req.method() !== "GET") {
        errors.push("unexpected " + req.method() + " " + path);
        return route.abort();
      }
      if (!/^\/(admin\/|api\/|healthz|version)/.test(path)) return route.continue();
      let json = {};
      if (path.endsWith("/keys")) json = { keys: [{ ...key, moderation_enabled: width !== 1280 }], total: 1 };
      if (path.endsWith("/fallback-services")) json = { liftgate: { enabled: true, window_seconds: 60, rpm: 20, review_trigger: "keyword_hit" } };
      if (path.endsWith("/usage")) {
        const q = Object.fromEntries(url.searchParams);
        reads.push(q);
        const drill = q.review_routes === "true", total = drill ? 30 : 1;
        const offset = Number(q.offset) || 0;
        if (drill && q.source === "all" && !q.start_ms && !offset) {
          if (++scans !== 2) return route.fulfill({ status: 202, json: { archive_scan: {completed:1, segments:3} } });
          await reading;
        }
        json = { events: Array.from({ length: Math.min(total - offset, Number(q.limit)) }, (_, i) => example(offset + i)),
          total, offset, has_more: offset + Number(q.limit) < total, retention_days: 7, current_rpm: 3,
          ...(drill && q.source === "all" && !q.start_ms ? { archive_gap: {
            segments: 1, catalog_rows: 5000, start_ms: Date.UTC(2026, 11, 25), end_ms: Date.UTC(2026, 11, 25, 12),
          }} : {}),
          totals: { event_count: total }, ...(drill ? { review_routes: { dispatched: 12, succeeded: 6, reused: 18,
            stopped: 12, unverified: 6, limited: 6, grok_build: 12 } } : {}) };
      } else if (path.includes("/usage/fixture-review-")) {
        json = example(Number(path.split("-").at(-1)));
      }
      return route.fulfill({ json });
    });
    async function check(where, name) {
      await where.waitFor({ state: "visible" });
      await where.evaluate(el => el.scrollIntoView({ block: "center" }));
      await page.evaluate(async () => { await document.fonts.ready; await new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r))); });
      const overflow = await where.evaluate(el => [el, ...el.querySelectorAll("header, .review-route-parts > div, .review-route-id, .review-route-flow, .review-route-flow > div")]
        .filter(n => n.scrollWidth > n.clientWidth + 2 || n.getBoundingClientRect().right > innerWidth + 2)
        .map(n => [n.className, n.clientWidth, n.scrollWidth]));
      assert.deepEqual(overflow, [], name + " overflow " + width + " " + JSON.stringify(overflow));
      if (process.env.SHOTS) await where.screenshot({ path: join(process.env.SHOTS, "review-" + name + "-" + width + ".png") });
    }
    await page.goto(base.origin + "/console/policy/fallback");
    await page.locator(".route-record").first().click();
    await page.getByText(/只尝试已有的 Grok Build/).waitFor();
    if (width === 1280) {
      await page.getByText(/已开启 · 仅已有判定/).waitFor();
      await page.getByText(/入口审核关闭，仍会检查已有的封禁/).waitFor();
    }
    const link = await page.getByRole("link", { name: /审核分流记录/ }).getAttribute("href");
    await page.goto(new URL(link, base.origin).href);
    const summary = page.getByRole("region", { name: "审核分流汇总" });
    await check(summary, "summary");
    assert.match(await summary.innerText(), /50%/);
    assert.match(await summary.innerText(), /30 条/);
    assert.equal(reads.at(-1).key_id, key.id);
    assert.equal(reads.at(-1).provider_type, "kiro");
    assert.equal(reads.at(-1).review_routes, "true");
    assert.equal(reads.at(-1).source, "all");
    assert.equal(reads.at(-1).progressive, "true");
    assert.ok(Math.abs(Date.now() - Number(reads.at(-1).start_ms) - 86_400_000) < 60_000);
    const gap = page.getByRole("status", { name: "归档缺失" });
    assert.equal(await gap.count(), 0);
    await page.getByRole("button", {name:"全部保留期"}).click();
    await page.waitForURL(url => url.searchParams.get("review_window") === "all");
    const progress = page.locator(".usage-archive-scan");
    await check(progress, "progress");
    assert.match(await progress.textContent(), /1 \/ 3/);
    resume();
    await progress.waitFor({state:"detached"});
    await summary.waitFor();
    await check(gap, "gap");
    assert.match(await gap.innerText(), /5,000 条原始记录/);
    assert.match(await gap.innerText(), /符合当前筛选的数量未知/);
    assert.match(await summary.innerText(), /30 条/);
    assert.equal(scans, 2);
    assert.deepEqual(reads.at(-1), reads.at(-2));
    assert.equal(reads.at(-1).start_ms, undefined);
    const rows = page.locator(".console-usage-table tbody tr[data-harness]");
    const detail = page.getByRole("region", { name: "审核拒绝后的路由" });
    for (const [i, label] of ["Grok Build · 转发完成", "拒绝后未转发", "限额跳过", "Grok Build · 转发未完成", "转发状态未知"].entries()) {
      const row = rows.nth(i);
      assert.ok((await row.innerText()).includes(label), label);
      await row.click();
      await detail.getByText(label, { exact: true }).waitFor();
      if (i === 0 || i === 2) await check(detail, i === 0 ? "sent" : "quota");
      if (i === 0) assert.match(await detail.innerText(), /沿用已确认判定/);
      await page.getByRole("button", { name: "关闭详情" }).first().click();
      await detail.waitFor({ state: "detached" });
    }
    await page.getByRole("button", { name: "下一页" }).first().click();
    await page.waitForURL(url => Number(url.searchParams.get("offset")) > 0);
    await summary.waitFor();
    assert.match(await summary.innerText(), /30 条/);
    const toggle = page.getByRole("button", { name: "审核分流", exact: true });
    await toggle.click();
    await summary.waitFor({ state: "detached" });
    await page.waitForURL(url => !url.searchParams.has("review_routes") && !url.searchParams.has("offset"));
    await gap.waitFor({ state: "detached" });
    await toggle.click();
    await summary.waitFor();
    assert.equal(reads.at(-1).offset, "0");
    assert.equal(reads.at(-1).key_id, key.id);
    assert.ok(reads.at(-1).start_ms, "new drilldowns start at the recent window");
    await page.getByRole("button", {name:"全部保留期"}).click();
    await progress.getByRole("button", {name:"切换为在线数据"}).click();
    await page.waitForURL(url => url.searchParams.get("source") === "hot" || !url.searchParams.has("source"));
    await progress.waitFor({state:"detached"});
    await summary.waitFor();
    const abortAt = scans;
    await page.waitForTimeout(450);
    assert.equal(scans, abortAt, "cancelled reads stop scheduling slices");
    assert.equal(reads.at(-1).source,"hot");
    assert.deepEqual(errors, []);
    console.log("Review routes", width, colorScheme, "passed");
    await ctx.close();
  }
} finally { await browser.close(); }
