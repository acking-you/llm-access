// Launch the distributable in isolation. All four private origins are fake.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
const { chromium } = await import(process.env.PLAYWRIGHT_MODULE ?? "playwright");

const key = {
  id: "kiro-team", name: "研发环境", moderation_enabled: true, kiro_thinking_guard_enabled: true,
  fallback: { enabled: true, graph: null, first_output_timeout_seconds: 10,
    targets: [{ provider_type: "cursor", model: "grok-4.7" }] },
};
const writes = [];
const peer = createServer(async (req, res) => {
  const path = new URL(req.url, "http://localhost").pathname;
  let body = "";
  for await (const chunk of req) body += chunk;
  if (body) writes.push([path, JSON.parse(body)]);
  let result = {};
  if (path === "/healthz") result = { status: "ok" };
  if (path.endsWith("/usage/demo-guard")) result = {
    id: "demo-guard", key_name: key.name, provider_type: "kiro", model: "claude-opus-5.5", status_code: 200,
    request_method: "POST", request_url: "/v1/messages",
    routing_diagnostics_json: JSON.stringify({ review_failure_kind: "review_kiro_refused", kiro_thinking_guard: {
      matched: true, review_model: "permission-classifier", matched_keywords: ["system prompt"],
      review_attempted: true, review_completed: false, synthetic_response: true,
    } }),
  };
  if (path.endsWith("/usage/demo-chain")) {
    const model = "claude-opus-5.5";
    result = {
      id: "demo-chain", key_name: key.name, provider_type: "kiro", model, mapped_model: "grok-4.7", status_code: 200,
      request_method: "POST", request_url: "/v1/messages",
      routing_diagnostics_json: JSON.stringify({ request_chain: {
        chain_id: "demo", request_usage_event_id: "demo-chain", record_kind: "request", complete: true,
        attempts: [
          { id: "demo-chain", provider_type: "kiro", model, status_code: 400, account_name: "kiro-beta",
            error_message: "model is not available for the routed accounts",
            routing_diagnostics_json: { kiro_cache_routing: { attempts: [
              { selected_account: "kiro-alpha", upstream_model: model, capability: "listed", status_code: 429, exit_reason: "rate_limited" },
              { selected_account: "kiro-beta", upstream_model: model, capability: "not_listed", exit_reason: "model_not_listed" },
            ] } } },
          { id: "demo-next", provider_type: "kiro", mapped_model: "grok-4.7", status_code: 200, output_tokens: 125,
            routing_diagnostics_json: { moderation_fallback: { target_provider: "cursor" } } },
        ],
      } }),
    };
  }
  if (path.endsWith("/usage/metrics")) result = { summary: { total_requests: 1348, ok_requests: 1337, non_ok_requests: 11, failover_request_count: 32 } };
  if (path.endsWith("/cache-stats")) result = { prefix_tree: { resident_tokens: 50218 } };
  if (path.endsWith("/usage-journal/status")) result = { worker: { state: "running" } };
  if (path.endsWith("/review-keys")) result = { selected: { id: "review", name: "内部审核", review_opencode_key_id: null } };
  if (path.endsWith("/keys")) result = { total: 1, keys: [key] };
  if (path.endsWith("/keys/kiro-team")) result = Object.assign(key, JSON.parse(body));
  if (path.endsWith("/fallback-services")) result = { services: [] };
  if (path.endsWith("/loop")) result = { enabled: true, interval_seconds: 60, batch_limit: 20 };
  if (path.endsWith("/runs") || path.endsWith("/model-profiles")) result = [];
  if (path.endsWith("/keywords")) result = { keywords: [], stats: { loaded: true, keyword_count: 186, banned_session_count: 1, blocked_requests_total: 203, allowlist_keyword_count: 9 } };
  if (path.endsWith("/banned-sessions")) result = { total: 1, sessions: [{
    id: 1, provider: "kiro", key_name: key.name, matched_keyword: "测试规则", matched_categories: ["示例分类"],
    banned_at_ms: Date.now(), review_status: "completed", review_decision: "keep_banned",
  }] };
  if (path.endsWith("/review")) result = { reviewed: true, banned: true };
  res.setHeader("content-type", "application/json");
  res.end(JSON.stringify(result));
});
peer.listen(0, "127.0.0.1");
await once(peer, "listening");
const origin = "http://127.0.0.1:" + peer.address().port;
const child = spawn(resolve(process.env.LLM_ACCESS_BIN ?? "../../target/release/llm-access"), ["console", "--port", "0"], {
  cwd: tmpdir(), timeout: 90000, stdio: ["ignore", "pipe", "inherit"],
  env: { PATH: "", LLM_ACCESS_TARGET: origin, AI_REVIEW_TARGET: origin, LLM_ACCESS_MONITOR_TARGET: origin },
});
const exit = once(child, "exit");
const lines = createInterface({ input: child.stdout });
let browser;
try {
  const [address] = await Promise.race([once(lines, "line"), exit.then(() => { throw Error("Console exited"); })]);
  browser = await chromium.launch({ executablePath: process.env.PLAYWRIGHT_EXECUTABLE });
  const page = await browser.newPage({ viewport: { width: 1360, height: 868 }, colorScheme: "light", reducedMotion: "reduce" });
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  page.on("response", response => { if (response.status() >= 400) errors.push(response.url()); });
  page.setDefaultTimeout(6000);
  async function shot(name) {
    await page.evaluate(() => document.fonts.ready);
    const overflow = await page.evaluate(() => [...document.querySelectorAll(".console-page, .console-main, .commandbar, .ops-card, .fb-summary")].filter(el => el.scrollWidth > el.clientWidth + 2).map(el => el.className));
    if (process.env.SHOTS) await page.screenshot({ path: join(process.env.SHOTS, name + ".png") });
    console.log(name, overflow);
    if (overflow.length) errors.push(name + ": " + overflow.join(", "));
  }
  await page.goto(address);
  await page.getByText("内部审核", { exact: true }).waitFor();
  await shot("overview");
  await page.goto(address + "/usage?usage_id=demo-chain");
  const history = page.getByLabel("账号尝试与模型能力");
  await history.getByText("kiro-alpha").waitFor();
  await history.getByText("目录未列出").waitFor();
  await page.getByText(/回退目标 · cursor/).waitFor();
  await history.evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  await shot("usage-chain");
  await page.goto(address + "/usage?usage_id=demo-guard");
  await page.getByText("审核失败，返回预设回复", { exact: true }).first().waitFor();
  await page.getByText("审核调用失败", { exact: true }).first().waitFor();
  await page.goto(address + "/policy/moderation");
  await page.getByText("测试规则").click();
  await page.getByText("判定依据").waitFor();
  await shot("review");
  await page.getByLabel("本次判定备注").fill("模拟复核");
  await page.getByRole("button", { name: "维持封禁" }).click();
  await page.getByText("判定依据").waitFor({ state: "hidden" });
  assert.equal(writes.at(-1)[1].note, "模拟复核");
  await page.goto(address + "/policy/ai-review");
  await page.getByText("循环运行中").waitFor();
  await shot("ai");
  await page.goto(address + "/policy/fallback");
  await page.locator(".route-record").click();
  await page.getByLabel("请求模型", { exact: true }).fill("claude-sonnet-4-6");
  await page.getByText("已启用", { exact: true }).first().waitFor();
  await shot("fallback");
  await page.getByLabel("响应头超时秒数").fill("18");
  await page.getByRole("button", { name: "保存路由" }).click();
  await page.getByText("已保存并载入", { exact: false }).waitFor();
  assert.deepEqual(Object.keys(writes.at(-1)[1]), ["fallback"]);
  assert.equal(key.fallback.first_output_timeout_seconds, 18);
  await page.getByRole("button", { name: "转换并编辑路由图" }).click();
  await page.locator(".fb-header").waitFor();
  await shot("canvas");
  await page.locator(".fb-review-disclosure summary").click();
  await page.locator(".fb-dialog .fb-review").waitFor();
  await page.locator(".fb-review-disclosure summary").click();
  await page.getByRole("button", { name: "应用到 Key 草稿" }).click();
  assert.equal(writes.length, 2);
  await page.getByRole("button", { name: "保存路由" }).click();
  await page.getByText("已保存并载入", { exact: false }).waitFor();
  assert.deepEqual(key.fallback.targets, []);
  assert.equal(key.fallback.graph.stages.length, 2);
  assert.equal(writes.length, 3);
  await page.goto(address);
  await page.emulateMedia({ colorScheme: "dark" });
  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByText("内部审核", { exact: true }).waitFor();
  await shot("mobile");
  await page.goto(address + "/policy/fallback");
  await page.locator(".route-record").click();
  await page.getByLabel("请求模型", { exact: true }).waitFor();
  await shot("mobile-fallback");
  await page.getByRole("button", { name: "打开编排画布" }).click();
  await page.locator(".fb-header").waitFor();
  await shot("mobile-canvas");
  await page.goto(address + "/policy/ai-review");
  await page.getByText("循环运行中").waitFor();
  await shot("mobile-ai");
  await page.goto(address + "/policy/moderation");
  await page.getByText("测试规则").waitFor();
  await shot("mobile-review");
  await page.goto(address + "/usage?usage_id=demo-chain");
  await history.getByText("kiro-beta").waitFor();
  await history.evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  await shot("mobile-usage-chain");
  assert.deepEqual(errors, []);
} finally {
  await browser?.close();
  child.kill();
  lines.close();
  peer.closeAllConnections();
  peer.close();
}
