// Launch the distributable in isolation. All four private origins are fake.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { boardFixture, verifyBoard, verifyIdleBoard, verifyNarrowBoard } from "./claude-access.fixture.mjs";
import { mappings, saveMappings, verifyMappings, verifyNarrowMappings } from "./model-mappings.fixture.mjs";
import { recoveryFixture, verifyRecovery } from "./usage-recovery.fixture.mjs";
const { chromium } = await import(process.env.PLAYWRIGHT_MODULE ?? "playwright");

const key = {
  id: "kiro-team", name: "研发环境", moderation_enabled: true, kiro_thinking_guard_enabled: true,
  fallback: { enabled: true, graph: null, first_output_timeout_seconds: 10,
    targets: [{ provider_type: "cursor", model: "grok-4.7" }] },
};
const defaults = { models: ["gpt-5.6-sol", "gpt-5.6-terra", "gpt-5.6-luna", "glm-5", "minimax-m2.5"] };
const pool = {
  enabled: true, policy: defaults, defaults, reviewer_id: "review", next_offset: null, checked: 0,
  summary: { candidates: 4, eligible: 2, has_claude: 1, no_credit: 1, unknown: 0, ready: 1, busy: 1, no_model: 0, restricted: 0,
    catalog_ttl_seconds: 180, by_model: { "gpt-5.6-sol": 1, "glm-5": 1 }, selected_model: "gpt-5.6-sol", selected_candidates: 1, model_rank: 1 },
  accounts: ["eligible", "eligible", "has_claude", "no_credit"].map((state, index) => ({
    account_name: "fixture-" + index, state, models: index < 2 ? ["gpt-5.6-sol", "glm-5"] : [], catalog_age_seconds: 3,
    remaining: index === 3 ? 0 : 19.8, blocked_by: index === 1 ? "rpm" : null,
  })),
};
const poolTrace = { summary: pool.summary, model: "gpt-5.6-sol", account_name: "fixture-0", status_code: 200, latency_ms: 1011,
  usage_event_id: "demo-guard", protocol_attempts: [{ attempt: 1, account_name: "fixture-0", model: "gpt-5.6-sol", protocol: "kiro_responses", outcome: "completed", status_code: 200 }] };
const writes = [];
let probeCount = 0;
const board = boardFixture();
const recovery = recoveryFixture();
const peer = createServer(async (req, res) => {
  const path = new URL(req.url, "http://localhost").pathname;
  let body = "";
  for await (const chunk of req) body += chunk;
  if (body) writes.push([path, JSON.parse(body)]);
  let result = {};
  if (path === "/admin/kiro-gateway/accounts") {
    result = { total: 1, accounts: [{ name: "probe-fixture", status: "active", cache: { status: "active" }, balance: { remaining: 17 } }] };
  }
  if (path === "/admin/kiro-gateway/accounts/probe-fixture/probe-model") {
    assert.equal(req.method, "POST");
    assert.ok(JSON.parse(body).model);
    result = { ok: true, model_confirmed: ++probeCount === 2 };
  }
  if (path.startsWith("/admin/kiro-gateway/claude-access")) {
    result = board.respond(new URL(req.url, "http://localhost"), body);
  }
  if (path === "/admin/kiro-gateway/security-brief") {
    const start = Date.parse(new URL(req.url, "http://localhost").searchParams.get("day") + "T00:00:00+08:00");
    result = { tracking_since_ms: start, day_start_ms: start, through_id: 0, counts: [],
      total: 0, offset: 0, limit: 12, events: [] };
  }
  if (path.endsWith("/llm-gateway/usage")) {
    const name = new URL(req.url, "http://localhost").searchParams.get("account_name");
    if (name) result = board.usage(name);
  }
  if (path.endsWith("/review-pool")) {
    if (req.method === "POST") {
      const change = JSON.parse(body);
      assert.deepEqual(change.expected, pool.policy);
      pool.policy = change.policy;
      pool.enabled = change.enabled;
    }
    result = pool;
  }
  if (path.endsWith("/review-pool/refresh")) result = { ...pool, checked: 2 };
  if (path.endsWith("/review-pool/sample")) result = { completed: true, review_outcome: "allow", review_pool: poolTrace, usage_event_id: "demo-guard" };
  if (path.endsWith("/usage/demo-pool")) result = {
    id: "demo-pool", key_name: key.name, provider_type: "kiro", model: "claude-opus-5.5", status_code: 200,
    request_method: "POST", request_url: "/v1/messages",
    routing_diagnostics_json: JSON.stringify({
      content_review: { matched: true, review_id: "a", review_completed: true, review_outcome: "allow", review_model: poolTrace.model, review_pool: poolTrace },
      kiro_thinking_guard: { matched: true, review_id: "b", review_completed: true, review_outcome: "identity_probe", review_model: poolTrace.model,
        review_pool: { ...poolTrace, usage_event_id: "demo-chain" } },
      review_fallback: { trigger: "thinking_guard", reason: "node_opt_in", eligible_nodes: ["approved"], excluded_nodes: ["excluded"] },
    }),
  };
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
            routing_diagnostics_json: { moderation_fallback: { target_provider: "cursor" },
              liftgate: { provider: "liftgate-claude-code", requested_model: model, model: "claude-opus-5-6",
                mapping: { family: "opus", source: "instance", override: false }, approved: false, reason: "review_blocked",
                review: { review_rationale: "测试样例命中内容分类", review_usage_event_id: "demo-pool",
                  review_model: "gpt-5.6-sol", review_policy: "liftgate_content_v1" } } } },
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
  if (path.endsWith("/fallback-services")) result = { ...mappings, liftgate: { ...mappings.liftgate,
    quota: { window: "five_hour", reason: "liftgate_quota_window", reset_ms: Date.now() + 120_000 } } };
  if (path.endsWith("/fallback-model-mappings")) result = saveMappings(body);
  if (path.endsWith("/loop")) result = { enabled: true, interval_seconds: 60, batch_limit: 20 };
  if (path.endsWith("/runs") || path.endsWith("/model-profiles")) result = [];
  if (path.endsWith("/keywords")) result = { keywords: [], stats: { loaded: true, keyword_count: 186, banned_session_count: 1, blocked_requests_total: 203, allowlist_keyword_count: 9 } };
  if (path.endsWith("/banned-sessions")) result = { total: 1, sessions: [{
    id: 1, provider: "kiro", key_name: key.name, matched_keyword: "测试规则", matched_categories: ["示例分类"],
    banned_at_ms: Date.now(), review_status: "completed", review_decision: "keep_banned",
  }] };
  if (path.endsWith("/review")) result = { reviewed: true, banned: true };
  result = recovery.response(new URL(req.url, "http://localhost")) ?? result;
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
  await verifyRecovery(page, address, recovery, shot);
  await page.goto(address + "/usage?usage_id=demo-chain");
  const history = page.getByLabel("账号尝试与模型能力");
  await history.getByText("kiro-alpha").waitFor();
  await history.getByText("目录未列出").waitFor();
  await page.getByText(/回退目标 · cursor/).waitFor();
  await page.getByText(/计划模型（未发送）/).waitFor();
  await page.getByText("查看审核理由").click();
  await page.getByText("测试样例命中内容分类", { exact: true }).waitFor();
  await history.evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  await shot("usage-chain");
  await page.getByRole("button", { name: "查看内容审核 Usage" }).click();
  await page.getByLabel("审核池路由明细").first().waitFor();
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
  await page.getByText(/所有 Key、协议与重试共享每 60 秒 20 次上限/).waitFor();
  await page.locator(".route-record").click();
  await page.getByLabel("请求模型", { exact: true }).fill("claude-sonnet-4-6");
  await page.getByText("已启用", { exact: true }).first().waitFor();
  const sol = page.getByRole("switch", { name: "启用 Sol 末级回退" });
  assert.equal(await sol.isChecked(), false);
  await sol.check();
  await page.getByText("Sol 末级", { exact:true }).waitFor();
  await page.getByText("gpt-5.6-sol · 前序失败且尚未输出").waitFor();
  await page.getByText(/未命中时直接通过规则检查/).first().waitFor();
  assert.deepEqual(await page.locator(".fb-summary-chain > span").allTextContents(),
    ["Kiro 主账号池", "Liftgate（审核通过）", "cursor / grok-4.7", "末级 · gpt-5.6-sol"]);
  await shot("fallback");
  await page.getByLabel("响应头超时秒数").fill("18");
  await page.getByRole("button", { name: "保存路由" }).click();
  await page.getByText("已保存并载入", { exact: false }).waitFor();
  assert.deepEqual(Object.keys(writes.at(-1)[1]), ["fallback"]);
  assert.equal(key.fallback.first_output_timeout_seconds, 18);
  assert.equal(key.fallback.sol_pool_fallback, true);
  await page.getByRole("button", { name: "转换并编辑路由图" }).click();
  await page.locator(".fb-header").waitFor();
  await page.locator(".fb-end").getByText("末级 · gpt-5.6-sol").waitFor();
  await shot("canvas");
  await page.locator(".fb-node").filter({ has: page.locator(".fb-provider-dot.cursor") }).first().click();
  await page.getByText("审核与重试", { exact: true }).click();
  const contentToggle = page.getByLabel("允许不合规内容回退");
  const guardToggle = page.getByLabel("允许 Thinking Guard 回退");
  assert.equal(await contentToggle.isChecked(), false);
  assert.equal(await guardToggle.isChecked(), false);
  await guardToggle.check();
  await shot("review-toggles");
  await page.locator(".fb-review-disclosure summary").click();
  await page.locator(".fb-dialog .fb-review").waitFor();
  await page.locator(".fb-review-disclosure summary").click();
  await page.getByRole("button", { name: "应用到 Key 草稿" }).click();
  assert.equal(writes.length, 2);
  await page.getByRole("button", { name: "保存路由" }).click();
  await page.getByText("已保存并载入", { exact: false }).waitFor();
  assert.deepEqual(key.fallback.targets, []);
  assert.equal(key.fallback.sol_pool_fallback, true);
  assert.equal(key.fallback.graph.stages.length, 2);
  assert.equal(writes.length, 3);
  const cursor = key.fallback.graph.stages.flatMap(stage => stage.nodes).find(node => node.provider_type === "cursor");
  assert.equal(cursor.policy.allow_thinking_guard_fallback, true);
  assert.equal(cursor.policy.allow_moderation_fallback, false);
  await page.goto(address + "/policy/review-pool");
  await page.getByText("fixture-0", { exact: true }).waitFor();
  await shot("review-pool");
  await page.getByRole("button", { name: "核验目录" }).click();
  await page.getByText(/本轮核验 2 份目录/).waitFor();
  await page.getByRole("button", { name: "上移 glm-5" }).click();
  await page.getByRole("button", { name: "保存设置" }).click();
  await page.getByText("审核池设置已保存并完成回读。").waitFor();
  assert.equal(pool.policy.models[2], "glm-5");
  await page.getByRole("button", { name: "运行一次" }).click();
  await page.getByText("查看 Usage ↗").waitFor();
  assert.equal(writes.at(-1)[1], "thinking_guard");
  await page.goto(address + "/usage?usage_id=demo-pool");
  const reviews = page.getByLabel("审核池路由明细");
  await reviews.nth(1).getByText("已排除 · excluded").waitFor();
  assert.equal(await reviews.count(), 2);
  await reviews.first().evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  await shot("pool-usage");
  await reviews.first().getByText("查看审核池 Usage ↗").click();
  await page.getByText("审核调用失败", { exact: true }).first().waitFor();
  await verifyBoard(page, address, board, shot);
  await verifyMappings(page, address, shot);
  async function verifyProbe(confirmed) {
    await page.goto(address + "/kiro/accounts");
    await page.getByText("probe-fixture", { exact: true }).first().click();
    await page.getByRole("button", { name: "执行探测" }).click();
    const notice = page.getByText(confirmed ?
      "上游返回了正文，模型标识与请求一致。" : "上游返回了正文，但未确认实际模型。", { exact: true });
    await notice.waitFor();
    const result = page.locator(".console-account-editor .console-data-row").filter({ hasText: "模型核对" });
    await result.getByText(confirmed ? "已确认" : "未确认", { exact: true }).waitFor();
    await notice.evaluate(el => el.scrollIntoView({ block: "center" }));
    await shot(confirmed ? "mobile-probe-confirmed" : "probe-unconfirmed");
  }
  await verifyProbe(false);
  await page.goto(address);
  await page.emulateMedia({ colorScheme: "dark" });
  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByText("内部审核", { exact: true }).waitFor();
  await shot("mobile");
  await verifyNarrowBoard(page, address, shot);
  await verifyNarrowMappings(page, address, shot);
  await verifyProbe(true);
  assert.equal(probeCount, 2);
  await page.goto(address + "/policy/review-pool");
  await page.getByText("fixture-0", { exact: true }).waitFor();
  await shot("mobile-review-pool");
  await page.goto(address + "/usage?usage_id=demo-pool");
  await reviews.nth(1).getByText("已排除 · excluded").waitFor();
  await reviews.nth(1).evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  await shot("mobile-pool-usage");
  await page.goto(address + "/policy/fallback");
  await page.getByText(/所有 Key、协议与重试共享每 60 秒 20 次上限/).waitFor();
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
  await verifyRecovery(page, address, recovery, shot, true);
  await verifyIdleBoard(browser, address, board);
  await page.clock.install();
  await page.goto(address + "/policy/fallback");
  const notice = page.getByRole("status").filter({ hasText: "5 小时额度耗尽" });
  await notice.waitFor();
  await notice.scrollIntoViewIfNeeded();
  await shot("mobile-window");
  await page.clock.fastForward(121_000);
  await notice.waitFor({ state: "detached" });
  await page.getByText(/所有 Key、协议与重试共享每 60 秒 20 次上限/).waitFor();
  assert.deepEqual(errors, []);
} finally {
  await browser?.close();
  child.kill();
  lines.close();
  peer.closeAllConnections();
  peer.close();
}
