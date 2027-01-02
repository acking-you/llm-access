// Start a local console or dev server, then set CONSOLE_ORIGIN. Every API
// route is intercepted. No credentials, live usage data or model calls.
import assert from "node:assert/strict";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";

const { chromium } = await import(process.env.PLAYWRIGHT_MODULE ?? "playwright");
const base = new URL(process.env.CONSOLE_ORIGIN);
assert.equal(base.protocol, "http:");
assert.equal(base.hostname, "127.0.0.1");
const time = Date.UTC(2026, 11, 20, 7, 33, 10);
const sig = "c740bc8276a8fc920203e766";
const groups = [54, 12, 7, 5, 3, 2].map((request_count, i) => ({
  signature: i ? "02c58a028" + i + "ad3f172ee386da" : sig,
  ...(i ? {} : {blocked_count:50,no_equivalent_count:42,collision_count:5,schema_count:2}),
  request_count, last_seen_ms: time - (i + 1) * 163000,
  tool_count: 7 + 4 * i, example_event_id: "example-" + i,
}));
const totalUnknown = groups.reduce((sum, g) => sum + g.request_count, 0);
const known = ["codex", "claude-code", "unknown", "opencode", "omp", "pi", "dsh", "unknown", "no_tools", "internal", "legacy", "unavailable"];
function request(id, index, group) {
  const harness = { id, reason: id === "unknown" ? "no_match" : "tool_signature", tool_count: group?.tool_count ?? 14,
    signature: group?.signature ?? "b9b91bf685e4cdd714bf1c43" };
  if (id === "codex") Object.assign(harness, { base_blocks: 1, identity_blocks: 1, developer_blocks: 1, skill_blocks: 1, bytes_before: 18957, bytes_after: 2810,
    kiro_tools: { version: 1, declared: 14, mapped: 1, restored: 2, failure: null,
      bindings: [{source: "exec_command", target: "run_command", history: 3, restored: 2, arguments: [["cmd", "command"], ["workdir", "cwd"]]}],
      skipped: { no_equivalent: 13 } },
    reason: "tool_shape", shape: {candidate:"codex",matched:5,strong:2,considered:8,runner_up:1} });
  const blocked = id === "unknown" && index !== 7;
  if (id === "claude-code") harness.kiro_tools = {
    version: 1, declared: 14, mapped: 2, restored: 0, failure: "argument_shape",
    bindings: [
      {source:"Read",target:"read_file",history:2,arguments:[["file_path","path"]]},
      {source:"Write",target:"fs_write",history:0,arguments:[["file_path","path"],["content","text"]]},
    ], skipped:{no_equivalent:12},
  };
  if (id === "unknown") harness.unknown_policy = blocked
    ? { source: "system", blocked: true, kiro_mapping: "collision", kiro_blocker: {position:2, category:"shell"},
        kiro_checks:{checked:7,compatible:4,issues:[
          {position:2,category:"shell",reason:"target_collision",shape:"command"},
          {position:3,category:"read",reason:"parameter_collision",shape:"multiple_paths",
            contract:{signature:"6629b4ebfdd14cc826daa1bf",fields:4,required:1,required_paths:1}},
          {position:6,category:"other",reason:"no_equivalent",shape:"query"},
        ]} }
    : { source: "instructions", blocked: false, kiro_mapping: "complete" };
  if (id === "unknown" && !blocked) Object.assign(harness, {
    tool_count: 1, signature: "84e82dfcac108493298ffa17",
    kiro_tools: {version: 1, declared: 1, mapped: 1, restored: 1, skipped: {},
      bindings: [{source:"Write",target:"fs_write",arguments:[["file_path","path"],["content","text"]],history:1,restored:1}]},
  });
  if (["no_tools", "internal", "unavailable"].includes(id)) Object.assign(harness, { tool_count: 0, signature: null });
  const endpoint = index % 2 ? "/v1/messages" : "/v1/responses";
  const status_code = blocked ? 403 : index === 4 ? 429 : id === "claude-code" ? 502 : 200;
  return {
    id: "usage-sample-" + String(index + 1).padStart(3, "0"), key_name: index % 2 ? "开发环境" : "应用服务",
    account_name: index === 1 ? "a-long-nonprivate-fixture-account" : "team-" + (index % 5 + 1),
    key_id: "key-sample", provider_type: "kiro",
    model: index % 2 ? "claude-sonnet-5-5" : "claude-opus-5-6",
    created_at: time - 23000 * index, endpoint, request_method: "POST", request_url: endpoint,
    latency_ms: 1281 + index * 137, first_sse_write_ms: 408, stream_completed_cleanly: true,
    stream_finish_ms: 1220, final_event_type: "message_stop", bytes_streamed: 2048,
    same_account_retry_count: index === 1 ? 2 : 0, same_account_retry_delay_ms: 12345,
    quota_failover_count: index === 1 ? 2 : 0,
    status_code, input_uncached_tokens: 652, input_cached_tokens: 119321, output_tokens: 924,
    billable_tokens: 4897, credit_usage: 1.32,
    ...(blocked ? {
      usage_missing: true, credit_usage_missing: true, account_name: null,
      input_uncached_tokens: 0, input_cached_tokens: 0, output_tokens: 0, billable_tokens: 0,
      credit_usage: 0, latency_ms: 3, first_sse_write_ms: null, stream_completed_cleanly: null,
      stream_finish_ms: null, final_event_type: null, bytes_streamed: 0, error_class: "unknown_harness_with_system",
    } : {}),
    routing_diagnostics_json: JSON.stringify(id === "legacy" ? {} : {
      harness,
      ...(id === "codex" ? { kiro_size_recovery: {
        reason: "inference_too_large", action: "retry", removed_images: 4, before_bytes: 7300000, after_bytes: 4380000,
        history_images: 6, current_images: 4,
      }, protocol_attempts: [{
        protocol: "kiro_responses", account_name: "team-2", model: "claude-opus-5.6", status_code: 400, request_bytes: 7300000,
      }, {
        request_bytes: 4380000,
        protocol: "kiro_responses", account_name: "team-2", model: "claude-opus-5.6", status_code: 200,
        response_terminal: { event: "failed", status: "failed", error: "null", result: "upstream_error", calls: 1 },
      }, {
        protocol: "kiro_responses", account_name: "team-1", model: "claude-opus-5.6", status_code: 200,
        model_receipt: {status:"different", reported:"claude-sonnet-5.6"},
        response_terminal: { event: "completed", status: "requires_action", item_status: "completed", error: "null", result: "tools", calls: 2 },
      }] } : {}),
    }),
  };
}

const browser = await chromium.launch({
  headless: true, executablePath: process.env.CHROME_BIN || undefined,
});
if (process.env.SHOTS) await mkdir(process.env.SHOTS, { recursive: true });
const errors = [];
try {
  for (const [width, height, colorScheme] of [[1600, 1000, "light"], [390, 844, "light"], [1280, 880, "dark"]]) {
    const context = await browser.newContext({ viewport: { width, height }, colorScheme, reducedMotion: "reduce" });
    const page = await context.newPage();
    const params = [];
    const suggestions = [];
    const rows = new Map();
    let custom = false;
    page.setDefaultTimeout(9000);
    page.on("pageerror", e => errors.push(e.message));
    page.on("console", m => { if (m.type() === "error") errors.push(m.text().slice(0, 150)); });
    await context.route("**/*", async route => {
      const url = new URL(route.request().url());
      if (url.origin !== base.origin) return route.abort();
      const path = url.pathname;
      if (!/^\/(admin\/|api\/|healthz|version)/.test(path)) return route.continue();
      let json = {};
      if (path.endsWith("/usage")) {
        const query = Object.fromEntries(url.searchParams);
        params.push(query);
        const offset = Number(query.offset) || 0;
        const group = groups.find(item => item.signature === query.harness_signature);
        const unknown = query.harness === "unknown";
        const total = unknown ? group?.request_count ?? totalUnknown : query.harness ? 1 : known.length;
        const events = Array.from({ length: Math.min(total - offset, Number(query.limit)) }, (_, i) => {
          const id = query.harness || known[i];
          const item = request(id, offset + i, id === "unknown" ? group ?? groups[0] : undefined);
          if (custom && i === 7) {
            const {harness} = JSON.parse(item.routing_diagnostics_json);
            harness.tool_count = 20;
            Object.assign(harness.unknown_policy, {kiro_mapping: "custom", kiro_custom:18});
            Object.assign(harness.kiro_tools, {declared:20, mapped:2, custom:18, custom_restored:1});
            harness.kiro_tools.bindings.push({source:"readFile",target:"read_file",arguments:[]});
            Object.assign(harness,{base_blocks:1,bytes_before:780,bytes_after:121,
              rewrite:{version:2,path:"/instructions",model:"requested",before:780,after:121}});
            item.harness_prompt = "Requested model: requested\nFollow project rules and respect user permissions.";
            item.routing_diagnostics_json = JSON.stringify({harness});
          }
          rows.set(item.id, item);
          return item;
        });
        json = { events, total, offset, current_rpm: 16, current_in_flight: 3, retention_days: 7,
          totals: { event_count: total, input_uncached_tokens: 5015, input_cached_tokens: 87331, output_tokens: 4853, billable_tokens: 97199, credit_total: 31.84 },
          unknown_harnesses: unknown && !group ? groups : [] };
      } else if (path.endsWith("/usage/filter-options")) {
        suggestions.push(Object.fromEntries(url.searchParams));
        json = { models: ["fixture-model"], accounts: ["fixture-account"], endpoints: [] };
      } else if (path.includes("/usage/")) {
        const id = path.split("/").at(-1);
        const group = groups.find(g => g.example_event_id === id);
        json = group ? { ...request("unknown", 5, group), id, payload_deferred: true } : rows.get(id) ?? {};
      }
      await route.fulfill({ json });
    });

    const bar = page.locator(".usage-harness-bar");
    const table = page.locator(".console-usage-table");
    async function shot(name, locator = bar) {
      await locator.evaluate(element => element.scrollIntoView({ block: "start" }));
      await page.evaluate(async () => {
        await document.fonts.ready;
        await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
      });
      const overflow = await page.evaluate(() => {
        const selector = ".console-usage-page, .usage-harness-bar, .usage-harness-controls, .harness-sources, .harness-sources li, .usage-harness-detail, .harness-fingerprint, .usage-protocol, .usage-protocol-target, .harness-tools, .harness-binding, .harness-binding-args";
        const elements = document.querySelectorAll(innerWidth > 680 ? selector :
          selector + ", .console-usage-table-wrap, .console-usage-table, .console-usage-table tr[data-harness], .console-usage-table td");
        return [...elements].filter(e => e.scrollWidth > e.clientWidth + 2 || e.getBoundingClientRect().right > innerWidth + 2)
          .map(e => [e.className, e.scrollWidth, e.clientWidth]);
      });
      assert.deepEqual(overflow, [], name + " at " + width + "px " + JSON.stringify(overflow));
      if (process.env.SHOTS) await page.screenshot({ path: join(process.env.SHOTS, name + "-" + width + ".png"), animations: "disabled" });
    }
    await page.goto(base.origin + "/console/usage?source=all");
    await table.locator('tr[data-harness="unknown"]').first().waitFor();
    assert.equal(await table.locator('tr[data-harness="unknown"]').count(), 2);
    const denied = table.locator('tr[data-harness="unknown"]').first();
    assert.match(await denied.textContent(), /未调用模型.*未计费/);
    assert.doesNotMatch(await denied.textContent(), /billable|missing/);
    assert.equal(await table.locator(".usage-harness-badge img").count(), 6);
    await page.waitForFunction(() => [...document.querySelectorAll(".usage-harness-badge img")].every(img => img.complete && img.naturalWidth > 0));
    if (width > 680) {
      const layout = await table.evaluate(el => {
        const wrap = el.parentElement;
        const header = el.querySelector("th");
        const row = el.querySelector('tr[data-harness="unknown"] td');
        const left = wrap.getBoundingClientRect().left;
        const spills = [...el.querySelectorAll("th, tr[data-harness] td")]
          .filter(cell => cell.scrollWidth > cell.clientWidth + 2)
          .map(cell => cell.dataset.label || cell.textContent);
        wrap.scrollLeft = wrap.scrollWidth;
        wrap.scrollTop = 60;
        const offset = cell => Math.abs(cell.getBoundingClientRect().left - left);
        const result = {
          spills,
          overflow: wrap.scrollWidth - wrap.clientWidth,
          clientOffset: Math.max(offset(header), offset(row)),
          headerOffset: Math.abs(header.getBoundingClientRect().top - wrap.getBoundingClientRect().top),
        };
        wrap.scrollLeft = wrap.scrollTop = 0;
        return result;
      });
      assert.deepEqual(layout.spills, [], "cell contents fit at " + width);
      if (width >= 1280) assert.ok(layout.overflow <= 2, "all nine columns fit at " + width);
      assert.ok(layout.clientOffset <= 2 && layout.headerOffset <= 2, JSON.stringify(layout));
    }
    await shot("clients");
    const toggle = bar.getByRole("button", { name: /本页工具映射 3 条/ });
    await toggle.click();
    const grouped = bar.getByLabel("本页工具映射汇总");
    assert.match(await grouped.textContent(), /Claude Code.*映射声明 2 \/ 14.*还原异常 1 条.*Codex.*还原调用 2 次/);
    assert.match(await grouped.textContent(), /未识别.*映射声明 1 \/ 1/);
    await shot("tool-overview");
    await grouped.getByRole("button", { name:"查看异常" }).click();
    await page.locator(".harness-tools-error").waitFor();
    assert.match(await page.locator(".harness-tools-error").textContent(), /参数与客户端声明不符/);
    await shot("tool-error", page.locator(".harness-tools"));
    await page.getByRole("button", { name: "关闭详情" }).click();
    await toggle.click();
    await table.locator('tr[data-harness="unknown"] .usage-harness-badge').last().click();
    const allowed = page.locator(".usage-harness-detail");
    await allowed.getByText("工具映射放行").waitFor();
    assert.match(await allowed.textContent(), /未识别.*1 \/ 1 个工具.*常规审核.*已还原 1 次调用.*Write→fs_write/s);
    assert.equal(await allowed.locator(".harness-compare").count(), 0);
    await shot("tool-admission", allowed);
    await page.getByRole("button", { name: "关闭详情" }).click();
    const badge = table.locator('tr[data-harness="codex"] .usage-harness-badge');
    await badge.click();
    const detail = page.locator(".usage-harness-detail");
    await detail.locator('.harness-compare[data-impact="less"]').waitFor();
    assert.match(await detail.locator(".harness-compare-title").textContent(), /−.*85\.2%/);
    assert.match(await detail.textContent(), /Skill/);
    assert.match(await detail.textContent(), /已清理 1 处独立的客户端身份声明/);
    assert.match(await detail.getByLabel("工具参数匹配").textContent(), /直接声明的工具命中 5 \/ 8.*强匹配 2.*其他客户端最多命中 1/);
    await shot("optimized", detail.locator("xpath=ancestor::aside"));
    const tools = detail.getByLabel("Kiro 工具映射");
    assert.match(await tools.textContent(), /已映射 1 \/ 14.*已还原 2 次调用.*exec_command→run_command.*历史 3 次 · 还原 2 次/);
    assert.match(await tools.textContent(), /cmd → command.*workdir → cwd.*保留原样 13 个/);
    await shot("tool-map", tools);
    const receipt = page.getByText("模型不同 · 上游回报 claude-sonnet-5.6");
    await receipt.scrollIntoViewIfNeeded({ timeout: 5000 });
    const sends = page.locator(".usage-protocol").filter({ has: receipt });
    assert.match(await sends.textContent(), /上游返回错误.*未放行 1 个工具调用.*response.failed.*HTTP 200.*工具参数通过协议校验.*2 个工具调用.*response.completed/s);
    assert.match(await sends.textContent(), /工具交接 \(requires_action\)/);
    assert.match(await sends.getByLabel("上游请求体积").textContent(), /移除 4 张历史图片.*保留当前轮附件/);
    assert.match(await sends.getByLabel("上游请求体积").textContent(), /历史图片剩余 2 张，当前轮 4 张全部保留/);
    assert.equal(await sends.getByText(/^请求体 /).count(), 2);
    await shot("model-receipt", page.locator(".usage-protocol").filter({ has: receipt }));
    assert.ok(await receipt.evaluate(el => el.getBoundingClientRect().bottom <= innerHeight));
    await page.getByRole("button", { name: "关闭详情" }).click();
    await bar.locator(".harness-watch").click();
    const overview = page.getByLabel("未知来源汇总");
    await overview.getByText(/83 条请求/).waitFor();
    assert.equal(params.at(-1).source, "all");
    await overview.getByText("无等价工具 42").waitFor();
    await shot("unknown");
    await overview.getByText("查看全部 6 组").click();
    assert.equal(await overview.locator("li").count(), 6);
    await overview.getByRole("button", { name: "代表请求" }).first().click();
    await detail.getByText(/不套用客户端优化/).waitFor();
    assert.match(await detail.textContent(), /第 2 个工具（命令执行）.*名称冲突.*未调用上游，未封禁会话/);
    const checks = detail.getByLabel("工具兼容性检查");
    await checks.getByText("已检查 7 / 7").waitFor();
    assert.equal(await checks.locator("li").count(),3);
    await checks.getByText("多个路径字段").waitFor();
    await checks.getByText("参数 4 · 必填 1 · 必填路径 1").waitFor();
    await checks.getByText("6629b4ebfdd14cc826daa1bf").waitFor();
    assert.equal(await detail.getByLabel("Kiro 工具映射").count(), 0);
    assert.doesNotMatch(await detail.locator("xpath=ancestor::aside").textContent(), /加载完整报文|Token usage 缺失|Credit 缺失/);
    assert.match(await detail.textContent(), new RegExp(sig));
    await shot("example", detail.locator("xpath=ancestor::aside"));
    await detail.getByRole("button", { name: "筛选同类请求" }).click();
    await detail.waitFor({ state: "detached" });
    await bar.getByLabel("取消指纹筛选").waitFor();
    assert.equal(new URL(page.url()).searchParams.get("usage_id"), null);
    await bar.getByLabel("取消指纹筛选").click();
    await overview.waitFor();
    await Promise.all([
      page.waitForResponse(response => response.url().includes("usage?") && response.url().includes(sig)),
      overview.getByText("筛选同类").first().click(),
    ]);
    await bar.getByLabel("取消指纹筛选").waitFor();
    assert.equal(new URL(page.url()).searchParams.get("harness_signature"), sig);
    await page.reload();
    await bar.getByLabel("取消指纹筛选").waitFor();
    await table.locator('tr[data-harness="unknown"]').first().waitFor();
    assert.equal(params.at(-1).harness_signature, sig);
    const nextId = "usage-sample-" + String(Number(params.at(-1).limit) + 1).padStart(3, "0");
    await page.getByRole("button", { name: "下一页" }).click();
    await table.getByText(nextId, { exact: true }).waitFor();
    assert.ok(Number(params.at(-1).offset) > 0);
    await bar.getByLabel("取消指纹筛选").click();
    await overview.waitFor();
    assert.equal(params.at(-1).offset, "0");
    await bar.getByLabel("客户端 Harness").selectOption("no_tools");
    await table.locator('tr[data-harness="no_tools"]').waitFor();
    assert.equal(params.at(-1).harness_signature, undefined);
    await page.getByRole("button", { name: "重置", exact: true }).click();
    await table.locator('tr[data-harness="codex"]').waitFor();
    assert.equal(params.at(-1).harness, undefined);
    assert.equal(suggestions.length, 0, "browsing logs must not start an archive autocomplete scan");
    const windowQuery = new URLSearchParams({
      source: "all", harness: "unknown", harness_signature: sig,
      start: "2026-10-20T00:00:00", end: "2026-10-21T00:00:00",
    });
    await page.goto(base.origin + "/console/usage?" + windowQuery);
    await table.locator('tr[data-harness="unknown"]').first().waitFor();
    assert.equal(suggestions.length, 0);
    const scope = params.at(-1);
    assert.ok(Number(scope.start_ms) < Number(scope.end_ms));
    const model = page.locator("input[list=usage-models]");
    await model.focus();
    await page.locator('#usage-models option[value="fixture-model"]').waitFor({ state: "attached" });
    assert.equal(suggestions.length, 1);
    for (const key of ["start_ms", "end_ms", "source", "harness", "harness_signature"]) {
      assert.equal(suggestions[0][key], scope[key]);
    }
    await page.locator("input[list=usage-accounts]").focus();
    await page.locator('#usage-accounts option[value="fixture-account"]').waitFor({ state: "attached" });
    await bar.getByLabel("取消指纹筛选").click();
    await overview.waitFor();
    assert.equal(await page.locator('#usage-accounts option[value="fixture-account"]').count(), 0);
    assert.equal(suggestions.length, 1);
    custom = true;
    await page.goto(base.origin + "/console/usage?source=all");
    const clientRow = table.locator('tr[data-harness="unknown"]').filter({hasText:"自定义工具放行"});
    await clientRow.locator(".usage-harness-badge").click();
    await allowed.getByText(/整份目录已校验/).waitFor();
    assert.match(await allowed.textContent(), /未识别.*自定义工具 18 个.*已还原 2 次调用.*自定义调用已校验 1 次/s);
    await allowed.locator(".harness-compare").waitFor();
    assert.match(await allowed.locator(".harness-compare-title").textContent(), /通用首块模板/);
    assert.match(await allowed.locator(".harness-template pre").textContent(), /Requested model: requested/);
    assert.doesNotMatch(await allowed.textContent(), /不套用客户端优化/);
    await shot("custom", allowed);
    console.log("ok", width, colorScheme, "list, summary, example, inspector, signature deep link, pagination, reset");
    await context.close();
  }
} finally {
  await browser.close();
}
assert.deepEqual(errors, []);
