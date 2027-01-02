import assert from "node:assert/strict";
import test from "node:test";
import { catalogSources, catalogDiscovery, kiroHistorySkip, kiroSwitchPlan, kiroToolPolicy, nativeCatalogDecision } from "../src/console/usage-chain.ts";

test("主池工具跳过只作用于本层，不能掩盖后续真实推理或暴露错误文本", () => {
  const skip = { version: 1, action: "skip", reason: "history", sent: false, declared: 3 };
  const row = {kiro_tool_policy:skip,protocol_attempts:[]};
  assert.deepEqual(kiroToolPolicy(row), { skipped:true,reason:"历史调用与本轮工具声明不一致" });
  assert.equal(kiroHistorySkip(row), false);
  assert.equal(kiroToolPolicy({...row, protocol_attempts:[{status_code:200}]}), undefined);
  assert.equal(kiroToolPolicy({...row, request_chain:{record_kind:"request"}}), undefined);
  assert.equal(kiroToolPolicy({...row,kiro_tool_policy:{...skip,sent:true}}), undefined);
  assert.doesNotMatch(kiroToolPolicy({kiro_tool_policy:{...skip,reason:"private-text"}}).reason,/private-text/);
  const plan={version:1,action:"compiled",declared:6,builtin:2,mcp:2,hosted:1,excluded:1,history_only:2};
  assert.deepEqual(kiroToolPolicy({kiro_tool_policy:plan}), {skipped:false,declared:6,builtin:2,mcp:2,hosted:1,excluded:1,history:2});
  for(const edit of [{mcp:3},{hosted:-1},{history_only:1024},{excluded:null}]) {
    assert.equal(kiroToolPolicy({kiro_tool_policy:{...plan,...edit}}), undefined);
  }
});

test("目录来源只汇总同一轮的候选，不推算历史空值，不混淆目录命中与推理可用", () => {
  const row = {candidates: 250, live: 9, from_valkey: 125, from_postgres: 114, unknown: 1, runtime_ready: 240, refresh_due: 2};
  const view = catalogSources(row);
  assert.equal(view.known, 248);
  assert.equal(view.ready, 240);
  assert.deepEqual(view.segments.map(item => item.count), [9, 125, 114, 1, 1]);
  for (const patch of [{unknown: -1}, {live: null}, {runtime_ready: 249}, {candidates: 200}]) {
    assert.equal(catalogSources({...row, ...patch}), undefined);
  }
  assert.equal(catalogSources(undefined), undefined);
});
import { grokBalance, loadRequestChain, requestChainIds, requestChainOutcome, requestChainRole, usageDiagnostics, usagePermalink } from "../src/console/usage-chain.ts";
const attempt = (n, status, extra = {}) => ({ provider_type: "kiro", id: `usage-${n}`, model: n ? "fallback-model" : "gpt", status_code: status, routing_diagnostics_json: { request_chain: { chain_id: "chain", attempt: n }, ...(n ? { moderation_fallback_chain: { attempt: n, target_count: 3 } } : {}) }, ...extra });

test("only confirmed Grok balance decisions distinguish real requests from local skips", () => {
  const view = (state, sent, status = 402) => grokBalance({ grok_balance: { state, sent_to_upstream: sent, retry_after_seconds: 91 } }, status);
  assert.equal(view("exhausted", true).skipped, false);
  assert.match(view("cached", false).detail, /未请求 Grok.*91 秒/);
  for (const state of ["snapshot", "checking"]) {
    assert.equal(view(state, false).skipped, true);
    assert.doesNotMatch(view(state, false).detail, /91/);
  }
  assert.equal(grokBalance({}, 402), null);
  assert.match(grokBalance({ grok_balance: { state: "snapshot", sent_to_upstream: false, managed_service_contacted: false } }, 402).detail, /未转交/);
  assert.equal(view("exhausted", false), null);
  assert.equal(view("cached", true), null);
  assert.equal(view("cached", false, 200), null);
  assert.equal(view("unknown", false), null);
});

test("main-chain 503 is pending until the linked fallback result is known", () => {
  const first = attempt(0, 503);
  assert.equal(requestChainOutcome([first]).tone, "warning");
  const final = requestChainOutcome([attempt(1, 200), first]);
  assert.equal(final.tone, "success");
  assert.equal(final.eventId, "usage-1");
  assert.match(final.label, /Fallback 已完成/);
  assert.equal(requestChainRole(first), "Kiro 主链尝试");
  assert.equal(requestChainRole(attempt(2, 503)), "独立模型链 · 第 2 个目标");
});

test("only the final configured target or grouped account/model exhaustion proves failure", () => {
  assert.equal(requestChainOutcome([attempt(1, 503)]).tone, "warning");
  assert.equal(requestChainOutcome([attempt(3, 429)]).tone, "danger");
  const grouped = attempt(2, 429);
  grouped.routing_diagnostics_json.moderation_fallback_chain.account_model_chain = ["gemini", "claude"];
  assert.equal(requestChainOutcome([attempt(0, 503), grouped]).tone, "danger");
  assert.equal(requestChainOutcome([attempt(3, 499)]).tone, "warning");
});

test("partial or failed HTTP-200 streams are not presented as successful requests", () => {
  for (const extra of [{ error_message: "stream failed" }, { downstream_disconnect: true }, { stream_completed_cleanly: false }]) {
    assert.notEqual(requestChainOutcome([attempt(1, 200, extra)]).tone, "success");
  }
  assert.equal(requestChainOutcome([attempt(0, 200)]).tone, "success");
  assert.equal(requestChainOutcome([attempt(3, 200, { stream_completed_cleanly: false, error_message: "stream failed" })]).tone, "danger");
});

test("permalinks preserve exact IDs and bad diagnostics or missing IDs remain safe", () => {
  const id = "usage / ? & 中文";
  assert.equal(new URL(usagePermalink("http://localhost:19191", id)).searchParams.get("usage_id"), id);
  assert.deepEqual(requestChainIds({ attempt_usage_event_ids: ["one", null, "", "one", "two"] }), ["one", "two"]);
  for (const input of [undefined, "{", "[]", "null", true]) assert.deepEqual(usageDiagnostics({ routing_diagnostics_json: input }), {});
  assert.equal(requestChainOutcome([]).tone, "warning");
  assert.equal(requestChainRole({}), "");
});

test("provider-side Usage is not mislabeled as the Kiro primary attempt", () => {
  const row = attempt(1, 200);
  row.routing_diagnostics_json = { request_chain: { chain_id: "chain", attempt: 1 }, special_request_type: "kiro_key_fallback_provider" };
  assert.equal(requestChainRole(row), "独立模型链 · Provider 内部调用");
});

test("long primary chains follow each successor once and retain the request owner", async () => {
  const row = n => ({ id: `p${n}`, status_code: n === 14 ? 200 : 503, routing_diagnostics_json: { request_chain: { chain_id: "c", request_usage_event_id: "p0", attempt: n, previous_usage_event_id: n ? `p${n-1}` : null, attempt_usage_event_ids: [`p${n}`, `p${n+1}`, "unused"] } } });
  const calls = [];
  const first = row(0);
  const rows = await loadRequestChain(first.routing_diagnostics_json.request_chain, first, async id => {
    calls.push(id);
    const n = Number(id.slice(1));
    if (!Number.isFinite(n) || n > 14) throw new Error("unexecuted");
    return row(n);
  });
  assert.equal(rows.length, 15);
  assert.equal(new Set(calls).size, calls.length);
  assert.ok(!calls.includes("p0"), "full request is already loaded");
  assert.equal(requestChainOutcome(rows).eventId, "p14");
  assert.equal(requestChainIds({ attempt_usage_event_ids: Array.from({length: 14}, (_,n) => `p${n}`) }).length, 14);
});


test("complete request exposes embedded attempts without fetching nonexistent Usage rows", async () => {
  const row = { id: "root", status_code: 200, mapped_model: "gpt", routing_diagnostics_json: { request_chain: { chain_id: "c", record_kind: "request", complete: true, request_usage_event_id: "root", attempts: [attempt(0, 401), attempt(1, 200)] } } };
  const chain = row.routing_diagnostics_json.request_chain;
  const rows = await loadRequestChain(chain, row, async () => { assert.fail("embedded attempts must not be fetched"); });
  assert.equal(rows.length, 1);
  assert.equal(requestChainOutcome(rows).tone, "success");
  assert.equal(requestChainOutcome(rows).eventId, "root");
  assert.equal(requestChainOutcome([{ ...row, status_code: 503 }]).tone, "danger");
  assert.match(requestChainOutcome([{ ...row, status_code: 499 }]).label, /中断/);
  const provider = { ...attempt(1, 200), id: "provider" };
  const calls = [];
  const fromProvider = await loadRequestChain({ chain_id: "c", request_usage_event_id: "root", attempt_usage_event_ids: ["root", "not-an-event"] }, provider, async id => { calls.push(id); return row; });
  assert.deepEqual(calls, ["root"]);
  assert.equal(requestChainOutcome(fromProvider).eventId, "root");
});


test("Kiro request chains identify the native pool and incomplete outcomes", () => {
  const row = { ...attempt(0, 502), provider_type: "kiro" };
  assert.equal(requestChainRole(row), "Kiro 主链尝试");
  assert.equal(requestChainRole({ ...row, provider_type: undefined, routing_diagnostics_json: { ...row.routing_diagnostics_json, kiro_key_route: { mode: "native_pool" } } }), "Kiro 主链尝试");
  const incomplete = { ...row, status_code: 200, stream_completed_cleanly: false, routing_diagnostics_json: { request_chain: { chain_id: "c", record_kind: "request", attempts: [row] } } };
  assert.equal(requestChainOutcome([incomplete]).tone, "danger");
});

test("original Usage links prefer the persisted owner across flat and nested provider traces", async () => {
  const { originalUsageId, usageRequestedModel } = await import("../src/console/usage-chain.ts");
  const chain = { chain_id: "c", request_usage_event_id: "original", record_kind: "request", attempts: [] };
  for (const fallback of [{ source_usage_event_id: "attempt", request_chain: chain }, { trace: { source_usage_event_id: "attempt", request_chain: chain } }]) {
    assert.equal(originalUsageId({ id: "provider", routing_diagnostics_json: { moderation_fallback: fallback } }), "original");
  }
  assert.equal(originalUsageId({ id: "provider", routing_diagnostics_json: { request_chain: chain, moderation_fallback: { source_usage_event_id: "not-persisted" } } }), "original");
  assert.equal(originalUsageId({ id: "provider", routing_diagnostics_json: { moderation_fallback: { source_usage_event_id: "legacy-source" } } }), "legacy-source");
  const root = { id: "original", model: "claude-user-alias", mapped_model: "grok-4.7", routing_diagnostics_json: { request_chain: chain, requested_model: "grok-4.7" } };
  assert.equal(originalUsageId(root), root.id);
  assert.equal(usageRequestedModel(root), "claude-user-alias");
  assert.equal(usageRequestedModel({ model: "claude-effective", routing_diagnostics_json: { requested_model: "claude-user-alias" } }), "claude-user-alias");
  for (const value of [undefined, "{", "[]", null]) assert.equal(originalUsageId({ routing_diagnostics_json: value }), "");
});

test("per-account catalog checks stay on their own chain attempt", async () => {
  const { accountTimeline, requestChainAttempts } = await import("../src/console/usage-chain.ts");
  const primary = attempt(0, 400);
  primary.routing_diagnostics_json.kiro_cache_routing = { attempts: [
    { selected_account: "alpha", model: "alias", upstream_model: "claude-opus-5.5", capability: "not_listed", exit_reason: "model_not_listed" },
    { selected_account: "beta", capability: "discovery_failed", exit_reason: "discovery_failed" },
  ] };
  const owner = { routing_diagnostics_json: JSON.stringify({ request_chain: {
    record_kind: "request", attempts: [primary, attempt(1, 200)],
  } }) };
  const [first, second] = requestChainAttempts(owner);
  const timeline = accountTimeline(usageDiagnostics(first));
  assert.deepEqual(timeline.map(row => row.account), ["alpha", "beta"]);
  assert.equal(timeline[0].model, "claude-opus-5.5");
  assert.match(timeline[0].reason, /未发起推理/);
  assert.equal(timeline[1].capability, "目录查询失败");
  const causes = accountTimeline({ kiro_cache_routing: { attempts: [
    { fallback_reason: "account_ineligible_for_model_or_group", sol_exclusion: "rpm" },
    { fallback_reason: "session_pool_full" },
  ] } });
  assert.deepEqual(causes.map(row => row.affinity), ["rpm", "session_pool_full"]);
  assert.deepEqual(accountTimeline(usageDiagnostics(second)), []);
  assert.deepEqual(accountTimeline({ chain_synthetic: true }), []);
  const suspension = action => accountTimeline({ kiro_cache_routing: { attempts: [
    { selected_account: "suspended", exit_reason: "account_suspended", account_action: action, status_code: 403 },
  ] } })[0];
  assert.match(suspension("account_disabled").reason, /TEMPORARILY_SUSPENDED.*已自动禁用整个账号/);
  assert.match(suspension("account_disable_failed").reason, /未确认/);
  assert.match(suspension("account_snapshot_changed").reason, /未覆盖/);
  const legacy = accountTimeline({ kiro_cache_routing: { attempts: [{ selected_account: "legacy" }] } });
  assert.equal(legacy[0].capability, "未记录能力检查");
  assert.equal(legacy[0].catalog, "");
  const traced = accountTimeline({ kiro_cache_routing: { attempts: [
    { catalog: { source: "valkey", memory_hit: false, refreshed: true, age_seconds: 3601 } },
    { catalog: { source: "postgres", memory_hit: false, refreshed: false, refresh_due: true } },
    { catalog: { source: "live", memory_hit: true, refreshed: false, age_seconds: 0 } },
  ] } });
  assert.equal(traced[0].catalog, "Valkey 恢复 · 1 小时前 · 本次已更新");
  assert.equal(traced[1].catalog, "PostgreSQL 恢复 · 待更新");
  assert.equal(traced[2].catalog, "已核验目录 · 0 秒前 · 内存命中");
});

test("同账号切换只显示在 Kiro 原节点，兼容旧版把同一记录复制给外部节点", () => {
  const plan = { switches: [{ from: "a", to: "b", sent_upstream: false }] };
  const primary = { kiro_policy_fallback: plan };
  assert.equal(kiroSwitchPlan(primary), plan);
  for (const hop of [{ grok_balance: { state: "snapshot" } }, { kiro_key_route: { mode: "model_chain" } },
    { moderation_fallback: { target_provider: "cursor" } }, { special_request_type: "kiro_key_fallback" }]) {
    assert.deepEqual(kiroSwitchPlan({ ...primary, ...hop }), {});
  }
});

test("Grok 402 的本地跳过、内部检查和真实上游请求分别标明", () => {
  const label = fields => grokBalance({ grok_balance: { state: "snapshot", sent_to_upstream: false, ...fields } }, 402)?.detail;
  assert.match(label({ managed_service_contacted: false, route_recheck_ms: 11230 }), /网关直接跳过.*12 秒后可复查余额/);
  assert.match(label({ managed_service_contacted: true, retry_after_seconds: 60 }), /内部服务检查后跳过.*未请求 Grok 模型.*60 秒后可复查余额/);
  assert.doesNotMatch(label({ managed_service_contacted: true, retry_after_seconds: -1 }), /秒/);
  assert.doesNotMatch(label({ retry_after_seconds: 60 }), /内部服务|网关直接|复查/);
  assert.match(label({ state: "exhausted", sent_to_upstream: true }), /上游返回 HTTP 402/);
});

test("a history skip can coexist with model matches, without proving a new refusal or a send", () => {
  const guard = { action: "history_skip", sent: false };
  const catalog = { model: "claude-opus-5.6", candidates: 200, listed: 0, not_listed: 199, busy: 1,
    substitute: { model: "claude-opus-5.5", reason: "no_verified_match", accounts: 84 } };
  const layer = { kiro_refusal_guard: guard, kiro_catalog_discovery: catalog, protocol_attempts: [] };
  const choice = nativeCatalogDecision(layer);
  assert.equal(kiroHistorySkip(layer), true);
  assert.equal(choice.accounts, 84);
  assert.equal(choice.listed, 0);
  assert.equal(choice.checked, catalog.model);
  assert.equal(kiroHistorySkip({ kiro_refusal_guard: guard }), true);
  for (const fields of [
    { kiro_refusal_guard: { ...guard, sent: true } }, { kiro_refusal_guard: { action: "history_skip" } },
    { kiro_refusal_guard: { ...guard, action: "account_cooldown" } },
    { request_chain: { record_kind: "request", attempts: [layer] } },
    { upstream_protocol: "kiro_responses" }, { protocol_attempts_omitted: 1 },
    { protocol_attempts: [{ scope: "inference" }] }, { kiro_refusals: [{ upstream_refused: true }] },
  ]) assert.equal(kiroHistorySkip({ ...layer, ...fields }), false);
  for (const listed of [undefined, null, "0", -1, 201]) {
    const legacy = nativeCatalogDecision({ kiro_catalog_discovery: { ...catalog, listed } });
    assert.equal(legacy.listed, null);
    assert.equal(legacy.substitute, false);
    assert.equal(legacy.accounts, 0);
  }
});

test("pool substitution distinguishes missing, unverified, restricted and cooldown; legacy misses stay uncertain", () => {
  const plan = { model: "claude-fable-5.1", candidates: 250, not_listed: 250, listed: 0,
    substitute: { model: "claude-opus-5.5", accounts: 121, reason: "not_listed" } };
  const decision = nativeCatalogDecision({ requested_model: "claude-fable-5-1", kiro_catalog_discovery: plan });
  assert.equal(decision.substitute, true);
  assert.equal(decision.requested, "claude-fable-5-1");
  assert.equal(decision.selected, "claude-opus-5.5");
  assert.equal(decision.reasons, "未列出 250");
  assert.equal(decision.cause, "原型号未列出");
  const subset = { ...plan, not_listed: 248, busy: 1, unconfirmed: 1,
    substitute: { ...plan.substitute, reason: "no_verified_match" } };
  const verified = nativeCatalogDecision({ kiro_catalog_discovery: subset });
  assert.equal(verified.substitute, true);
  assert.equal(verified.cause, "已核实的目录中未找到原型号");
  assert.equal(verified.reasons, "未列出 248 · 未核实 1 · 繁忙 1");
  assert.equal(nativeCatalogDecision({ kiro_catalog_discovery: { ...subset, listed: 1 } }).substitute, false);
  const partial = nativeCatalogDecision({ kiro_catalog_discovery: { ...plan, not_listed: 244, restricted: 1, cooldown: 2, unconfirmed: 3 } });
  assert.equal(partial.substitute, false);
  assert.equal(partial.reasons, "未列出 244 · 授权受限 1 · 冷却 2 · 未核实 3");
  const old = { kiro_catalog_discovery: { checks: [{account:"demo", capability:"model_cooldown"}] } };
  assert.equal(nativeCatalogDecision(old), null);
  assert.match(catalogDiscovery(old)[0].capability, /未区分/);
  assert.equal(catalogDiscovery({ kiro_catalog_discovery: { ...old.kiro_catalog_discovery, candidates: 1 } })[0].capability, "模型冷却中");
});
