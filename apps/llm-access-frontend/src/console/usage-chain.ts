import type { JsonObject, Tone } from "./model";
import type { LastRequest } from "./claude-access";

function object(value: unknown): JsonObject {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : {};
}

export function usageDiagnostics(row: JsonObject): JsonObject {
  try { return object(typeof row.routing_diagnostics_json === "string" ? JSON.parse(row.routing_diagnostics_json) : row.routing_diagnostics_json); }
  catch { return {}; }
}

/** Older records copied native model switches to each external hop. The
 * original Kiro leg owns them even when the next hop keeps provider_type. */
export function kiroSwitchPlan(diagnostics: JsonObject): JsonObject {
  if (diagnostics.grok_balance || diagnostics.special_request_type === "kiro_key_fallback"
    || object(diagnostics.kiro_key_route).mode === "model_chain"
    || object(diagnostics.moderation_fallback).target_provider) return {};
  return object(diagnostics.kiro_policy_fallback);
}

/** A managed-hop status can be local. Never infer this from HTTP 402 alone. */
export function grokBalance(diagnostics: JsonObject, status: unknown) {
  if (status !== 402) return null;
  const report = object(diagnostics.grok_balance);
  const state = report.state;
  const skipped = report.sent_to_upstream === false;
  if (state === "exhausted" ? report.sent_to_upstream !== true : !skipped) return null;
  const label = state === "exhausted" ? "Grok 确认余额耗尽"
    : state === "cached" ? "Grok 余额冷却中"
    : state === "checking" ? "已有请求在确认 Grok 余额"
    : state === "snapshot" ? "Grok 额度快照显示已耗尽" : "";
  if (!label) return null;
  const delay = report.retry_after_seconds;
  const wait = typeof delay === "number" && Number.isSafeInteger(delay) && delay > 0 && delay <= 86400 &&
    (state === "cached" || state === "exhausted") ? ` · 当时距下次可尝试还有 ${delay} 秒` : "";
  const direct = skipped && report.managed_service_contacted === false;
  const internal = skipped && report.managed_service_contacted === true;
  const detail = direct ? "网关直接跳过，未转交请求内容"
    : internal ? "内部服务检查后跳过，未请求 Grok 模型"
    : skipped ? "未请求 Grok 模型" : "上游返回 HTTP 402";
  const ms = report.route_recheck_ms;
  const recheck = direct && typeof ms === "number" && Number.isSafeInteger(ms) && ms > 0 && ms <= 86_400_000
    ? Math.ceil(ms / 1000) : internal && typeof delay === "number" && Number.isSafeInteger(delay) && delay > 0 && delay <= 86400 ? delay : 0;
  const snapshot = state === "snapshot" && recheck ? ` · 当时约 ${recheck} 秒后可复查余额` : "";
  return { skipped, label, detail: detail + (snapshot || wait) };
}

export function usagePermalink(origin: string, id: string): string {
  return `${origin}/console/usage?${new URLSearchParams({ usage_id: id })}`;
}

/** Prefer the persisted request owner over an attempt ID, which may only exist
 * inside the consolidated record. Older provider records carry a flat trace. */
export function originalUsageId(row: JsonObject): string {
  const diagnostics = usageDiagnostics(row);
  const fallback = object(diagnostics.moderation_fallback);
  const trace = fallback.trace ? object(fallback.trace) : fallback;
  const candidates = [diagnostics.request_owner_id, object(diagnostics.request_chain).request_usage_event_id,
    object(diagnostics.kiro_request_chain).request_usage_event_id,
    object(trace.request_chain).request_usage_event_id, trace.source_usage_event_id];
  return candidates.find((id): id is string => typeof id === "string" && id.trim().length > 0) ?? "";
}

export function usageRequestedModel(row: JsonObject): string {
  const diagnostics = usageDiagnostics(row);
  // A consolidated record stores the original model in row.model, while its
  // remaining diagnostics can describe the final provider's aliased request.
  const candidates = object(diagnostics.request_chain).record_kind === "request"
    ? [row.model, diagnostics.requested_model] : [diagnostics.requested_model, row.model];
  return candidates.find((model): model is string => typeof model === "string" && model.length > 0) ?? "";
}

export function requestChainAttempts(row: JsonObject): JsonObject[] | null {
  const chain = object(usageDiagnostics(row).request_chain);
  return chain.record_kind === "request" && Array.isArray(chain.attempts) ? chain.attempts.map(object) : null;
}

// A reviewer writes its own event. The parent may also carry an identical
// review_pool trace for context, which must not become a send on the parent.
function physicalSends(layer: JsonObject): JsonObject[] {
  const data = usageDiagnostics(layer);
  const direct = data.protocol_attempts;
  if (Array.isArray(direct) && direct.length) return direct.map(object);
  if (data.special_request_type !== "content_review" && data.special_request_type !== "kiro_thinking_guard_review") return [];
  const native = Array.isArray(data.review_kiro_attempts) ? data.review_kiro_attempts : [];
  const groups = native.length ? native : [data.review_kiro_attempt];
  const sends = groups.flatMap(group => {
    const attempts = object(group).protocol_attempts;
    return Array.isArray(attempts) ? attempts.map(object) : [];
  });
  if (sends.length) return sends;
  const pool = object(data.review_pool);
  return typeof layer.id === "string" && layer.id && pool.usage_event_id === layer.id && Array.isArray(pool.protocol_attempts)
    ? pool.protocol_attempts.map(object) : [];
}

/** Usage's top-level status may belong to the managed fallback. Only return
 * physical Kiro sends to the requested account, with no prompts or URLs. */
export function accountSends(events: JsonObject[], account: string): LastRequest[] {
  const sends: LastRequest[] = [];
  const number = (value: unknown) => typeof value === "number" && Number.isSafeInteger(value) ? value : null;
  for (const event of events) {
    const layers = requestChainAttempts(event) ?? [event];
    // Internal review calls no longer occupy their own list rows. Only the
    // owner's explicit receipt index is eligible, not copied policy traces.
    const children = usageDiagnostics(event).review_receipts;
    const seen = new Set<string>();
    if (Array.isArray(children)) {
      for (const item of children) {
        const receipt = object(item);
        if (typeof receipt.id !== "string" || !receipt.id || seen.has(receipt.id) ||
            !["content_review", "kiro_thinking_guard_review"].includes(String(receipt.kind))) continue;
        seen.add(receipt.id);
        layers.push({ ...receipt, routing_diagnostics_json: receipt });
      }
    }
    for (const layer of layers) {
      const attempts = physicalSends(layer);
      attempts.forEach((row, i) => {
        if (row.account_name !== account || typeof row.protocol !== "string" ||
            !["kiro_generate", "kiro_responses", "kiro_mcp"].includes(row.protocol)) return;
        const time = number(row.started_at_ms);
        if (!time || time < 0) return;
        sends.push({
          protocol: row.protocol, scope: typeof row.scope === "string" ? row.scope : "",
          model: typeof row.model === "string" ? row.model : null, started_at_ms: time,
          elapsed_ms: number(row.elapsed_ms), status_code: number(row.status_code),
          outcome: typeof row.outcome === "string" ? row.outcome : "",
          layer_status: i === attempts.length - 1 && layer.account_name === account ? number(layer.status_code) : null,
          usage_id: typeof event.id === "string" ? event.id : null,
        });
      });
    }
  }
  return sends.sort((a, b) => b.started_at_ms - a.started_at_ms);
}

export function requestChainIds(chain: JsonObject): string[] {
  if (chain.record_kind === "request") return typeof chain.request_usage_event_id === "string" ? [chain.request_usage_event_id] : [];
  const ids = Array.isArray(chain.attempt_usage_event_ids) ? chain.attempt_usage_event_ids : [];
  return [...new Set([chain.request_usage_event_id, chain.previous_usage_event_id, ...ids].filter((id): id is string => typeof id === "string" && id.length > 0))];
}

/** Each finalized primary can introduce its next hop. Follow those links once,
 * in small batches, without reloading the canonical full request. */
export async function loadRequestChain(chain: JsonObject, event: JsonObject, fetchEvent: (id: string) => Promise<JsonObject>, active: () => boolean = () => true): Promise<JsonObject[]> {
  if (requestChainAttempts(event)) return [event];
  const found = new Map<string, JsonObject>([[String(event.id), event]]);
  const requested = new Set<string>([String(event.id)]);
  const pending = new Set(requestChainIds(chain));
  // Internal provider records point to the complete request. Resolve that owner
  // before looking up attempt IDs from records written by earlier versions.
  if (typeof chain.request_usage_event_id === "string" && chain.request_usage_event_id !== event.id) {
    requested.add(chain.request_usage_event_id);
    try {
      const owner = { ...await fetchEvent(chain.request_usage_event_id), id: chain.request_usage_event_id };
      const next = object(usageDiagnostics(owner).request_chain);
      if (next.chain_id === chain.chain_id) {
        if (requestChainAttempts(owner)) return [owner];
        found.set(owner.id, owner);
        requestChainIds(next).forEach(id => pending.add(id));
      }
    } catch { /* Historical owner may have expired; remaining links are useful. */ }
  }
  while (active()) {
    const batch = [...pending].filter(id => !requested.has(id)).slice(0, 8);
    if (!batch.length) break;
    batch.forEach(id => requested.add(id));
    const results = await Promise.allSettled(batch.map(fetchEvent));
    if (!active()) break;
    results.forEach((result, index) => {
      if (result.status !== "fulfilled") return;
      const row = { ...result.value, id: batch[index] };
      const next = object(usageDiagnostics(row).request_chain);
      if (next.chain_id !== chain.chain_id) return;
      found.set(batch[index], row);
      requestChainIds(next).forEach(id => pending.add(id));
    });
  }
  return [...found.values()].sort((a, b) => Number(object(usageDiagnostics(a).request_chain).attempt ?? 0) - Number(object(usageDiagnostics(b).request_chain).attempt ?? 0));
}

export function requestChainRole(row: JsonObject): string {
  const diagnostics = usageDiagnostics(row);
  const chain = object(diagnostics.request_chain);
  if (!chain.chain_id) return "";
  if (chain.record_kind === "request" && Array.isArray(chain.attempts)) {
    return chain.attempts.length > 1 ? `整条请求 · ${chain.attempts.length} 层路由` : "整条请求";
  }
  if (["kiro_key_fallback_provider", "moderation_fallback_provider"].includes(String(diagnostics.special_request_type))) return "独立模型链 · Provider 内部调用";
  const fallback = object(diagnostics.moderation_fallback_chain);
  return typeof fallback.attempt === "number" ? `独立模型链 · 第 ${fallback.attempt} 个目标` : row.provider_type === "kiro" || diagnostics.kiro_key_route ? "Kiro 主链尝试" : "主链尝试";
}

/** Missing IDs can be unexecuted or not yet synchronized, never proof of failure. */
export function requestChainOutcome(rows: JsonObject[]): { label: string; description: string; tone: Tone; eventId?: string } {
  const complete = rows.find(row => requestChainAttempts(row) !== null);
  if (complete) {
    const status = Number(complete.status_code);
    const eventId = typeof complete.id === "string" ? complete.id : undefined;
    const count = requestChainAttempts(complete)!.length;
    if (status === 499 || complete.downstream_disconnect === true) return { label: "请求已中断", description: "下游连接在请求完成前中断；可能是客户端取消、协议拒绝或传输故障，已执行的尝试保留在下方。", tone: "warning", eventId };
    if (status >= 200 && status < 300 && !complete.error_message && complete.stream_completed_cleanly !== false) return { label: count > 1 ? "整条请求成功 · Fallback 已完成" : "整条请求成功", description: `最终模型：${complete.mapped_model || complete.model || "未记录"} · HTTP ${status}。共 ${count} 次尝试，仅计为一次请求。`, tone: "success", eventId };
    return { label: "整条请求失败", description: `最终 HTTP ${status}。下方保留各次尝试及失败原因。`, tone: "danger", eventId };
  }
  const ordered = [...rows].sort((a, b) => Number(object(usageDiagnostics(a).request_chain).attempt ?? 0) - Number(object(usageDiagnostics(b).request_chain).attempt ?? 0));
  const last = ordered.at(-1);
  const pending = { label: "最终结果待同步", description: "目前只有部分尝试记录；可刷新链路查看后续结果。", tone: "warning" as Tone };
  if (!last) return pending;
  const status = Number(last.status_code);
  const diagnostics = usageDiagnostics(last);
  const fallback = object(diagnostics.moderation_fallback_chain);
  const hasFallback = ordered.some(row => Object.keys(object(usageDiagnostics(row).moderation_fallback_chain)).length > 0);
  const eventId = typeof last.id === "string" ? last.id : undefined;
  if (status >= 200 && status < 300 && !last.error_message && last.downstream_disconnect !== true && last.stream_completed_cleanly !== false) {
    return { label: hasFallback ? "整条请求成功 · Fallback 已完成" : "整条请求成功", description: `最终模型：${last.mapped_model || last.model || "未记录"} · HTTP ${status}。此前失败仅代表对应尝试。`, tone: "success", eventId };
  }
  const groupSize = Array.isArray(fallback.account_model_chain) ? Math.max(1, fallback.account_model_chain.length) : 1;
  const failed = status >= 400 || !!last.error_message || last.stream_completed_cleanly === false;
  if (failed && status !== 499 && last.downstream_disconnect !== true && typeof fallback.attempt === "number" && typeof fallback.target_count === "number" && fallback.attempt + groupSize - 1 >= fallback.target_count) {
    return { label: "整条请求失败 · 模型链已耗尽", description: `最后一次尝试失败（HTTP ${status}${status < 400 ? "，流未正常完成" : ""}）；下方可查看各次失败原因。`, tone: "danger", eventId };
  }
  return { ...pending, description: hasFallback ? "已进入独立模型链，尚未读取到最终结果。可刷新链路继续查看。" : "这条记录是主链尝试的结果，不代表整条请求结果。可刷新链路查看后续尝试。" };
}

const capabilities: Record<string, string> = {
  sol_pool_ineligible: "目录更新后不符合 Sol 资格",
  route_hydration_failed: "账号加载失败", listed: "目录已列出", not_listed: "目录未列出", discovery_failed: "目录查询失败",
  restricted: "授权受限", no_credit: "余额不足或待确认",
  busy: "账号繁忙", model_cooldown: "模型冷却中", not_checked: "未检查", not_applicable: "无需检查",
};
const suspensionActions: Record<string, string> = {
  account_disabled: "已自动禁用整个账号，等待人工核验",
  account_snapshot_changed: "账号状态或凭据已变化，未覆盖当前设置",
  account_disable_failed: "自动禁用未确认，请检查账号状态",
};
const exits: Record<string, string> = {
  sol_pool_ineligible: "最新目录不再满足无 Claude 且支持 Sol 的条件",
  route_hydration_failed: "账号加载失败", discovery_failed: "能力查询失败",
  model_not_listed: "目录缺少该模型，未发起推理", rate_limited: "上游限流",
  quota_exhausted: "额度耗尽", kiro_no_funded_account: "没有余额高于保留线的可用账号",
  local_rpm: "本地 RPM 达到上限", auth_refresh_failed: "凭据刷新失败",
  cooldown: "账号进入冷却", retry_next: "上游请求失败", next_layer: "转交下一层", fatal: "不可重试的错误",
  sol_validation_rejected: "Sol 在生成前拒绝输入，本次尝试未计入用量",
};

export function catalogSources(input: unknown) {
  const row = object(input);
  const valid = (v: unknown): v is number =>
    typeof v === "number" && Number.isSafeInteger(v) && v >= 0;
  const { candidates, live, from_valkey: shared, from_postgres: durable, unknown, runtime_ready: ready } = row;
  if (!valid(candidates) || !candidates || !valid(live) || !valid(shared) ||
      !valid(durable) || !valid(unknown) || !valid(ready)) return;
  const known = live + shared + durable;
  if (known + unknown > candidates || ready > known) return;
  const segments = [
    { code: "live", name: "本进程核验", count: live },
    { code: "valkey", name: "Valkey 恢复", count: shared },
    { code: "pg", name: "PostgreSQL 恢复", count: durable },
    { code: "unknown", name: "无目录", count: unknown },
    { code: "skip", name: "未参与", count: candidates - known - unknown },
  ];
  return { candidates, known, ready, segments, due: valid(row.refresh_due) && row.refresh_due <= known ? row.refresh_due : 0 };
}

export function catalogTrace(input: unknown) {
  const row = object(input);
  if (typeof row.refreshed !== "boolean" || typeof row.memory_hit !== "boolean") return "";
  const origin = row.source === "valkey" ? "Valkey 恢复" : row.source === "postgres" ? "PostgreSQL 恢复"
    : row.source === "live" ? "已核验目录" : "无既有目录";
  const age = typeof row.age_seconds === "number" && row.age_seconds >= 0 ? row.age_seconds : null;
  const time = age === null ? "" : age < 60 ? age + " 秒前" : age < 3600 ? Math.floor(age / 60) + " 分钟前"
    : age < 86400 ? Math.floor(age / 3600) + " 小时前" : Math.floor(age / 86400) + " 天前";
  return [origin, time, row.refresh_due === true && "待更新",
    row.legacy === true && "旧版目录", row.runtime_ready === false && row.refresh_due !== true && "仅作候选",
    row.runtime_ready === true && row.source !== "live" && "已恢复模型参数",
    row.memory_hit && "内存命中", row.refreshed && "本次已更新"].filter(Boolean).join(" · ");
}

export function accountTimeline(diagnostics: JsonObject) {
  const history = object(diagnostics.kiro_cache_routing).attempts;
  if (!Array.isArray(history)) return [];
  return history.map(object).map(row => {
    const value = (key: string) => typeof row[key] === "string" ? String(row[key]) : "";
    return {
      account: value("selected_account"), model: value("upstream_model") || value("cache_model") || value("model"),
      capability: capabilities[value("capability")] ?? "未记录能力检查",
      listed: row.capability === "listed",
      catalog: [catalogTrace(row.catalog), row.refusal_switch_skipped === "no_distinct_eligible_model" &&
        "同账号没有其他可用模型"].filter(Boolean).join(" · "),
      reason: row.exit_reason === "account_suspended"
        ? `TEMPORARILY_SUSPENDED · ${suspensionActions[value("account_action")] ?? "上游已暂停此账号"}`
        : row.runtime_rejection === "INVALID_MODEL_ID" ? "上游拒绝该模型，冷却 3 分钟" : exits[value("exit_reason")] ?? value("exit_reason"),
      code: typeof row.status_code === "number" ? row.status_code : null,
      decision: value("decision"), affinity: value("sol_exclusion") || value("fallback_reason"),
      sendIds: Array.isArray(row.protocol_attempt_ids) ? row.protocol_attempt_ids.filter(id => typeof id === "number" && Number.isSafeInteger(id) && id > 0) : [],
    };
  });
}


export function catalogDiscovery(diagnostics: JsonObject) {
  const discovery = object(diagnostics.kiro_catalog_discovery);
  const checks = Array.isArray(discovery.checks) ? discovery.checks.map(object) : [];
  return checks.map(check => ({
    account: String(check.account || "未知账号"),
    capability: check.capability === "model_cooldown" && typeof discovery.candidates !== "number"
      ? "旧记录 · 未区分目录缺失与冷却" : capabilities[String(check.capability)] ?? "未知",
  }));
}

/** A copied decision must never hide a physical send or the final outcome. */
function noKiroSend(diagnostics: JsonObject): boolean {
  const attempts = diagnostics.protocol_attempts;
  return object(diagnostics.request_chain).record_kind !== "request"
    && !diagnostics.upstream_protocol && !diagnostics.protocol_attempts_omitted
    && (attempts == null || (Array.isArray(attempts) && !attempts.length))
    && !(Array.isArray(diagnostics.kiro_refusals) && diagnostics.kiro_refusals.some(row => object(row).upstream_refused === true));
}

export function kiroHistorySkip(diagnostics: JsonObject): boolean {
  const guard = object(diagnostics.kiro_refusal_guard);
  return guard.action === "history_skip" && guard.sent === false && noKiroSend(diagnostics);
}

const toolPolicyReasons = new Map([
  ["reserved", "工具名保留或不符合声明规范"], ["declarations", "无法确认全部工具的声明或来源"],
  ["pinned", "无法保留客户端指定的工具"], ["schema", "无法保持原参数约束"],
  ["collision", "存在工具名或参数名冲突"], ["history", "历史调用与本轮工具声明不一致"],
  ["budget", "工具目录超过安全处理上限"], ["ambiguous", "存在多种不同的映射方式"],
]);

const summaryReasons = new Map([
  ["deadline", "到达时限，已放行摘要"],
  ["capacity", "达到缓冲上限，已放行摘要"],
  ["forward", "后续内容到达，已按顺序放行"],
  ["error", "遇到其他错误，保留已生成的摘要"],
  ["invalid_arguments", "工具参数异常，已丢弃未发送的摘要，交回原回退链"],
]);

function summaryWindow(input: unknown) {
  const raw = object(input);
  const reason = typeof raw.reason === "string" && summaryReasons.get(raw.reason);
  const ms = raw.elapsed_ms;
  if (!reason || raw.limit_ms !== 150 || typeof ms !== "number" || !Number.isSafeInteger(ms) || ms < 0) return;
  return { ms, limit: raw.limit_ms, reason };
}

export function kiroToolPolicy(diagnostics: JsonObject) {
  const rule = object(diagnostics.kiro_tool_policy);
  if (rule.version !== 1 || object(diagnostics.request_chain).record_kind === "request") return;
  if (rule.action === "skip" && rule.sent === false && noKiroSend(diagnostics)) {
    const reason = typeof rule.reason === "string" ? toolPolicyReasons.get(rule.reason) : "";
    return { skipped: true as const, reason: reason || "无法完整转换工具目录" };
  }
  if (rule.action !== "compiled") return;
  const { declared, builtin, mcp, excluded, hosted, history_only } = rule;
  const valid = (v: unknown): v is number => typeof v === "number" && Number.isSafeInteger(v) && v >= 0 && v <= 1024;
  if (valid(declared) && valid(builtin) && valid(mcp) && valid(excluded) && valid(hosted) && hosted <= 1 &&
    valid(history_only) && declared === builtin + mcp + excluded + hosted && declared + history_only <= 1024) {
    return { skipped: false as const, declared, builtin, mcp, excluded, hosted, history: history_only,
      summary: summaryWindow(rule.summary_window), committed: object(diagnostics.stream_retry).scope === "committed" };
  }
}

/** A catalog choice precedes scheduling. Only protocol_attempts proves a send. */
export function nativeCatalogDecision(diagnostics: JsonObject) {
  const raw = object(diagnostics.kiro_catalog_discovery);
  const size = (v: unknown) => typeof v === "number" && Number.isSafeInteger(v) && v >= 0 ? v : 0;
  const candidates = size(raw.candidates);
  if (!candidates || typeof raw.model !== "string") return null;
  const listed = typeof raw.listed === "number" && Number.isSafeInteger(raw.listed)
    && raw.listed >= 0 && raw.listed <= candidates ? raw.listed : null;
  const missing = size(raw.not_listed);
  const secondary = object(raw.substitute);
  const pending = size(raw.unconfirmed) + size(raw.busy);
  const cause = pending ? "已核实的目录中未找到原型号" : "原型号未列出";
  const target = secondary.reason === (pending ? "no_verified_match" : "not_listed")
    && typeof secondary.model === "string" && !raw.native_model
    && listed === 0 && !size(raw.restricted) && !size(raw.cooldown)
    && missing > 0 && missing + size(raw.no_credit) + pending === candidates
    && size(secondary.accounts) > 0 && size(secondary.accounts) <= missing ? secondary.model : "";
  const selected = target || (typeof raw.native_model === "string" ? raw.native_model : "");
  const messages = [
    ["未列出", missing], ["授权受限", size(raw.restricted)], ["冷却", size(raw.cooldown)],
    ["未核实", size(raw.unconfirmed)], ["繁忙", size(raw.busy)], ["余额不足", size(raw.no_credit)],
  ].filter(([, v]) => v !== 0).map(([name, count]) => `${name} ${count}`);
  const requested = typeof diagnostics.requested_model === "string" ? diagnostics.requested_model : raw.model;
  return {
    candidates, requested, checked: raw.model, selected, cause, substitute: Boolean(target),
    accounts: target ? size(secondary.accounts) : 0,
    listed,
    reasons: messages.join(" · "), missing,
  };
}
