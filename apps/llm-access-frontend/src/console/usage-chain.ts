import type { JsonObject, Tone } from "./model";

function object(value: unknown): JsonObject {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : {};
}

export function usageDiagnostics(row: JsonObject): JsonObject {
  try { return object(typeof row.routing_diagnostics_json === "string" ? JSON.parse(row.routing_diagnostics_json) : row.routing_diagnostics_json); }
  catch { return {}; }
}

export function usagePermalink(origin: string, id: string): string {
  return `${origin}/console/usage?${new URLSearchParams({ usage_id: id })}`;
}

export function requestChainIds(chain: JsonObject): string[] {
  const ids = Array.isArray(chain.attempt_usage_event_ids) ? chain.attempt_usage_event_ids : [];
  return [...new Set([chain.request_usage_event_id, chain.previous_usage_event_id, ...ids].filter((id): id is string => typeof id === "string" && id.length > 0))];
}

/** Each finalized primary can introduce its next hop. Follow those links once,
 * in small batches, without reloading the canonical full request. */
export async function loadRequestChain(chain: JsonObject, event: JsonObject, fetchEvent: (id: string) => Promise<JsonObject>, active: () => boolean = () => true): Promise<JsonObject[]> {
  const found = new Map<string, JsonObject>([[String(event.id), event]]);
  const requested = new Set<string>([String(event.id)]);
  const pending = new Set(requestChainIds(chain));
  while (active()) {
    const batch = [...pending].filter(id => !requested.has(id)).slice(0, 8);
    if (!batch.length) break;
    batch.forEach(id => requested.add(id));
    const results = await Promise.allSettled(batch.map(fetchEvent));
    if (!active()) break;
    results.forEach((result, index) => {
      if (result.status !== "fulfilled") return;
      const row = { ...result.value, id: batch[index] };
      const next = object(usageDiagnostics(row).codex_request_chain);
      if (next.chain_id !== chain.chain_id) return;
      found.set(batch[index], row);
      requestChainIds(next).forEach(id => pending.add(id));
    });
  }
  return [...found.values()].sort((a, b) => Number(object(usageDiagnostics(a).codex_request_chain).attempt ?? 0) - Number(object(usageDiagnostics(b).codex_request_chain).attempt ?? 0));
}

export function requestChainRole(row: JsonObject): string {
  const diagnostics = usageDiagnostics(row);
  const chain = object(diagnostics.codex_request_chain);
  if (!chain.chain_id) return "";
  if (["codex_key_fallback_provider", "moderation_fallback_provider"].includes(String(diagnostics.special_request_type))) return "独立模型链 · Provider 内部调用";
  const fallback = object(diagnostics.moderation_fallback_chain);
  return typeof fallback.attempt === "number" ? `独立模型链 · 第 ${fallback.attempt} 个目标` : "Codex 主链尝试";
}

/** Missing IDs can be unexecuted or not yet synchronized, never proof of failure. */
export function requestChainOutcome(rows: JsonObject[]): { label: string; description: string; tone: Tone; eventId?: string } {
  const ordered = [...rows].sort((a, b) => Number(object(usageDiagnostics(a).codex_request_chain).attempt ?? 0) - Number(object(usageDiagnostics(b).codex_request_chain).attempt ?? 0));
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
  // A grouped Antigravity call consumes several configured model targets.
  const failed = status >= 400 || !!last.error_message || last.stream_completed_cleanly === false;
  if (failed && status !== 499 && last.downstream_disconnect !== true && typeof fallback.attempt === "number" && typeof fallback.target_count === "number" && fallback.attempt + groupSize - 1 >= fallback.target_count) {
    return { label: "整条请求失败 · 模型链已耗尽", description: `最后一次尝试失败（HTTP ${status}${status < 400 ? "，流未正常完成" : ""}）；下方可查看各次失败原因。`, tone: "danger", eventId };
  }
  return { ...pending, description: hasFallback ? "已进入独立模型链，尚未读取到最终结果。可刷新链路继续查看。" : "这条记录是主链尝试的结果，不代表整条请求结果。可刷新链路查看后续尝试。" };
}
