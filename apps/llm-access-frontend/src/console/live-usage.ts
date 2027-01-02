import type { JsonObject } from "./model";

export function liveRows(indexed: JsonObject[], recent: JsonObject[]) {
  const rows = new Map<string, JsonObject>();
  for (const item of recent) {
    if (item.live_snapshot === true && typeof item.id === "string" && item.id &&
        (item.live_state === "running" || item.live_state === "completed")) rows.set(item.id, item);
  }
  for (const item of indexed) if (typeof item.id === "string") rows.set(item.id, item);
  return Array.from(rows.values()).sort((a, b) => Number(b.created_at) - Number(a.created_at));
}

const labels: Record<string, string> = {
  liftgate: "Liftgate", grok: "Grok Build", sol: "Sol", kiro: "Kiro 主池", external: "外部节点",
};

const evidence: Record<string, string> = {
  last_success: "同一会话上次成功的节点", verified_origin: "上次回复的工具归属已核验",
  verified_tool_batch: "待回传的调用和原会话一致", verified_compacted_batch: "历史已压缩，原工具批次核验通过",
  primary: "上次由 Kiro 主池完成", not_eligible: "原节点已停用或不再匹配当前模型",
  window_closed: "Liftgate 当前不可用或已达到额度上限", unverified_return: "无法核实整批工具归属",
  waiter_not_verified: "未核实匹配的等待会话", no_recent_success: "未找到近期成功的会话记录",
  no_session: "没有可关联的会话标识",
};

export function sessionPriority(input: unknown) {
  if (!input || typeof input !== "object" || Array.isArray(input)) return null;
  const info = input as JsonObject;
  const reason = evidence[String(info.reason)];
  if (!reason) return null;
  const source = typeof info.source_usage_id === "string" && /^llm-usage-[a-f0-9-]{32,64}$/.test(info.source_usage_id)
    ? info.source_usage_id : "";
  const target = labels[String(info.node)] || "";
  const promoted = !!target && info.priority === true;
  const resumed = promoted && info.resumed_chain === true;
  const label = promoted ? `优先 ${target}` : "按原顺序";
  const completed = labels[String(info.completed_node)] || "";
  const status = Number(info.status_code);
  return { promoted, label, reason, source, target, completed, resumed,
    degraded: info.cache_degraded === true,
    age: typeof info.age_ms === "number" ? info.age_ms : undefined,
    status: Number.isInteger(status) && status >= 100 && status < 600 ? status : undefined,
    excluded: info.excluded === true && resumed };
}
