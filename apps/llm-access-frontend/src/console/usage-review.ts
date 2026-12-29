import type { JsonObject } from "./model";

export type ReviewKind = "content_review" | "kiro_thinking_guard";
export type ReviewRecord = {
  kind: ReviewKind;
  event: boolean;
  data: JsonObject;
  pool: JsonObject;
  fallback: JsonObject;
  diagnostics: JsonObject;
};

function object(value: unknown): JsonObject {
  if (typeof value === "string") {
    try { value = JSON.parse(value); } catch { return {}; }
  }
  return value && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : {};
}

// A request may contain both policies. Retried provider attempts can repeat the
// same linked review; neither repetition nor HTTP 200 creates a new verdict.
export function reviewRecords(root: JsonObject): ReviewRecord[] {
  const attempts = object(root.request_chain).attempts;
  const sources = [root, ...(Array.isArray(attempts)
    ? attempts.map(a => object(object(a).routing_diagnostics_json)) : [])];
  const result = new Map<string, ReviewRecord>();
  for (const diagnostics of sources) {
    for (const kind of ["content_review", "kiro_thinking_guard"] as const) {
      const event = diagnostics.special_request_type === (kind === "content_review" ? "content_review" : "kiro_thinking_guard_review");
      const data = event ? diagnostics : object(diagnostics[kind]);
      if (!event && data.matched !== true && !data.review_id) continue;
      const pool = object(data.review_pool);
      const match = object(diagnostics.review_fallback);
      const fallback = match.trigger === (kind === "content_review" ? "content_review" : "thinking_guard") ? match : {};
      const key = kind + "/" + (typeof data.review_id === "string" ? data.review_id : "legacy");
      const previous = result.get(key);
      if (!previous) {
        result.set(key, { kind, data, pool, event, fallback, diagnostics });
      } else {
        if (!Object.keys(previous.pool).length) previous.pool = pool;
        if (!Object.keys(previous.fallback).length) previous.fallback = fallback;
      }
    }
  }
  return [...result.values()].sort((a,b) => a.kind === b.kind ? 0 : a.kind === "content_review" ? -1 : 1);
}

export const poolFailure: Record<string,string> = {
  review_pool_no_eligible_model: "暂无可用账号或模型",
  review_kiro_no_route: "没有可用路由",
  review_kiro_timeout: "审核超时",
  review_kiro_account_unavailable: "账号繁忙或冷却",
  review_kiro_upstream_error: "上游调用失败",
  review_kiro_invalid_decision: "判定格式不合规",
  review_kiro_truncated: "判定未完整返回",
  review_kiro_unexpected_tool: "审核模型尝试调用工具",
  review_kiro_refused: "审核模型拒答",
  review_key_limit: "审核 Key 已达限额",
};

export const fallbackReason: Record<string,string> = {
  key_disabled: "Key 未开启审核拒绝后转发",
  graph_not_configured: "未配置可接收的路由图",
  no_opted_in_node: "没有匹配且已授权的目标节点",
  node_opt_in: "按目标节点授权执行",
  legacy_content_chain: "沿用旧版内容回退链",
};
