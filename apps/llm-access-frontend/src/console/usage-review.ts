import type { JsonObject, Tone } from "./model";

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

type Check = {
  label: string;
  note: string;
  tone: Tone;
  model: string;
  review: string;
  reused: boolean;
  awaitingDecision?: boolean;
  scanMs?: number;
  reviewMs?: number;
};

const value = (v: unknown) => typeof v === "string" ? v : "";
const ms = (v: unknown) => typeof v === "number" && Number.isFinite(v) && v >= 0 ? v : undefined;

// A HTTP response, an old ban or an unrelated Thinking Guard receipt cannot
// establish a content decision. Each result must belong to this signal.
function contentCheck(source: JsonObject): Check | null {
  const scan = object(source.content_screening);
  const decision = object(source.content_review);
  const review = value(scan.review_id) || value(decision.review_id);
  const base = { model: "", review, reused: false, scanMs: ms(scan.keyword_scan_ms) };
  if (scan.state === "existing_ban" && scan.identity_scope === "content") return {
    ...base, label: "相同请求 · 沿用拦截", tone: "danger",
    note: scan.review_confirmed === true ? "同一 Key 的相同报文已由模型确认，本次未重审，未封禁会话"
      : "相同报文已有拦截记录，缺少模型确认标记，本次未重审",
  };
  if (scan.state === "existing_ban") return {
    ...base, label: "沿用已有封禁", tone: "danger",
    note: scan.review_confirmed === true ? "此前已由模型确认，本次未重审" : "历史记录缺少模型确认标记，本次未重审",
  };
  if (scan.state === "disabled" || scan.state === "inactive") return {
    ...base, label: scan.state === "disabled" ? "入口审核未启用" : "入口未执行筛查",
    tone: "neutral", note: "此处仅反映入口，节点审核单独记录",
  };
  if (scan.state === "clear" && scan.keyword_checked === true && scan.matched === false) return {
    ...base, label: "入口关键词未命中", note: "入口无需调用内容审核模型", tone: "neutral",
  };
  if (scan.state !== "matched" && decision.matched !== true) return null;
  if (review && scan.review_id && scan.review_id !== decision.review_id) return {
    ...base, awaitingDecision: !decision.review_id, label: "关键词命中 · 缺少对应结论",
    note: "未找到同一审核 ID 的结构化判定", tone: "warning",
  };
  const timing = ms(decision.review_latency_ms);
  const model = value(decision.review_model);
  const failure = value(decision.review_failure_kind);
  const action = value(decision.review_action) || value(decision.review_outcome);
  const reused = decision.reused_for_attempt === true;
  const known = { ...base, model, reused, reviewMs: reused ? undefined : timing };
  if (failure || decision.review_completed === false || decision.review_attempted === false ||
      !["allow", "block"].includes(action) || (!decision.review_attempted && !decision.review_usage_event_id)) return {
    ...known, awaitingDecision: !failure && decision.review_completed !== false && decision.review_attempted !== false,
    label: failure ? "关键词命中 · 复核失败" : "关键词命中 · 未确认复核",
    note: poolFailure[failure] || failure || "缺少有效的模型判定，不能据此认定违规", tone: "warning",
  };
  if (decision.review_policy_changed === true) return {
    ...known, label: "命中后策略已变更", note: "旧策略的结论未用于封禁", tone: "warning",
  };
  if (action === "block" && decision.review_block_scope === "node") return {
    ...known, label: "仅跳过当前节点", note: "节点内容审核未通过，未新增会话封禁", tone: "warning",
  };
  if (action === "block" && decision.review_block_scope === "request") return {
    ...known, label: "仅拦截本次请求", note: "判定存在疑点或缺少明确的违规操作，未新增会话封禁", tone: "warning",
  };
  if (action === "block" && decision.review_block_scope === "content") return {
    ...known, label: "模型拦截 · 相同请求", tone: "danger",
    note: "无稳定会话标识，拦截仅适用于同一 Key 的相同报文。内容变化后重新筛查",
  };
  if (action === "block" && decision.review_block_scope === "session") return {
    ...known, label: "模型拦截 · 会话封禁", note: "审核模型明确拒绝并认定存在具体违规操作", tone: "danger",
  };
  return {
    ...known,
    label: "关键词命中 · " + (reused ? "复用" : "模型") + (action === "allow" ? "通过" : "拦截"),
    note: reused ? "复用本次请求的同一判定" : decision.review_policy_override === true ? "已应用强制策略" : "已收到结构化结论",
    tone: action === "allow" ? "success" : "danger",
  };
}

export function contentChecks(root: JsonObject): Check[] {
  const attempts = object(root.request_chain).attempts;
  const sources = Array.isArray(attempts) ? attempts.map(a => object(object(a).routing_diagnostics_json)) : [];
  const results = new Map<string, Check>();
  const add = (source: JsonObject) => {
    const check = contentCheck(source);
    if (!check) return;
    const key = check.review || check.label;
    const old = results.get(key);
    // A streamed attempt may carry the scan while only the owner carries
    // the completed decision. Correlate by the exact signal in this request.
    if (!old || (old.awaitingDecision && !check.awaitingDecision) ||
        (old.reused && !check.reused && !check.awaitingDecision)) {
      const window = object(source.content_screening).recent_message_limit ?? object(source.content_review).recent_message_limit;
      const note = typeof window === "number" && window > 0 ? `${check.note} · 最近最多 ${window} 条有效消息` : check.note;
      results.set(key, { ...check, note, scanMs: check.scanMs ?? old?.scanMs });
    }
  };
  for (const source of [...sources, root]) {
    const scan = object(source.content_screening);
    const decision = object(source.content_review);
    if (["clear", "disabled", "inactive"].includes(value(scan.state)) && decision.matched === true) {
      // A node with independent policy can still review after an entry miss.
      add({ content_screening: scan });
      add({ content_review: decision });
    } else {
      add(source);
    }
  }
  return [...results.values()];
}

export function reviewReceipts(root: JsonObject) {
  const rows = Array.isArray(root.review_receipts) ? root.review_receipts : [];
  const ids = new Set<string>();
  return rows.flatMap(entry => {
    const row = object(entry);
    const id = value(row.id);
    if (!id || ids.has(id)) return [];
    ids.add(id);
    const label = row.kind === "content_review" ? "内容审核" : row.kind === "kiro_thinking_guard_review" ? "Thinking Guard" : "审核";
    const reason = value(row.local_skip);
    const skipped = reason && Array.isArray(row.protocol_attempts) && !row.protocol_attempts.length;
    return [{ id, label, model: value(row.model), status: typeof row.status_code === "number" ? row.status_code : null,
      ...(skipped ? { skipped: poolFailure[reason] ?? "本地跳过" } : {}),
      ...(Array.isArray(row.protocol_attempts) && row.protocol_attempts.length ? { trace: row } : {}),
    }];
  });
}

export const poolFailure: Record<string,string> = {
  review_pool_no_eligible_model: "暂无可用账号或模型",
  review_kiro_no_route: "没有可用路由",
  review_kiro_no_funded_account: "没有已确认余额高于保留线的复审账号",
  review_kiro_classifier_cooldown: "可用账号的原生复审模型都在冷却",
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
