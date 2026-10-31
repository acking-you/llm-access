import type { JsonObject } from "./model";

const asObject = (value: unknown): JsonObject => value && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : {};
const text = (value: unknown, fallback: string) => typeof value === "string" || typeof value === "number" ? String(value) : fallback;

export interface DecisionRun {
  tool: string;
  stage: string;
  calls: JsonObject[];
  routing: JsonObject;
  switches: number;
}

export function decisionRuns(safeguards: JsonObject): DecisionRun[] {
  const groups = new Map<string, DecisionRun>();
  const group = (row: JsonObject) => {
    const tool = text(row.tool_use_id, "未记录工具 ID");
    const stage = text(row.stage, "未记录阶段");
    const key = JSON.stringify([tool, stage]);
    let value = groups.get(key);
    if (!value) { value = { tool, stage, calls: [], routing: {}, switches: 0 }; groups.set(key, value); }
    return value;
  };
  for (const value of Array.isArray(safeguards.runs) ? safeguards.runs : []) {
    const row = asObject(value);
    group(row).routing = asObject(row.routing);
  }
  for (const value of Array.isArray(safeguards.calls) ? safeguards.calls : []) {
    const row = asObject(value);
    const run = group(row);
    const previous = run.calls.at(-1);
    if (previous?.account_name && row.account_name && previous.account_name !== row.account_name) run.switches++;
    run.calls.push(row);
  }
  return [...groups.values()];
}

const reasons: Record<string, string> = {
  model_capacity: "模型容量不足", model_stream: "模型流中断", model_timeout: "模型超时",
  model_not_ready: "模型未就绪", quota_exceeded: "上游额度耗尽", throttling: "上游限流",
  service_unavailable: "上游服务不可用", internal_server: "上游内部错误", validation: "请求校验失败", unknown: "未分类错误",
  local_concurrency_limit: "账号并发已满",
  completed: "已获得真实判定", interrupted: "判定中断，结果未确认",
  account_budget_exhausted: "账号重试上限已用尽", accounts_exhausted: "候选账号已尝试完",
  no_available_account: "没有可用账号", selection_timeout: "等待可用账号超时",
  deadline_exhausted: "阶段总时间预算已用尽", terminal_decision_error: "判定响应无效，已停止",
  terminal_upstream_error: "上游返回不可重试错误", account_cooldown: "账号冷却中",
  same_account_retry: "同账号重试", different_account: "换号重试", select_next_account: "尝试选择下一账号",
  safe: "SAFE · 通过", unsafe: "UNSAFE · 有风险", abstain: "ABSTAIN · 无法判定",
  timeout: "超时", truncated: "响应不完整", refused: "上游拒绝判定", error: "上游或协议错误",
  invalid_decision: "判定格式无效", unexpected_tool: "判定返回了工具调用", upstream: "上游故障",
};
export function decisionLabel(value: unknown, fallback = "未记录") {
  const key = text(value, "");
  return reasons[key] || key || fallback;
}

export function decisionFailureLabel(call: JsonObject) {
  if (call.runtime_failure_class) return `Runtime · ${decisionLabel(call.runtime_failure_class)}`;
  if (call.failure_kind !== "upstream") return decisionLabel(call.failure_kind, "");
  const status = call.status_code;
  return status === 429 ? "上游限流" : status === 402 ? "账号额度耗尽" : status === 401 || status === 403 ? "账号认证或权限错误" : status === 408 || status === 504 ? "上游超时" : typeof status === "number" && status >= 500 ? "上游服务或连接故障" : "上游故障";
}
