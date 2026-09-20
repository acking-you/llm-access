import type { JsonObject } from "./model.ts";

const object = (value: unknown): JsonObject => value !== null && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : {};
const rows = (value: unknown): JsonObject[] => Array.isArray(value) ? value.filter((entry) => Object.keys(object(entry)).length > 0) : [];
const number = (value: unknown) => typeof value === "number" && Number.isFinite(value) ? Math.max(0, value) : 0;

export const codexDecisionLabels: Record<string, string> = {
  queued: "进入账号队列", admitted: "获得账号", admission_rejected: "账号准入拒绝",
  precommit_failure: "输出前上游失败", stream_committed: "开始转发响应",
  retry_account: "切换账号", retry_same_account: "原账号重试", retry_stopped: "停止重试",
};

export const codexReasonLabels: Record<string, string> = {
  account_concurrency: "并发已满", account_rpm: "RPM 已满", account_pacing: "发送间隔未到",
  account_cooldown: "账号冷却", model_limit_cooldown: "模型额度冷却", model_overload_cooldown: "模型过载冷却",
  non_retryable: "错误不允许重试", attempt_limit: "达到账号尝试上限", candidate_exhausted: "没有其他候选账号",
  downstream_committed: "已开始转发，不能重放请求", retryable: "错误允许换号",
  single_account_overload: "无其他账号，执行有界过载重试", event_limit: "达到前置事件数量上限",
  byte_limit: "达到前置缓冲字节上限", output_or_unknown_event: "收到输出或非前置事件",
  codex_admission_timeout: "账号等待预算耗尽", codex_admission_queue_full: "账号队列已满",
  codex_no_eligible_account: "可选账号已耗尽", server_is_overloaded: "模型过载或过载冷却",
  codex_all_routes_cooling_down: "选号受冷却限制", account_rpm_limit_exceeded: "RPM 在预算内无法恢复",
  account_pacing_limit: "发送间隔在预算内无法恢复", root_age: "根达到轮换年龄", excess_roots: "根池可逐步收缩",
  restore_failed: "会话恢复失败", snapshot_failed: "会话快照写入失败",
};

export function codexPoolRejection(diagnostics: JsonObject) {
  const rejection = object(diagnostics.codex_pool_rejection);
  if (rejection.source !== "local_route_selection") return null;
  const blockers = Object.entries(object(rejection.blocker_counts))
    .filter(([, count]) => typeof count === "number" && Number.isSafeInteger(count) && count > 0)
    .map(([reason, count]) => ({ reason, label: codexReasonLabels[reason] ?? reason, count: count as number }));
  return {
    blockers,
    earliestRetryMs: typeof rejection.earliest_retry_after_ms === "number" && Number.isFinite(rejection.earliest_retry_after_ms)
      ? Math.max(0, rejection.earliest_retry_after_ms) : null,
  };
}

export function codexUsageEvidence(diagnostics: JsonObject) {
  const events = rows(diagnostics.codex_attempt_events);
  const admission = object(diagnostics.codex_admission);
  const lastStop = events.filter((event) => event.decision === "retry_stopped" || event.decision === "admission_rejected").at(-1);
  return {
    events,
    queued: admission.queued === true || events.some((event) => event.decision === "queued"),
    waitMs: number(admission.wait_ms),
    precommitFailures: events.filter((event) => event.decision === "precommit_failure").length,
    failovers: events.filter((event) => event.decision === "retry_account").length,
    stopReason: typeof lastStop?.reason === "string" ? lastStop.reason : "",
    rotations: rows(diagnostics.codex_session_events).filter((event) => event.decision === "draining_root").length,
  };
}

export function codexUsageSummary(usageRows: JsonObject[]) {
  const summary = { requests: 0, queued: 0, waitMs: 0, precommitFailures: 0, failovers: 0, stopped: 0, rotations: 0 };
  for (const row of usageRows) {
    if (row.provider_type !== "codex") continue;
    summary.requests++;
    let diagnostics: JsonObject = {};
    try { diagnostics = object(typeof row.routing_diagnostics_json === "string" ? JSON.parse(row.routing_diagnostics_json) : row.routing_diagnostics_json); } catch { /* Historical rows may have no diagnostics. */ }
    const evidence = codexUsageEvidence(diagnostics);
    summary.queued += Number(evidence.queued);
    summary.waitMs += evidence.waitMs;
    summary.precommitFailures += evidence.precommitFailures;
    summary.failovers += evidence.failovers;
    summary.stopped += Number(!!evidence.stopReason);
    summary.rotations += evidence.rotations;
  }
  return summary;
}

// These values are snapshots captured at dispatch, never current admin config.
export function turnStateProxyLabel(value: unknown): string {
  const proxy = object(value);
  if (proxy.kind === "model_chain") return "独立模型链（出口见关联 Provider 请求）";
  if (proxy.kind === "direct") return "直连";
  if (proxy.kind === "default") return "未显式绑定代理（HTTP 可能继承进程代理）";
  if (proxy.kind !== "proxy") return "未记录";
  const name = typeof proxy.name === "string" ? proxy.name : "";
  const endpoint = typeof proxy.endpoint === "string" ? proxy.endpoint : "";
  return [name, endpoint].filter(Boolean).join(" · ") || "代理（地址未记录）";
}

export function turnStateSettingLabel(value: unknown): string {
  return value === true ? "已开启" : value === false ? "已关闭" : "未记录";
}
