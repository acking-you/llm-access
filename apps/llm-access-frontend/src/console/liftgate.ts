import type { JsonObject } from "./model";

const explanations: Record<string, string> = {
  entry_approved: "入口内容审核通过",
  handoff_approved: "转发前内容审核通过",
  review_blocked: "内容审核拒绝",
  review_failed: "审核超时、异常或未完成",
  moderation_disabled: "未开启内容审核",
  unreviewed: "缺少审核结果",
  policy_changed: "审核期间策略变更",
  invalid_mapping: "目标模型不符合节点要求",
  model_unavailable: "目标模型不在当前实例目录中",
  liftgate_rpm_exceeded: "60 秒额度已满",
  liftgate_limiter_unavailable: "限流服务不可用",
};

function record(value: unknown): JsonObject {
  return value && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : {};
}

function rejectedTurn(diagnostics: JsonObject, error: unknown): string {
  const failure = record(diagnostics.liftgate_failure);
  // Older events predate the structured failure. Only recognize the two
  // exact messages on an admitted Liftgate attempt.
  if (failure.reason === "instance_busy" || error === "upstream failed the turn (upstream_unavailable): Claude Code is busy. Finish an active turn before starting another session.") return "实例忙";
  if (failure.reason === "tool_turn_missing" || error === "upstream failed the turn (invalid_request): Claude Code tool result has no matching live turn. Check the instance, conversation, model and call IDs") return "工具结果未匹配活动会话";
  return "";
}

export function liftgateDecision(diagnostics: JsonObject, error?: unknown) {
  const report = record(diagnostics.liftgate);
  if (report.provider !== "liftgate-claude-code") return null;
  const admission = record(diagnostics.liftgate_admission);
  // A later Grok attempt may carry the preceding review result. It is never
  // evidence of another protected send without its own admission decision.
  if (report.approved === true && typeof admission.allowed !== "boolean") return null;
  const reason = String(admission.reason || report.reason || "");
  const allowed = report.approved === true && admission.allowed === true;
  const failure = allowed ? rejectedTurn(diagnostics, error) : "";
  const review = record(report.review);
  const mapping = record(report.mapping);
  const catalog = record(report.catalog_refresh);
  const contentOnly = review.review_policy === "liftgate_content_v1";
  const rationale = typeof review.review_rationale === "string" ? review.review_rationale : "";
  const reviewUsageId = typeof review.review_usage_event_id === "string" ? review.review_usage_event_id : "";
  const original = typeof report.requested_model === "string" ? report.requested_model : "";
  const mapped = typeof report.model === "string" ? report.model : "";
  const retry = Number(admission.retry_after_ms || 0);
  const detail = [
    explanations[reason] || "未取得明确授权",
    failure && record(diagnostics.liftgate_failure).retryable === false && "本节点不再重试",
    contentOnly && "仅内容审核", review.review_model && ("审核模型 " + review.review_model),
    review.review_failure_kind, review.review_risk_level,
    catalog.started === true && (catalog.updated ? "目录已更新" : "目录更新失败") + "（计入共享限额）",
    catalog.started === false && "目录未查询（限流）",
    !original && mapped, report.rpm && ("共享上限 " + report.rpm + " 次 / 60 秒"),
    retry > 0 && ("约 " + Math.ceil(retry / 1000) + " 秒后恢复"),
    !reviewUsageId && review.review_id && ("审核 ID " + review.review_id),
  ].filter(Boolean).join(" · ");
  const label = failure ? "Liftgate · " + failure : allowed ? "Liftgate · 审核通过" : "Liftgate · 已跳过";
  return { label, detail, allowed, failed: !!failure, limited: admission.allowed === false,
    rationale, reviewUsageId, original, mapped, mapping };
}

export function withLiftgate(steps: string[], enabled: boolean, model?: string) {
  const at = enabled ? steps.findIndex(name => /(?:^|[:/])grok(?:[-.]|$)/i.test(name.trim())) : -1;
  return at < 0 ? steps : [...steps.slice(0, at), "Liftgate（审核通过）" + (model ? " " + model : ""), ...steps.slice(at)];
}
