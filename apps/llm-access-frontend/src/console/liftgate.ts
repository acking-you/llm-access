import type { JsonObject } from "./model";

const explanations: Record<string, string> = {
  entry_approved: "入口内容审核通过",
  handoff_approved: "转发前内容审核通过",
  review_blocked: "内容审核拒绝",
  review_failed: "审核超时、异常或未完成",
  moderation_disabled: "未开启内容审核",
  unreviewed: "缺少审核结果",
  policy_changed: "审核期间策略变更",
  liftgate_rpm_exceeded: "60 秒额度已满",
  liftgate_limiter_unavailable: "限流服务不可用",
};

function record(value: unknown): JsonObject {
  return value && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : {};
}

export function liftgateDecision(diagnostics: JsonObject) {
  const report = record(diagnostics.liftgate);
  if (report.provider !== "liftgate-claude-code") return null;
  const admission = record(diagnostics.liftgate_admission);
  // A later Grok attempt may carry the preceding review result. It is never
  // evidence of another protected send without its own admission decision.
  if (report.approved === true && typeof admission.allowed !== "boolean") return null;
  const reason = String(admission.reason || report.reason || "");
  const allowed = report.approved === true && admission.allowed === true;
  const review = record(report.review);
  const retry = Number(admission.retry_after_ms || 0);
  const detail = [
    explanations[reason] || "未取得明确授权",
    review.review_model, report.model, report.rpm && ("共享上限 " + report.rpm + " 次 / 60 秒"),
    retry > 0 && ("约 " + Math.ceil(retry / 1000) + " 秒后恢复"),
    review.review_id && ("审核 ID " + review.review_id),
  ].filter(Boolean).join(" · ");
  return { label: allowed ? "Liftgate · 审核通过" : "Liftgate · 已跳过", detail, allowed, limited: admission.allowed === false };
}

export function withLiftgate(steps: string[], enabled: boolean) {
  const at = enabled ? steps.findIndex(name => /(?:^|[:/])grok(?:[-.]|$)/i.test(name.trim())) : -1;
  return at < 0 ? steps : [...steps.slice(0, at), "Liftgate（审核通过）", ...steps.slice(at)];
}
