import type { JsonObject } from "./model";

const explanations: Record<string, string> = {
  entry_approved: "入口内容审核通过",
  keyword_clear: "内容关键词未命中",
  keyword_scan_incomplete: "没有有效的内容关键词扫描结果",
  keyword_snapshot_unavailable: "内容词库不可用",
  keyword_snapshot_stale: "内容词库刷新失败",
  keyword_input_invalid: "无法完整检查内容",
  session_blocked: "会话已阻断",
  handoff_approved: "转发前内容审核通过",
  handoff_reused: "已核验上轮工具结果归属",
  review_expired: "原审核已过期",
  review_blocked: "内容审核拒绝",
  review_failed: "审核超时、异常或未完成",
  moderation_disabled: "未开启内容审核",
  unreviewed: "缺少审核结果",
  policy_changed: "审核期间策略变更",
  scope_conflict: "工具调用归属无法验证",
  mixed_source: "工具结果来自不同请求",
  invalid_reference: "缺少有效的 Usage 引用",
  invalid_mapping: "目标模型不符合节点要求",
  model_unavailable: "目标模型不在当前实例目录中",
  liftgate_rpm_exceeded: "60 秒额度已满",
  liftgate_quota_window: "Claude Code 订阅额度已耗尽",
  liftgate_upstream_429: "Claude Code 上游暂时限流",
  liftgate_limiter_unavailable: "限流服务不可用",
};

function record(value: unknown): JsonObject {
  return value && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : {};
}

function rejectedTurn(diagnostics: JsonObject, error: unknown): string {
  const failure = record(diagnostics.liftgate_failure);
  if (failure.reason === "prepare_timeout") return "回车前准备超时";
  if (failure.reason === "ack_timeout") return "回车后未收到确认";
  if (failure.reason === "input_unconfirmed" || error === "upstream failed the turn (connection): Claude Code did not confirm delivery of the exact input") return "输入未获精确确认";
  if (failure.reason === "legacy_buffer_limit") return "旧版缓冲区超限";
  if (failure.reason === "output_buffer_limit") return "显示输出超限";
  if (failure.reason === "event_queue_limit") return "事件队列超限";
  if (failure.reason === "terminal_limit") return "终端缓冲区超限";
  if (failure.reason === "incomplete_read") return "历史未完整加载";
  if (failure.reason === "already_received") return "这批结果已接收，未重复投递";
  // Older events predate the structured failure. Only recognize the two
  // exact messages on an admitted Liftgate attempt.
  if (failure.reason === "instance_busy" || error === "upstream failed the turn (upstream_unavailable): Claude Code is busy. Finish an active turn before starting another session."
    || error === "upstream failed the turn (upstream_unavailable): Claude Code is busy. Running turns and pending tool results occupy the available sessions.") return "实例忙";
  if (failure.reason === "tool_turn_missing" || error === "upstream failed the turn (invalid_request): Claude Code tool result has no matching live turn. Check the instance, conversation, model and call IDs") return "工具结果未匹配活动会话";
  if (record(diagnostics.liftgate_recovery).stage === "P3") return "本次未完成";
  return "";
}

export function liftgateDecision(diagnostics: JsonObject, error?: unknown) {
  const report = record(diagnostics.liftgate);
  if (report.provider !== "liftgate-claude-code") return null;
  const admission = record(diagnostics.liftgate_admission);
  const prior = record(diagnostics.liftgate_affinity);
  const priority = prior.priority === true && (prior.reason === "verified_tool_batch" || prior.reason === "verified_compacted_batch")
    && typeof prior.source_usage_id === "string" && /^llm-usage-[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}(?:-\d{1,4})?$/.test(prior.source_usage_id)
    && typeof prior.session_ref === "string" && /^[a-f0-9]{24}$/.test(prior.session_ref)
    && typeof prior.age_ms === "number" && Number.isSafeInteger(prior.age_ms) && prior.age_ms >= 0
    ? { age: prior.age_ms, session: prior.session_ref, usage: prior.source_usage_id } : null;
  // A later Grok attempt may carry the preceding review result. It is never
  // evidence of another protected send without its own admission decision.
  if (report.approved === true && typeof admission.allowed !== "boolean") return null;
  const reason = String(admission.reason || report.reason || "");
  const allowed = report.approved === true && admission.allowed === true;
  const quota = record(allowed ? diagnostics.liftgate_quota : admission.quota ?? report.quota);
  const quotaReason = String(quota.reason || "");
  const windowClosed = quotaReason === "liftgate_quota_window" || quotaReason === "liftgate_upstream_429";
  const reset = typeof quota.reset_ms === "number" && quota.reset_ms > 0 && Number.isSafeInteger(quota.reset_ms)
    ? new Date(quota.reset_ms) : null;
  const failure = allowed ? (windowClosed ? explanations[quotaReason] : rejectedTurn(diagnostics, error)) : "";
  const review = record(report.review);
  const mapping = record(report.mapping);
  const catalog = record(report.catalog_refresh);
  const scoped = review.review_policy === "liftgate_keywords_v2";
  const contentOnly = review.review_policy === "liftgate_content_v1" || scoped;
  const clear = scoped && review.keyword_checked === true && review.matched === false
    && review.keyword_action === "allow" && review.review_attempted === false;
  const matched = scoped && review.matched === true;
  const reused = matched && report.reason === "handoff_reused" && review.keyword_checked === true
    && review.review_reused === true && review.review_attempted === false && review.review_completed === true
    && review.review_outcome === "allow" && review.upstream_allowed === true;
  const scanMs = Number(review.keyword_scan_ms) + Number(review.tool_scan_ms || 0);
  const timing = (ms: number) => Number.isFinite(ms) && ms >= 0 ? ms > 0 ? ms.toLocaleString("zh-CN") + " ms" : "<1 ms" : "";
  const rationale = typeof review.review_rationale === "string" ? review.review_rationale : "";
  const reviewUsageId = typeof review.review_usage_event_id === "string" ? review.review_usage_event_id : "";
  const original = typeof report.requested_model === "string" ? report.requested_model : "";
  const mapped = typeof report.model === "string" ? report.model : "";
  const retry = Number(admission.retry_after_ms || 0);
  const count = (n: unknown, unit: string) => typeof n === "number" && Number.isSafeInteger(n) && n >= 0 ? n.toLocaleString("zh-CN") + unit : "—";
  const metrics = reused ? [
    ["已核验历史", count(review.prior_messages, " 条")],
    ["历史工具调用", count(review.prior_tool_calls, " 次")],
    ["新增工具调用", count(review.new_tool_calls, " 次") + " · 未命中"],
    ["本轮模型复核", "0 次"],
    ["原审核模型", typeof review.review_model === "string" ? review.review_model : "—"],
    ["距原审核", typeof review.review_age_ms === "number" ? count(Math.ceil(review.review_age_ms / 1000), " 秒") : "—"],
  ] : null;
  const validation = reused && typeof review.reuse_validation_ms === "number" && "复用校验 " + timing(review.reuse_validation_ms);
  const summary = [
    validation,
    explanations[reason] || "未取得明确授权",
    contentOnly && "仅内容审核",
    scoped && review.keyword_checked === true && timing(scanMs) && ("规则扫描 " + timing(scanMs)),
    report.rpm && ("共享上限 " + report.rpm + " 次 / 60 秒"),
  ].filter(Boolean).join(" · ");
  const detail = [
    validation,
    explanations[reason] || "未取得明确授权",
    windowClosed && allowed && explanations[quotaReason],
    windowClosed && quota.window === "five_hour" && "5 小时额度",
    windowClosed && quota.window === "seven_day" && "7 天额度",
    windowClosed && !allowed && "已直接跳过，未向该节点发送请求",
    windowClosed && reset && Number.isFinite(reset.getTime()) && ("预计恢复 " + reset.toLocaleString("zh-CN", { hour12: false })),
    failure && record(diagnostics.liftgate_failure).retryable === false && "本节点不再重试",
    contentOnly && "仅内容审核",
    scoped && review.keyword_checked === true && timing(scanMs) && ("规则扫描 " + timing(scanMs)),
    clear && "模型复核 0 次",
    reused && ("历史 " + review.prior_messages + " 条 · 工具调用 " + review.prior_tool_calls + " 次"),
    reused && ("新增 " + review.new_tool_calls + " 次工具调用未命中 · 本轮模型复核 0 次"),
    reused && typeof review.review_age_ms === "number" && ("距原审核 " + Math.ceil(review.review_age_ms / 1000) + " 秒"),
    matched && !reused && (review.match_scope === "tool_call" ? "工具参数命中关键词" : "入口命中关键词"),
    matched && !reused && timing(Number(review.review_latency_ms)) && ("模型复核 " + timing(Number(review.review_latency_ms))),
    review.review_model && ("审核模型 " + review.review_model),
    review.review_failure_kind, review.review_risk_level,
    catalog.started === true && (catalog.updated ? "目录已更新" : "目录更新失败") + "（计入共享限额）",
    catalog.started === false && "目录未查询（限流）",
    !original && mapped, report.rpm && ("共享上限 " + report.rpm + " 次 / 60 秒"),
    retry > 0 && ("约 " + Math.ceil(retry / 1000) + " 秒后恢复"),
    !reviewUsageId && review.review_id && ("审核 ID " + review.review_id),
  ].filter(Boolean).join(" · ");
  const label = failure ? "Liftgate · " + failure : allowed && reused ? "Liftgate · 沿用审核" : allowed && clear ? "Liftgate · 规则通过" : allowed && matched ? "Liftgate · 复核通过" : allowed ? "Liftgate · 审核通过" : "Liftgate · 已跳过";
  const actual = record(diagnostics.moderation_fallback).target_provider;
  const limited = !allowed && (!actual || actual === report.provider) && (admission.allowed === false || windowClosed);
  return { label, detail, allowed, failed: !!failure, limited, priority,
    rationale, reviewUsageId, reused, metrics, summary, original, mapped, mapping };
}

export function withLiftgate(steps: string[], enabled: boolean, model?: string) {
  const at = enabled ? steps.findIndex(name => /(?:^|[:/])grok(?:[-.]|$)/i.test(name.trim())) : -1;
  return at < 0 ? steps : [...steps.slice(0, at), "Liftgate（审核通过）" + (model ? " " + model : ""), ...steps.slice(at)];
}
