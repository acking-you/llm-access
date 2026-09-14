import type { JsonObject, Tone } from "./model";

// Grok's /user enum is not the public subscription name. The backend stores the
// /settings display name in plan.name; this map only renders snapshots taken
// before that, and must stay aligned with grok_public_plan_name in
// llm-access-cursor-protocol.
const grokPlanLabels: Record<string, string> = {
  GrokPro: "SuperGrok",
  SuperGrokPro: "SuperGrok Heavy",
  SuperGrokLite: "SuperGrok Lite",
  SuperGrokPlus: "SuperGrok Plus",
  XPremiumPlus: "X Premium+",
  XPremium: "X Premium",
  XBasic: "X Basic",
};

function record(value: unknown): JsonObject | null {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : null;
}

function nonempty(value: unknown): string | null {
  return typeof value === "string" && value.trim() ? value.trim() : null;
}

export function accountPlanName(account: JsonObject): string {
  const snapshot = record(account.upstream_snapshot);
  const name = nonempty(record(snapshot?.plan)?.name) ?? nonempty(record(snapshot?.identity)?.subscription_tier);
  if (!name) return "上游未提供";
  return account.upstream_provider === "grok" && Object.hasOwn(grokPlanLabels, name) ? grokPlanLabels[name] : name;
}

export interface GrokQuotaState {
  kind: "not_refreshed" | "refresh_failed" | "billing_failed" | "expired" | "not_reported" | "reported";
  label: string;
  description: string;
  tone: Tone;
  remainingPercent: number | null;
}

export function grokQuotaState(account: JsonObject, now = Date.now()): GrokQuotaState {
  const snapshot = record(account.upstream_snapshot);
  const usage = record(snapshot?.usage);
  const used = usage?.credit_usage_percent;
  const remainingPercent = typeof used === "number" && Number.isFinite(used) && used >= 0
    ? Math.max(0, Math.min(100, 100 - used)) : null;
  if (nonempty(account.upstream_snapshot_error)) {
    return { kind: "refresh_failed", label: "刷新失败", tone: "warning", remainingPercent,
      description: snapshot ? "本次刷新失败，以下为上次保存的信息。" : "刷新失败，尚无可用额度信息。" };
  }
  if (!snapshot) {
    return { kind: "not_refreshed", label: "尚未刷新", tone: "info", remainingPercent: null,
      description: "点击“刷新上游信息”获取套餐与额度。" };
  }
  if (!usage) {
    return { kind: "billing_failed", label: "额度获取失败", tone: "warning", remainingPercent: null,
      description: "账号信息已更新，但额度信息未获取成功，请查看上游警告。" };
  }
  const end = typeof usage.period_end === "string" ? Date.parse(usage.period_end) : Number.NaN;
  if (Number.isFinite(end) && end <= now) {
    return { kind: "expired", label: "额度快照已过期", tone: "warning", remainingPercent,
      description: "快照所属周期已结束，请刷新后查看当前额度。" };
  }
  if (remainingPercent === null) {
    return { kind: "not_reported", label: "上游未提供额度", tone: "info", remainingPercent: null,
      description: "上游未返回用量百分比，当前剩余额度未知。订阅状态与额度数字分别展示。" };
  }
  return { kind: "reported", label: remainingPercent === 0 ? "套餐额度已用尽" : "额度已更新",
    tone: remainingPercent === 0 ? "warning" : "success", remainingPercent, description: "按上游返回的用量百分比计算。" };
}

export function grokRefreshFeedback(account: JsonObject): { message: string; tone: Tone } {
  const state = grokQuotaState(account);
  const snapshot = record(account.upstream_snapshot);
  const hasWarnings = Array.isArray(snapshot?.warnings) && snapshot.warnings.some((warning) => nonempty(warning));
  if (hasWarnings) {
    return { tone: "warning", message: `上游信息已更新，部分信息获取失败，请查看详情。${state.kind === "reported" ? "" : state.description}` };
  }
  return state.kind === "reported"
    ? { tone: "success", message: "上游信息已更新，额度数字已获取。" }
    : { tone: state.tone, message: `上游信息刷新已结束。${state.description}` };
}
