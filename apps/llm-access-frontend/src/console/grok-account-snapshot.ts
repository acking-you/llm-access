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
  nextResetMs: number | null;
  remainingLabel: string;
}

function periodEndMs(value: unknown): number | null {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value !== "string" || !value.trim()) return null;
  const timestamp = Date.parse(value);
  return Number.isFinite(timestamp) ? timestamp : null;
}

function remainingLabel(usage: JsonObject | null): string {
  const period = nonempty(usage?.period_type) ?? "";
  if (period.includes("WEEKLY")) return "周限额剩余";
  if (period.includes("MONTHLY")) return "月限额剩余";
  return "剩余";
}

// GetGrokCreditsConfig omits a zero creditUsagePercent (proto3 JSON). grok-build
// therefore treats a live weekly/monthly window without that field as 0% used.
function creditUsedPercent(usage: JsonObject | null): number | null {
  const used = usage?.credit_usage_percent;
  if (typeof used === "number" && Number.isFinite(used) && used >= 0) return used;
  if (nonempty(usage?.period_end) || nonempty(usage?.period_start) || nonempty(usage?.period_type)) return 0;
  return null;
}

export function grokQuotaState(account: JsonObject, now = Date.now()): GrokQuotaState {
  const snapshot = record(account.upstream_snapshot);
  const usage = record(snapshot?.usage);
  const used = creditUsedPercent(usage);
  const remainingPercent = used === null ? null : Math.max(0, Math.min(100, 100 - used));
  const nextResetMs = periodEndMs(usage?.period_end);
  const label = remainingLabel(usage);
  if (nonempty(account.upstream_snapshot_error)) {
    return { kind: "refresh_failed", label: "刷新失败", tone: "warning", remainingPercent, nextResetMs, remainingLabel: label,
      description: snapshot ? "本次刷新失败，以下为上次保存的信息。" : "刷新失败，尚无可用额度信息。" };
  }
  if (!snapshot) {
    return { kind: "not_refreshed", label: "尚未刷新", tone: "info", remainingPercent: null, nextResetMs: null, remainingLabel: "剩余",
      description: "点击“刷新上游信息”获取套餐与额度。" };
  }
  if (!usage) {
    return { kind: "billing_failed", label: "额度获取失败", tone: "warning", remainingPercent: null, nextResetMs: null, remainingLabel: "剩余",
      description: "账号信息已更新，但额度信息未获取成功，请查看上游警告。" };
  }
  const end = nextResetMs ?? Number.NaN;
  if (Number.isFinite(end) && end <= now) {
    return { kind: "expired", label: "额度快照已过期", tone: "warning", remainingPercent, nextResetMs, remainingLabel: label,
      description: "快照所属周期已结束，请刷新后查看当前额度。" };
  }
  if (remainingPercent === null) {
    return { kind: "not_reported", label: "上游未提供额度", tone: "info", remainingPercent: null, nextResetMs, remainingLabel: label,
      description: "上游未返回用量百分比，当前剩余额度未知。订阅状态与额度数字分别展示。" };
  }
  return { kind: "reported", label: remainingPercent === 0 ? "套餐额度已用尽" : "额度已更新",
    tone: remainingPercent === 0 ? "warning" : "success", remainingPercent, nextResetMs, remainingLabel: label,
    description: "按 Grok Build 周/月限额计算剩余额度。" };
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
