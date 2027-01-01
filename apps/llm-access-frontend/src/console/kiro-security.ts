export const securityLabels = {
  auth_invalid: "新增认证失效", auth_recovered: "认证恢复",
  claude_lost: "失去 Claude", claude_recovered: "恢复 Claude",
  auth_warning: "401 待核实", suspended: "上游暂停",
  claude_restricted: "转为受限", claude_first_missing: "首次核验无 Claude",
} as const;

export type SecurityKind = keyof typeof securityLabels;
export type SecurityEvent = {
  id: number; account_name: string; kind: SecurityKind; source: string;
  previous_state: string | null; state: string; previous_at_ms: number | null; observed_at_ms: number;
};
type Count = { day_start_ms: number; kind: SecurityKind | null; accounts: number; changes: number };
export type SecurityBrief = {
  tracking_since_ms: number; day_start_ms: number; through_id: number;
  counts: Count[]; events: SecurityEvent[]; total: number; offset: number; limit: number;
};
export type SecurityQuery = { day: string; offset: number; kind?: SecurityKind; through_id?: number };
export const dayMs = 86_400_000;
export const securityDate = (time: number) => new Date(time + 28_800_000).toISOString().slice(0, 10);
export const midnight = (date: string) => Date.parse(date + "T00:00:00+08:00");

export function securityCount(brief: SecurityBrief, kind: SecurityKind | null, start = brief.day_start_ms) {
  if (start + dayMs <= brief.tracking_since_ms) return null;
  return brief.counts.find(row => row.day_start_ms === start && row.kind === kind)
    ?? { day_start_ms: start, kind, accounts: 0, changes: 0 };
}

export function securityWeek(brief: SecurityBrief) {
  return Array.from({ length: 7 }, (_, i) => {
    const ms = brief.day_start_ms - (6 - i) * dayMs;
    return { day: securityDate(ms), count: securityCount(brief, null, ms) };
  });
}

const stateLabels = new Map([
  ["auth_invalid", "需重登"], ["auth_warning", "401 待核实"], ["verified", "认证通过"],
  ["suspended", "已暂停"], ["available", "有权限"], ["absent", "无权限"], ["restricted", "受限"],
]);
const sources = new Map([
  ["balance", "余额核验"], ["refresh", "认证刷新"], ["upstream", "上游响应"], ["account", "账号状态"],
  ["request", "请求时核验"], ["nightly", "夜间核验"], ["manual", "手动核验"], ["catalog", "模型目录"],
]);
export const securityState = (value: string | null) => value ? stateLabels.get(value) ?? "未知" : "首次记录";
export const securitySource = (value: string) => sources.get(value) ?? "来源未知";
