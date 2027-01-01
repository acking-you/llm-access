// The gateway owns both the rolling window and the next maintenance deadline.
// A browser clock is only used to advance the server's last known timestamp.
export type Billing = {
  used_percent: number | null;
  period: string | null;
  start: string | null;
  end: string | null;
  prepaid_cents: number | null;
  included_limit_cents: number | null;
  included_used_cents: number | null;
};
export type GrokAccount = {
  name: string;
  label: string | null;
  email: string | null;
  status: string;
  has_login: boolean;
  plan: string | null;
  models: string[];
  rpm_limit: number;
  max_concurrency: number | null;
  automatic: boolean;
  updated_at: number;
  observed_at: number | null;
  sync_failed: boolean;
  billing: Billing | null;
};
export type GrokLogin = {
  id: string;
  account: string | null;
  email: string | null;
  status: string;
  checked_at: number | null;
  created_at: number;
  needs_attention: boolean;
};
export type Inventory = {
  accounts: GrokAccount[];
  logins: GrokLogin[];
  generated_at: number;
  default_rpm: number;
};
export type Meter = {
  name: string;
  limit: number;
  key_count: number;
  enabled: boolean;
  started: number;
  pending: number;
  retry_after_ms: number;
  in_flight: number;
};
export type Schedule = {
  next_inventory_ms: number | null;
  inventory_interval_secs: number;
  next_policy_ms: number | null;
  policy_running: boolean;
};
export type Activity = {
  accounts: Meter[];
  generation: number;
  generated_at: number;
  schedule: Schedule;
};
export type NewAccount = {
  name: string;
  label: string | null;
  request_rpm_limit: number;
  request_max_concurrency: number | null;
};
export type Change =
  | { kind: "bind"; login: GrokLogin; settings: NewAccount }
  | { kind: "status"; account: GrokAccount; status: "active" | "disabled" }
  | { kind: "rpm"; account: GrokAccount; rpm: number }
  | { kind: "sync"; account: GrokAccount };

const china = new Intl.DateTimeFormat("zh-CN", {
  timeZone: "Asia/Shanghai", year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit",
  minute: "2-digit", second: "2-digit", hourCycle: "h23",
});

export function stamp(ms?: number | null, short = false): string {
  if (ms == null || !Number.isFinite(ms)) return "—";
  const formatted = china.format(ms).replaceAll("/", "-");
  return short ? formatted.slice(5, 16) : formatted;
}

export function remaining(ms: number) {
  const seconds = Math.ceil(Math.max(0, ms) / 1000);
  if (seconds < 60) return seconds + " 秒";
  if (seconds < 3600) return Math.floor(seconds / 60) + " 分 " + seconds % 60 + " 秒";
  const hours = Math.floor(seconds / 3600);
  if (hours >= 24) return Math.floor(hours / 24) + " 天 " + hours % 24 + " 小时";
  return hours + " 小时 " + Math.floor((seconds % 3600) / 60) + " 分";
}

function instant(raw: string | null | undefined) {
  if (!raw || !/(?:Z|[+-]\d\d:\d\d)$/i.test(raw)) return null;
  const value = Date.parse(raw);
  return Number.isFinite(value) ? value : null;
}

export function allowance(billing: Billing | null, now: number) {
  const start = instant(billing?.start);
  const end = instant(billing?.end);
  const invalid = start !== null && end !== null && start >= end;
  const expired = end !== null && now >= end;
  const future = start !== null && start > now;
  const type = billing?.period?.toUpperCase();
  const label = type === "USAGE_PERIOD_TYPE_WEEKLY" || type === "WEEKLY" ? "周额度"
    : type === "USAGE_PERIOD_TYPE_MONTHLY" || type === "MONTHLY" || (!type && billing?.included_limit_cents != null)
      ? "月额度" : "周期额度";
  const used = billing?.used_percent;
  const percent = used != null && Number.isFinite(used) && used >= 0 ? used : null;
  const historical = invalid || expired || future;
  return { label, start, end, percent, historical, exhausted: !historical && percent !== null && percent >= 100,
    reset: invalid ? "周期异常" : expired ? "周期已结束，待同步" : future ? "新周期尚未开始"
      : end === null ? "未提供重置时间" : remaining(end - now) + " 后重置" };
}

export function percentText(percent: number): string {
  if (percent > 0 && percent < 0.01) return "<0.01%";
  if (percent < 100 && percent > 99.99) return ">99.99%";
  return Number(percent.toFixed(2)) + "%";
}

export function nextCheck(account: GrokAccount, schedule: Schedule | undefined) {
  if (account.status !== "active" || !account.has_login) return "已暂停";
  if (!schedule) return "时间未知";
  if (schedule.next_inventory_ms == null || (account.automatic && schedule.policy_running)) return "同步中";
  const policy = account.automatic ? schedule.next_policy_ms : null;
  return stamp(Math.min(schedule.next_inventory_ms, policy ?? Infinity)).slice(5);
}

// Changes to the scheduling deadlines correspond to completed passes. Neither
// OAuth checks nor a full DB read are necessary on every activity sample.
export function inventoryChanged(previous: Activity, next: Activity, accounts: GrokAccount[]) {
  const a = previous.schedule, b = next.schedule;
  return previous.generation !== next.generation || a.next_inventory_ms !== b.next_inventory_ms && b.next_inventory_ms != null
    || (a.next_policy_ms !== b.next_policy_ms && b.next_policy_ms != null && accounts.some(v => v.status === "active" && v.automatic));
}

export function positive(raw: string, max = Number.MAX_SAFE_INTEGER) {
  const value = Number(raw);
  return /^[1-9]\d*$/.test(raw) && Number.isSafeInteger(value) && value <= max ? value : null;
}

const base = "/admin/cursor-gateway/grok/";
export const inventoryPath = base + "accounts";
export const activityPath = base + "activity";

export function operation(change: Change) {
  if (change.kind === "bind") {
    return { path: base + "logins/" + encodeURIComponent(change.login.id) + "/bind",
      init: { method: "POST", body: JSON.stringify(change.settings) } };
  }
  const path = inventoryPath + "/" + encodeURIComponent(change.account.name);
  if (change.kind === "sync") return { path: path + "/sync", init: { method: "POST" } };
  const field = change.kind === "rpm" ? { rpm_limit: change.rpm } : { status: change.status };
  return { path, init: { method: "PATCH", body: JSON.stringify({ expected_updated_at: change.account.updated_at, ...field }) } };
}

export function verified(change: Change, inventory: Inventory, activity: Activity) {
  const name = change.kind === "bind" ? change.settings.name : change.account.name;
  const account = inventory.accounts.find(a => a.name === name);
  const active = activity.accounts.find(a => a.name === name);
  if (!account || !active) return false;
  switch (change.kind) {
    case "rpm": return account.rpm_limit === change.rpm && active.limit === change.rpm;
    case "status": return account.status === change.status && active.enabled === (change.status === "active");
    case "sync": return !account.sync_failed && account.observed_at !== null && account.observed_at >= (change.account.observed_at ?? 0);
    case "bind": return active.enabled && inventory.logins.some(l => l.id === change.login.id && l.account === name)
      && account.max_concurrency === change.settings.request_max_concurrency
      && account.rpm_limit === change.settings.request_rpm_limit && active.limit === change.settings.request_rpm_limit;
  }
}
