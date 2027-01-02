// Only explicit per-account catalog evidence can establish Claude membership.
export type Catalog = {
  model_count: number;
  age_ms: number;
  claude: { id: string; condition: "available" | "consent" | "cooldown" }[];
};

export type LastRequest = {
  protocol: string;
  scope: string;
  model: string | null;
  started_at_ms: number;
  elapsed_ms: number | null;
  status_code: number | null;
  outcome: string;
  layer_status: number | null;
  usage_id: string | null;
};

export type Absence = { first_at_ms: number; through_ms: number; source: "catalog" | "archive" | "snapshot" };
type Rotation = {
  enabled: boolean;
  inventory_stale: boolean;
  eligible: number;
  window_start_ms: number;
  window_seconds: number;
  interval_ms: number;
  refreshed: number;
  skipped: number;
  failed: number;
};

type AccountRow = {
  first_claude_absence?: Absence | null;
  last_claude_denial?: { at_ms: number; model: string } | null;
  next_catalog_check_at_ms?: number | null;
  name: string;
  provider: string | null;
  auth_method: string;
  enabled: boolean;
  issue_kind: "reauth" | "auth_401" | "disabled" | "error" | "suspended" | null;
  issue_at_ms: number | null;
  cache_status: string;
  last_checked_at: number | null;
  last_success_at: number | null;
  remaining: number | null;
  credit_floor: number;
  skip_reason: "disabled" | "unknown_balance" | "depleted" | "unhealthy" | null;
  catalog: Catalog | null;
  in_flight: number;
  concurrency_limit: number;
  sessions?: { occupied: number; running: number; limit: number; idle_seconds: number };
  rpm: { started: number; pending: number; retry_after_ms: number };
  rpm_limit: number;
  refusal_hold?: import("./kiro-refusals").RefusalHold | null;
  account_cooldown_ms: number;
  proxy_cooldown_ms: number;
  pacing_ms: number;
  last_metered: { model: string; last_used_at_ms: number } | null;
  last_request: LastRequest | null;
};

export type AccessPage = {
  accounts: AccountRow[];
  generated_at: number;
  batch_size: number;
  catalog_ttl_seconds: number;
  empty_ttl_seconds: number;
  history_available: boolean;
  absence_history_available?: boolean;
  rotation?: Rotation;
  offset: number;
  total: number;
  has_more: boolean;
};

export const checkLabels = {
  refreshed: "已更新", cached: "复用目录", skipped: "已跳过", busy: "并发已满或核验繁忙",
  cooldown: "冷却中", rpm: "RPM 已满", unavailable: "路由不可用", failed: "目录请求失败",
  suspended: "上游暂停账号", timeout: "核验超时",
};
export type Check = { name: string; outcome: keyof typeof checkLabels; catalog: Catalog | null };
export type CheckPage = { results: Check[]; generated_at: number };

export const accessLabels = {
  available: "有 Claude", limited: "授权受限", absent: "无 Claude", unknown: "待核验", skipped: "暂跳过",
};
export type Access = keyof typeof accessLabels;
export const stateLabels = {
  ready: "就绪", busy: "并发已满", rpm: "RPM 已满", cooling: "冷却中",
  reserve: "触及保留线", depleted: "积分耗尽", disabled: "已禁用",
  unknown_balance: "余额未知", unhealthy: "状态异常",
};
export const issueLabels = {
  suspended: "上游暂停", reauth: "需重新登录", auth_401: "401 待核实", disabled: "已禁用", error: "账号异常",
};
export type State = keyof typeof stateLabels;
export type Account = AccountRow & { observedAt: number; checkedAt: number | null; expiresAt: number };
export type Inventory = {
  rows: Account[];
  serverTime: number;
  receivedAt: number;
  ttl: number;
  emptyTtl: number;
  batch: number;
  historyAvailable: boolean;
  absenceHistoryAvailable: boolean;
  rotation?: Rotation;
};
export type Evidence = "latest" | "day";
export const dayMs = 86_400_000;

// Refresh a long-lived page once, after the nightly sweep finishes in UTC+8.
export function nextDashboardRead(now: number, windowSeconds = 1800) {
  const offset = 8 * 3_600_000 - windowSeconds * 1000 - 15_000;
  return (Math.floor((now + offset) / dayMs) + 1) * dayMs - offset;
}

const beijing = new Intl.DateTimeFormat("sv-SE", {
  timeZone: "Asia/Shanghai", year: "numeric", month: "2-digit", day: "2-digit",
  hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
});
export const localStamp = (ms: number) => beijing.format(ms);

export function absenceTime(first: Absence, short = false) {
  const start = localStamp(first.first_at_ms);
  const end = localStamp(first.through_ms);
  const from = start.slice(short ? 5 : 0, short || first.through_ms > first.first_at_ms ? 16 : 19);
  if (first.through_ms === first.first_at_ms || start.slice(0, 16) === end.slice(0, 16)) return from;
  return from + "–" + end.slice(start.slice(0, 10) === end.slice(0, 10) ? 11 : 0, 16);
}
export type AccountView = Account & {
  email?: string | null;
  login: string;
  state: State;
  access: Access;
  recentAt: number;
  stale: boolean;
  active24h: boolean;
  canCheck: boolean;
};

function timing(catalog: Catalog | null, at: number, ttl: number, emptyTtl: number) {
  const checkedAt = catalog ? at - catalog.age_ms : null;
  return { checkedAt, expiresAt: checkedAt === null ? 0 : checkedAt + (catalog?.model_count ? ttl : emptyTtl) * 1000 };
}

export async function loadInventory(
  fetchPage: (offset: number, signal: AbortSignal) => Promise<AccessPage>,
  signal: AbortSignal,
): Promise<Inventory> {
  const byName = new Map<string, Account>();
  let total: number | undefined;
  let historyAvailable = true;
  let absenceHistoryAvailable = true;
  const mismatch = new Error("账号列表在读取时发生变化，请刷新重试。");
  while (true) {
    signal.throwIfAborted();
    const page = await fetchPage(byName.size, signal);
    signal.throwIfAborted();
    total ??= page.total;
    if (!Number.isSafeInteger(total) || total < 0 || total !== page.total || page.offset !== byName.size ||
        !Array.isArray(page.accounts) || (page.has_more && page.accounts.length === 0) ||
        !Number.isSafeInteger(page.batch_size) || page.batch_size < 1 || page.batch_size > 12 ||
        !(page.catalog_ttl_seconds > 0 && page.empty_ttl_seconds > 0 && page.generated_at > 0)) throw mismatch;
    historyAvailable &&= page.history_available;
    absenceHistoryAvailable &&= page.absence_history_available === true;
    for (const row of page.accounts) {
      if (!row.name || byName.has(row.name) || byName.size >= total) throw mismatch;
      byName.set(row.name, { ...row, observedAt: page.generated_at,
        ...timing(row.catalog, page.generated_at, page.catalog_ttl_seconds, page.empty_ttl_seconds) });
    }
    if (page.has_more !== (byName.size < total)) throw mismatch;
    if (!page.has_more) return {
      rows: [...byName.values()], serverTime: page.generated_at, receivedAt: Date.now(), batch: page.batch_size,
      ttl: page.catalog_ttl_seconds, emptyTtl: page.empty_ttl_seconds, historyAvailable,
      absenceHistoryAvailable, rotation: page.rotation,
    };
  }
}

export function applyChecks(view: Inventory, names: string[], page: CheckPage): Inventory {
  const checks = new Map(page.results.map(item => [item.name, item]));
  if (checks.size !== names.length || page.results.length !== names.length || !page.generated_at ||
      names.some(name => !checks.has(name))) throw new Error("目录核验结果不完整，请重新读取。");
  const rows = view.rows.map(row => {
    const catalog = checks.get(row.name)?.catalog;
    if (!catalog) return row;
    return { ...row, catalog, ...timing(catalog, page.generated_at, view.ttl, view.emptyTtl) };
  });
  return { ...view, rows, serverTime: page.generated_at, receivedAt: Date.now() };
}

export function loginLabel(provider: string | null, method: string): string {
  const prefix = provider?.trim() || method.trim();
  switch (prefix.toLowerCase().replace(/[ _-]/g, "")) {
    case "github": return "GitHub";
    case "google": return "Google";
    case "awsbuilderid":
    case "builderid": return "Builder ID";
    case "aws": return "AWS";
    case "idc": return "IDC";
    case "social": return "Social";
    default: return prefix || "未知";
  }
}

function accountState(account: Account, elapsed: number): State {
  if (!account.enabled) return "disabled";
  if (account.skip_reason) return account.skip_reason;
  if (account.remaining === null) return "unknown_balance";
  if (account.remaining <= 0) return "depleted";
  if (account.remaining <= account.credit_floor) return "reserve";
  if (Math.max(account.account_cooldown_ms, account.proxy_cooldown_ms, account.pacing_ms) > elapsed) return "cooling";
  if (account.in_flight >= account.concurrency_limit) return "busy";
  if (account.rpm.retry_after_ms > elapsed) return "rpm";
  return "ready";
}

export function describeAccount(account: Account, now: number, evidence: Evidence): AccountView {
  const stale = !!account.catalog && now - (account.checkedAt ?? 0) >= dayMs;
  const elapsed = Math.max(0, now - account.observedAt);
  const state = accountState(account, elapsed);
  const skip = !account.enabled || !!account.skip_reason || account.remaining === null || account.remaining <= 0;
  const catalog = evidence === "latest" || !stale ? account.catalog : null;
  let access: Access = skip ? "skipped" : "unknown";
  if (!skip && catalog && catalog.model_count > 0) {
    access = !catalog.claude.length ? "absent" : catalog.claude.some(m => m.condition === "available") ? "available" : "limited";
  }
  const recentAt = Math.max(account.last_request?.started_at_ms ?? 0, account.last_metered?.last_used_at_ms ?? 0);
  return {
    ...account, state, access, recentAt, stale, login: loginLabel(account.provider, account.auth_method),
    active24h: recentAt > 0 && recentAt > now - 86_400_000,
    canCheck: !skip && state === "ready",
  };
}

export function failedRequest(request: LastRequest | null) {
  return !!request && (["cancelled", "timeout", "transport_error"].includes(request.outcome)
    || (request.status_code ?? 0) >= 400 || (request.layer_status ?? 0) >= 400);
}

export type Activity = "everAbsent" | "recovered" | "denied" | "all" | "enabled" | "last24h" | "inFlight" | "failed" | "unseen" | "blocked" | "reauth" | "auth_401" | "suspended" | State;
export type Filters = { login: string; access: Access | "all"; status: Activity; search: string };
export const allAccounts: Filters = { login: "", access: "all", status: "all", search: "" };

export function matchesAccount(row: AccountView, filters: Filters) {
  if (filters.login && filters.login !== row.login) return false;
  if (filters.access !== "all" && row.access !== filters.access) return false;
  const query = filters.search.trim().toLowerCase();
  if (query && ![row.name, row.email, row.login, row.provider, row.auth_method, row.last_request?.model,
    row.last_metered?.model, ...row.catalog?.claude.map(m => m.id) ?? []].some(s => s?.toLowerCase().includes(query))) return false;
  switch (filters.status) {
    case "all": return true;
    case "everAbsent": return !!row.first_claude_absence;
    case "recovered": return !!row.first_claude_absence && row.access === "available"
      && (row.checkedAt ?? 0) > row.first_claude_absence.through_ms;
    case "denied": return !!row.last_claude_denial;
    case "enabled": return row.enabled;
    case "last24h": return row.active24h;
    case "inFlight": return row.in_flight > 0;
    case "failed": return failedRequest(row.last_request);
    case "unseen": return !row.recentAt;
    case "blocked": return row.enabled && row.state !== "ready";
    case "reauth":
    case "auth_401":
    case "suspended": return row.issue_kind === filters.status;
    default: return row.state === filters.status;
  }
}

export const orders = { access: "权限优先", recent: "最近活跃", balance: "剩余积分", absence: "最早发现缺失", name: "账号名称" };
export type Order = keyof typeof orders;
const rank: Record<Access, number> = { available: 0, limited: 1, absent: 2, unknown: 3, skipped: 4 };
const collator = new Intl.Collator("zh-CN", { numeric: true, sensitivity: "base" });
export function compareAccounts(order: Order) {
  return (a: AccountView, b: AccountView) => {
    if (order === "access") {
      const diff = rank[a.access] - rank[b.access] || Number(b.state === "ready") - Number(a.state === "ready");
      if (diff) return diff;
    }
    if (order === "absence") {
      const diff = (a.first_claude_absence?.first_at_ms ?? Infinity) - (b.first_claude_absence?.first_at_ms ?? Infinity);
      if (diff) return diff;
    }
    if (order === "balance" && a.remaining !== b.remaining) return (b.remaining ?? -Infinity) - (a.remaining ?? -Infinity);
    if (order !== "name" && b.recentAt !== a.recentAt) return b.recentAt - a.recentAt;
    return collator.compare(a.name, b.name);
  };
}

export function counts(rows: AccountView[]) {
  const result: Record<Access, number> = { available: 0, limited: 0, absent: 0, unknown: 0, skipped: 0 };
  for (const row of rows) result[row.access]++;
  return result;
}

export type EmailPage = {
  offset: number; total: number; has_more: boolean;
  accounts: { name: string; email?: string | null }[];
};

// Keep only the two lookup fields from the private account pool, never the full records.
export async function loadAccountEmails(
  fetchPage: (offset: number, signal: AbortSignal) => Promise<EmailPage>,
  expected: Set<string>, signal: AbortSignal,
) {
  const emails = new Map<string, string | null>();
  const mismatch = new Error("账号池已变化，请重新读取账号。");
  while (emails.size < expected.size) {
    signal.throwIfAborted();
    const page = await fetchPage(emails.size, signal);
    signal.throwIfAborted();
    if (page.offset !== emails.size || page.total !== expected.size || !page.accounts.length ||
        page.accounts.length > 200) throw mismatch;
    for (const { name, email } of page.accounts) {
      if (!expected.has(name) || emails.has(name)) throw mismatch;
      emails.set(name, email?.trim() || null);
    }
    if (page.has_more !== (emails.size < expected.size)) throw mismatch;
  }
  return emails;
}
