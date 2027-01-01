export type CreditGroup = {
  identities: number;
  funded: number;
  limited: number;
  missing: number;
  stale: number;
  manual: number;
  incomplete: number;
  provider_missing: number;
  provider_remaining: number;
  provider_limit: number;
  remaining: number;
  above_floor: number;
  oldest_ms: number | null;
  latest_ms: number | null;
};

export type CreditOverview = {
  as_of_ms: number;
  enabled_rows: number;
  disabled_rows: number;
  aliases: number;
  unidentified: number;
  total: CreditGroup;
  claude: CreditGroup;
  limited: CreditGroup;
  absent: CreditGroup;
  unknown: CreditGroup;
  disabled: CreditGroup;
};

export type Spend = {
  catalog_records?: number;
  requests: number;
  reviews: number;
  missing: number;
  metered: number;
  metered_reviews: number;
  credits: number;
  review_credits: number;
};

export type KeySpend = Spend & { key_id: string; key_name: string; last_at_ms: number };
export type CreditDay = {
  archive?: {
    recovered_segments: number;
    unavailable_segments: number;
    incomplete_hours: boolean[];
    unallocated: Spend;
  };
  as_of_ms: number;
  start_ms: number;
  end_ms: number;
  totals: Spend;
  hourly: Spend[];
  keys: KeySpend[];
};

const numbers = new Intl.NumberFormat("en-US", { maximumFractionDigits: 2 });
const precise = new Intl.NumberFormat("en-US", { maximumFractionDigits: 6 });
export function credits(value: number, full = false) {
  if (!Number.isFinite(value)) return "—";
  if (value > 0 && value < 0.000001) return "< 0.000001";
  return (full || (value > 0 && value < 1) ? precise : numbers).format(value);
}

export function metered(totals: Spend, review = false, full = false) {
  const known = review ? totals.metered_reviews : totals.metered;
  const count = review ? totals.reviews : totals.reviews + totals.requests;
  const value = review ? totals.review_credits : totals.credits;
  if (!known && count > 0 && !(totals.catalog_records && value > 0)) return "—";
  return credits(value, full);
}

export function hourCredits(day: CreditDay, index: number) {
  const hour = day.hourly[index];
  if (!hour) return "—";
  const partial = day.archive?.incomplete_hours[index];
  if (partial && !hour.metered) return "缺明细";
  return (partial ? "≥ " : "") + metered(hour) + " 积分";
}

export function balance(group: CreditGroup) {
  const known = group.identities - group.provider_missing;
  return group.identities > 0 && known === 0 ? "—" : credits(group.provider_remaining);
}

export function portion(n: number, total: number) {
  return total > 0 ? Math.min(100, Math.max(0, n * 100 / total)) : 0;
}

export function beijing(timestamp: number, date = false) {
  const shifted = new Date(timestamp + 8 * 3600_000).toISOString();
  return date ? shifted.slice(0,10) : shifted.slice(11,19);
}

// The Usage filter uses local datetime inputs. Preserve the absolute UTC+8
// boundaries, even in a browser set to a different time zone.
function localBoundary(time: number) {
  return new Date(time - new Date(time).getTimezoneOffset() * 60000).toISOString().slice(0,19);
}

export function usageByKey(key: string, day: Pick<CreditDay, "start_ms" | "end_ms">) {
  return "/console/usage?" + new URLSearchParams({
    provider: "kiro", key, source: "all",
    start: localBoundary(day.start_ms), end: localBoundary(day.end_ms),
  });
}
