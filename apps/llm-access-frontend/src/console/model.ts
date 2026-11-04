export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonValue[] | JsonObject;

export interface JsonObject {
  [key: string]: JsonValue;
}

export type Tone = "neutral" | "info" | "success" | "warning" | "danger";

export function isObject(value: unknown): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function asObject(value: unknown): JsonObject {
  return isObject(value) ? value : {};
}

export function asArray(value: unknown): JsonValue[] {
  return Array.isArray(value) ? (value as JsonValue[]) : [];
}

export function text(value: unknown, fallback = "—"): string {
  if (typeof value === "string") return value || fallback;
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  return fallback;
}

export function numberValue(value: unknown, fallback = 0): number {
  return typeof value === "number" && Number.isFinite(value) ? value : fallback;
}

export function formatCredit(value: unknown, bound?: "upper" | "lower"): string {
  const amount = numberValue(value);
  if (!bound) return amount.toFixed(2);
  const cents = amount * 100;
  if (!Number.isFinite(cents)) return amount.toFixed(2);
  return ((bound === "upper" ? Math.ceil(cents) : Math.floor(cents)) / 100).toFixed(2);
}

export function boolValue(value: unknown, fallback = false): boolean {
  return typeof value === "boolean" ? value : fallback;
}

export function pathValue(value: unknown, path: string): unknown {
  return path.split(".").reduce<unknown>((current, key) => {
    if (!isObject(current)) return undefined;
    return current[key];
  }, value);
}

export function listAt(value: unknown, key: string): JsonObject[] {
  const rows = pathValue(value, key);
  if (!Array.isArray(rows)) return [];
  return rows.filter(isObject);
}

export function compactNumber(value: unknown): string {
  const numeric = numberValue(value);
  return new Intl.NumberFormat("zh-CN", {
    notation: Math.abs(numeric) >= 10_000 ? "compact" : "standard",
    maximumFractionDigits: 2,
  }).format(numeric);
}

export function formatBytes(value: unknown): string {
  const bytes = numberValue(value);
  if (bytes <= 0) return "0 B";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  const index = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  const amount = bytes / 1024 ** index;
  return `${amount.toFixed(amount >= 100 || index === 0 ? 0 : amount >= 10 ? 1 : 2)} ${units[index]}`;
}

export function formatDuration(value: unknown): string {
  if (typeof value !== "number" || !Number.isFinite(value)) return "—";
  const ms = value;
  if (ms < 1_000) return `${Math.round(ms)} ms`;
  if (ms < 60_000) return `${(ms / 1_000).toFixed(ms >= 10_000 ? 1 : 2)} s`;
  if (ms < 3_600_000) return `${(ms / 60_000).toFixed(1)} min`;
  return `${(ms / 3_600_000).toFixed(1)} h`;
}

export function formatMicroseconds(value: unknown): string {
  const us = Math.max(0, numberValue(value));
  if (us < 1_000) return `${Math.round(us)} µs`;
  if (us < 1_000_000) return `${(us / 1_000).toFixed(us < 10_000 ? 2 : 1)} ms`;
  return `${(us / 1_000_000).toFixed(2)} s`;
}

export function formatTime(value: unknown): string {
  const timestamp = numberValue(value);
  if (!timestamp) return "—";
  return new Intl.DateTimeFormat("zh-CN", {
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  }).format(new Date(timestamp));
}

export function formatPercent(value: unknown, fraction = false): string {
  if (typeof value !== "number" || !Number.isFinite(value)) return "—";
  const numeric = value;
  return `${(fraction ? numeric * 100 : numeric).toFixed(1)}%`;
}

export function statusTone(value: unknown): Tone {
  const normalized = text(value, "").toLowerCase();
  if (
    normalized.includes("active") ||
    normalized.includes("healthy") ||
    normalized.includes("success") ||
    normalized === "ok" ||
    normalized === "completed" ||
    normalized === "reachable" ||
    normalized === "running"
  ) {
    return "success";
  }
  if (
    normalized.includes("fail") ||
    normalized.includes("error") ||
    normalized.includes("ban") ||
    normalized.includes("unavailable") ||
    normalized.includes("reject") ||
    normalized === "disabled"
  ) {
    return "danger";
  }
  if (
    normalized.includes("pending") ||
    normalized.includes("queue") ||
    normalized.includes("review") ||
    normalized.includes("cooldown") ||
    normalized.includes("warning")
  ) {
    return "warning";
  }
  if (normalized.includes("refresh") || normalized.includes("processing")) return "info";
  return "neutral";
}

export function stableId(row: JsonObject, index: number): string {
  return text(row.id ?? row.name ?? row.model_id ?? row.request_id ?? row.event_id, String(index));
}

export function queryString(values: Record<string, string | number | boolean | null | undefined>): string {
  const query = new URLSearchParams();
  Object.entries(values).forEach(([key, value]) => {
    if (value === undefined || value === null || value === "" || value === false) return;
    query.set(key, String(value));
  });
  const encoded = query.toString();
  return encoded ? `?${encoded}` : "";
}

function isBlankSecretValue(value: JsonValue | undefined): boolean {
  return value === undefined || value === null || value === "";
}

export function isWriteOnlySecretKey(key: string): boolean {
  return /(?:^|_)(api_key|password|secret|token)$/i.test(key);
}

export function jsonEqual(left: JsonValue | undefined, right: JsonValue | undefined): boolean {
  if (Object.is(left, right)) return true;
  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) return false;
    return left.every((item, index) => jsonEqual(item, right[index]));
  }
  if (isObject(left) && isObject(right)) {
    const keys = new Set([...Object.keys(left), ...Object.keys(right)]);
    for (const key of keys) {
      if (!jsonEqual(left[key], right[key])) return false;
    }
    return true;
  }
  return false;
}

export function sparsePatch(current: JsonValue, initial?: JsonValue): JsonObject {
  if (!isObject(current)) return {};
  const original = isObject(initial) ? initial : {};
  const patch: JsonObject = {};
  Object.entries(current).forEach(([key, value]) => {
    const previous = original[key];
    if (isWriteOnlySecretKey(key) && isBlankSecretValue(value) && isBlankSecretValue(previous)) {
      return;
    }
    if (key.startsWith("clear_") && value === false && previous !== true) {
      return;
    }
    if (jsonEqual(value, previous)) return;
    patch[key] = value;
  });
  return patch;
}

export function isEmptyObject(value: JsonValue): boolean {
  return isObject(value) && Object.keys(value).length === 0;
}
