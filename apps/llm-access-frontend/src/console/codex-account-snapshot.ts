import type { JsonObject, JsonValue } from "./model";

export function quotaWindowLabel(minutes: JsonValue | undefined, fallback: string): string {
  if (typeof minutes !== "number" || !Number.isFinite(minutes) || minutes <= 0) return fallback;
  if (minutes === 300) return "5 小时";
  if (minutes === 10080) return "周";
  if (minutes % 1440 === 0) return `${minutes / 1440} 天`;
  if (minutes % 60 === 0) return `${minutes / 60} 小时`;
  return `${minutes} 分钟`;
}

// Quota reset timestamps use upstream Unix seconds; all other account timestamps use milliseconds.
export function quotaResetTime(window: JsonObject): number | null {
  return typeof window.resets_at === "number" && Number.isFinite(window.resets_at) && window.resets_at > 0
    ? window.resets_at * 1000 : null;
}

export function snapshotTime(value: unknown): string {
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) return "未提供";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? "未提供" : date.toLocaleString("zh-CN", { hour12: false });
}
