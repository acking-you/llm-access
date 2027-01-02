/** Format a snapshot duration without inferring a policy from its reason. */
export function refusalDuration(ms: number) {
  if (!Number.isFinite(ms) || ms <= 0) return "已结束";
  const minutes = Math.ceil(ms / 60_000);
  if (minutes <= 60) return minutes + " 分钟";
  const rest = minutes % 60;
  return Math.floor(minutes / 60) + " 小时" + (rest ? " " + rest + " 分钟" : "");
}

export function receiptWindow(until: number, observed: unknown, duration: unknown) {
  const span = typeof observed === "number" ? until - observed : duration;
  return typeof span === "number" && Number.isFinite(span) && span > 0 ? span : undefined;
}
