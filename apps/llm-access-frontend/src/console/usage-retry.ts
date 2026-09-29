type JsonObject = Record<string, unknown>;

export interface KiroRetrySummary {
  requests: number;
  retryRequests: number;
  sameAccountRetries: number;
  sameAccountDelayMs: number;
  upstreamErrors: number;
  retriedErrors: number;
  terminalErrors: number;
  timeoutEvents: number;
  stallWarnings: number;
  maxRetryAfterMs: number;
  suspended403: number;
  suspendedAccounts: number;
}

function retryAfterMilliseconds(value: unknown): number {
  return Math.max(0, numberValue(value));
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function asObject(value: unknown): JsonObject {
  return isObject(value) ? value : {};
}

function asArray(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function numberValue(value: unknown): number {
  return typeof value === "number" && Number.isFinite(value) ? value : 0;
}

function boolValue(value: unknown): boolean {
  return typeof value === "boolean" ? value : false;
}

function text(value: unknown, fallback = "—"): string {
  if (typeof value === "string") return value || fallback;
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  return fallback;
}

function parseJsonObject(value: unknown): JsonObject {
  if (isObject(value)) return value;
  if (typeof value !== "string") return {};
  try {
    const parsed: unknown = JSON.parse(value);
    return isObject(parsed) ? parsed : {};
  } catch {
    return {};
  }
}

function isKiroRow(row: JsonObject): boolean {
  if (text(row.provider_type, "") === "kiro") return true;
  const diagnostics = parseJsonObject(row.routing_diagnostics_json);
  return Object.prototype.hasOwnProperty.call(diagnostics, "kiro_runtime_response")
    || Object.prototype.hasOwnProperty.call(diagnostics, "kiro_timeouts")
    || Object.prototype.hasOwnProperty.call(diagnostics, "kiro_upstream_headers_timeout")
    || Object.prototype.hasOwnProperty.call(diagnostics, "kiro_route_resolve");
}

export function isKiroStallWarning(event: { reason?: unknown; phase?: unknown }): boolean {
  return event.reason === "stream_stalled" || event.phase === "response_stream_warning";
}

/** Aggregate only the evidence already present on the currently loaded Usage page. */
export function kiroRetrySummary(rows: JsonObject[]): KiroRetrySummary {
  const summary: KiroRetrySummary = {
    requests: 0,
    retryRequests: 0,
    sameAccountRetries: 0,
    sameAccountDelayMs: 0,
    upstreamErrors: 0,
    retriedErrors: 0,
    terminalErrors: 0,
    timeoutEvents: 0,
    stallWarnings: 0,
    maxRetryAfterMs: 0,
    suspended403: 0,
    suspendedAccounts: 0,
  };
  const suspendedAccounts = new Set<string>();

  for (const row of rows) {
    if (!isKiroRow(row)) continue;
    summary.requests += 1;
    const diagnostics = parseJsonObject(row.routing_diagnostics_json);
    const runtime = asObject(diagnostics.kiro_runtime_response);
    const errors = asArray(runtime.errors).map(asObject);
    const timeout = asObject(diagnostics.kiro_timeouts);
    const timeouts = asArray(timeout.events).map(asObject);
    const actualTimeouts = timeouts.filter((event) => !isKiroStallWarning(event));
    const legacyTimeout = asObject(diagnostics.kiro_upstream_headers_timeout);
    const timeoutEvents = timeouts.length > 0
      ? actualTimeouts.length
      : Math.max(0, numberValue(legacyTimeout.count));
    const sameAccountRetries = Math.max(0, numberValue(row.same_account_retry_count));
    const retryableTimeouts = actualTimeouts.filter((event) => {
      const action = text(event.retry_action, "unknown");
      return action !== "terminal" && action !== "unknown" && action !== "waiting";
    }).length;
    const retriedErrors = errors.filter((error) => boolValue(error.retried)).length;
    const terminalErrors = errors.filter((error) => !boolValue(error.retried) && !boolValue(error.retryable)).length;
    const retryRequest = sameAccountRetries > 0 || retriedErrors > 0 || retryableTimeouts > 0;

    summary.sameAccountRetries += sameAccountRetries;
    summary.sameAccountDelayMs += Math.max(0, numberValue(row.same_account_retry_delay_ms));
    summary.upstreamErrors += errors.length;
    summary.retriedErrors += retriedErrors;
    summary.terminalErrors += terminalErrors;
    summary.timeoutEvents += timeoutEvents;
    summary.stallWarnings += timeouts.length - actualTimeouts.length;
    if (retryRequest) summary.retryRequests += 1;
    for (const error of errors) {
      summary.maxRetryAfterMs = Math.max(summary.maxRetryAfterMs, retryAfterMilliseconds(error.retry_after_milliseconds));
    }

    if (numberValue(row.status_code) === 403 && /temporarily suspended/i.test(text(row.error_message, ""))) {
      summary.suspended403 += 1;
      const account = text(row.account_name, "");
      if (account) suspendedAccounts.add(account);
    }
  }
  summary.suspendedAccounts = suspendedAccounts.size;
  return summary;
}
