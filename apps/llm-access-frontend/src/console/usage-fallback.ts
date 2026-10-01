import type { JsonObject } from "./model";

export interface ModerationFallback {
  role: "source" | "provider";
  billingScope: string;
  label: string;
  targetModel: string;
  targetProvider: string;
  trigger: string;
  reviewId: string;
  sourceEventId: string;
  providerEventId: string;
  invocationId: string;
  sourceKeyId: string;
  sourceProvider: string;
  transport: string;
  graph: { stageId: string; nodeId: string; name: string; requestedModel: string; upstreamModel: string; weight: number; attempt: number } | null;
  attempt: number;
  targetCount: number;
  previousAttempts: { model: string; provider: string; status: string; error: string; sourceEventId: string; providerEventId: string }[];
}

export interface FallbackRouteStep {
  id: string;
  role: "source" | "provider";
  provider: string;
  account: string;
  requestedModel: string;
  effectiveModel: string;
  statusCode: number;
  error: string;
  outcome: "success" | "failure" | "disconnect" | "unknown";
}

function object(value: unknown): JsonObject {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as JsonObject : {};
}

function string(value: unknown): string {
  return typeof value === "string" ? value.trim() : "";
}

function number(value: unknown): number {
  return typeof value === "number" && Number.isFinite(value) ? value : 0;
}

/** Returns every usage ID that belongs to this fallback chain in display order. */
export function fallbackRouteEventIds(fallback: ModerationFallback, currentId: string): string[] {
  const ids: string[] = [];
  for (const attempt of fallback.previousAttempts) ids.push(attempt.sourceEventId, attempt.providerEventId);
  ids.push(fallback.sourceEventId, fallback.providerEventId, currentId);
  return [...new Set(ids.filter(Boolean))];
}

export function fallbackRouteStep(row: JsonObject, fallback: ModerationFallback, id: string): FallbackRouteStep {
  let parsedDiagnostics = object(row.routing_diagnostics_json);
  if (typeof row.routing_diagnostics_json === "string") {
    try { parsedDiagnostics = object(JSON.parse(row.routing_diagnostics_json)); } catch { parsedDiagnostics = {}; }
  }
  const previous = fallback.previousAttempts.find((attempt) => attempt.sourceEventId === id || attempt.providerEventId === id);
  const role = id === fallback.sourceEventId || fallback.previousAttempts.some((attempt) => attempt.sourceEventId === id) ? "source" : "provider";
  const requestedModel = (object(parsedDiagnostics.codex_request_chain).record_kind === "request" ? string(row.model) : "")
    || string(parsedDiagnostics.requested_model) || string(row.model) || (previous?.model ?? "");
  const effectiveModel = string(parsedDiagnostics.effective_model) || string(row.mapped_model) || requestedModel;
  const statusCode = number(row.status_code);
  const error = string(row.error_message) || string(row.error_class);
  return {
    id,
    role,
    provider: role === "source"
      ? previous?.provider || string(fallback.targetProvider) || string(parsedDiagnostics.transport)
      : string(parsedDiagnostics.transport) || previous?.provider || (string(row.account_name).split("/").pop() ?? "") || string(fallback.targetProvider),
    account: string(row.account_name),
    requestedModel,
    effectiveModel,
    statusCode,
    error,
    outcome: row.downstream_disconnect === true || statusCode === 499
      ? "disconnect"
      : statusCode >= 200 && statusCode < 300 ? "success"
      : statusCode > 0 ? "failure" : "unknown",
  };
}

/** Both journal producers persist the same trace, at different JSON depths. */
export function moderationFallback(row: JsonObject): ModerationFallback | null {
  let diagnostics = object(row.routing_diagnostics_json);
  if (typeof row.routing_diagnostics_json === "string") {
    try { diagnostics = object(JSON.parse(row.routing_diagnostics_json)); }
    catch { return null; }
  }
  const kind = diagnostics.special_request_type;
  if (!["moderation_fallback", "moderation_fallback_provider", "codex_key_fallback", "codex_key_fallback_provider", "kiro_key_fallback", "kiro_key_fallback_provider"].includes(String(kind))) return null;

  const role = kind === "moderation_fallback" || kind === "codex_key_fallback" || kind === "kiro_key_fallback" ? "source" : "provider";
  const fallback = object(diagnostics.moderation_fallback);
  const trace = role === "source" ? object(fallback.trace) : fallback;
  const chain = object(diagnostics.moderation_fallback_chain);
  const graph = object(diagnostics.fallback_graph);
  const targetModel = string(fallback.target_model) || string(row.mapped_model)
    || (role === "provider" ? string(row.model) : "");
  return {
    role,
    graph: string(graph.node_id) ? { stageId: string(graph.stage_id), nodeId: string(graph.node_id), name: string(graph.node_name),
      requestedModel: string(graph.requested_model), upstreamModel: string(graph.upstream_model), weight: number(graph.effective_weight), attempt: number(graph.node_attempt) } : null,
    billingScope: string(diagnostics.billing_scope),
    label: `${string(trace.trigger) === "kiro_primary_error" ? "Kiro 主链路回退" : string(trace.trigger) === "codex_primary_error" ? "Codex 主链路回退" : string(trace.trigger) === "key_route_review" ? "模型链审核" : String(kind).startsWith("codex_key_fallback") ? "Key 模型链" : "审核 Fallback"} · ${role === "source" ? "源请求" : "内部调用"} → ${targetModel || "目标未记录"}`,
    targetModel,
    targetProvider: string(fallback.target_provider) || (role === "provider" ? string(row.provider_type) : ""),
    trigger: string(trace.trigger) || "moderation",
    reviewId: string(fallback.review_id) || string(trace.review_id),
    sourceEventId: string(object(diagnostics.codex_request_chain).request_usage_event_id)
      || string(object(trace.request_chain).request_usage_event_id)
      || string(trace.source_usage_event_id) || (role === "source" ? string(row.id) : ""),
    providerEventId: string(trace.cursor_usage_event_id) || (role === "provider" ? string(row.id) : ""),
    invocationId: string(trace.invocation_id),
    sourceKeyId: string(trace.source_key_id),
    sourceProvider: string(trace.source_provider),
    // The outer account name identifies the gateway hop, not a credential type.
    transport: role === "provider" ? string(diagnostics.transport) : "",
    attempt: typeof chain.attempt === "number" ? chain.attempt : 1,
    targetCount: typeof chain.target_count === "number" ? chain.target_count : 1,
    previousAttempts: Array.isArray(chain.previous_attempts) ? chain.previous_attempts.map(item => {
      const attempt = object(item);
      return { model: string(attempt.model), provider: string(attempt.provider_type), status: String(attempt.status_code ?? ""), error: string(attempt.error), sourceEventId: string(attempt.source_usage_event_id), providerEventId: string(attempt.provider_usage_event_id) };
    }) : [],
  };
}
