import type { JsonObject } from "./model";

export interface ModerationFallback {
  role: "source" | "provider";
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
  attempt: number;
  targetCount: number;
  previousAttempts: { model: string; provider: string; status: string; error: string; sourceEventId: string; providerEventId: string }[];
}

function object(value: unknown): JsonObject {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as JsonObject : {};
}

function string(value: unknown): string {
  return typeof value === "string" ? value.trim() : "";
}

/** Both journal producers persist the same trace, at different JSON depths. */
export function moderationFallback(row: JsonObject): ModerationFallback | null {
  let diagnostics = object(row.routing_diagnostics_json);
  if (typeof row.routing_diagnostics_json === "string") {
    try { diagnostics = object(JSON.parse(row.routing_diagnostics_json)); }
    catch { return null; }
  }
  const kind = diagnostics.special_request_type;
  if (!["moderation_fallback", "moderation_fallback_provider", "codex_key_fallback", "codex_key_fallback_provider"].includes(String(kind))) return null;

  const role = kind === "moderation_fallback" || kind === "codex_key_fallback" ? "source" : "provider";
  const fallback = object(diagnostics.moderation_fallback);
  const trace = role === "source" ? object(fallback.trace) : fallback;
  const chain = object(diagnostics.moderation_fallback_chain);
  const targetModel = string(fallback.target_model) || string(row.mapped_model)
    || (role === "provider" ? string(row.model) : "");
  return {
    role,
    label: `${string(trace.trigger) === "key_route_review" ? "模型链审核" : String(kind).startsWith("codex_key_fallback") ? "Key 模型链" : "审核 Fallback"} · ${role === "source" ? "源请求" : "内部调用"} → ${targetModel || "目标未记录"}`,
    targetModel,
    targetProvider: string(fallback.target_provider) || (role === "provider" ? string(row.provider_type) : ""),
    trigger: string(trace.trigger) || "moderation",
    reviewId: string(fallback.review_id) || string(trace.review_id),
    sourceEventId: string(trace.source_usage_event_id) || (role === "source" ? string(row.id) : ""),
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
