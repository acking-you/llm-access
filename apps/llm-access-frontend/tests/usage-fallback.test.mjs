import assert from "node:assert/strict";
import test from "node:test";
import { fallbackRouteEventIds, fallbackRouteStep, moderationFallback } from "../src/console/usage-fallback.ts";

const trace = {
  review_id: "review-fixture",
  source_usage_event_id: "source-event",
  cursor_usage_event_id: "provider-event",
  invocation_id: "invocation-fixture",
  source_key_id: "source-key",
  source_provider: "codex",
};
const source = {
  id: trace.source_usage_event_id,
  model: "gpt-fixture",
  mapped_model: "grok-4.6",
  status_code: 400,
  account_name: "moderation-fallback/cursor",
  routing_diagnostics_json: JSON.stringify({
    special_request_type: "moderation_fallback",
    moderation_fallback: { attempted: true, target_model: "grok-4.6", review_id: trace.review_id, trace },
  }),
};
const provider = {
  id: trace.cursor_usage_event_id,
  model: "grok-4.6",
  routing_diagnostics_json: {
    special_request_type: "moderation_fallback_provider",
    transport: "grok",
    moderation_fallback: trace,
  },
};

test("custom graph usage keeps original/alias identities without inventing an internal event", () => {
  const result = moderationFallback({ id: "custom-attempt", model: "caller", routing_diagnostics_json: {
    special_request_type: "codex_key_fallback",
    fallback_graph: { stage_id: "first", node_id: "node-a", node_name: "Channel A", requested_model: "caller", upstream_model: "vendor", effective_weight: 30, node_attempt: 2 },
    moderation_fallback: { target_provider: "custom", target_model: "vendor", trace: { source_usage_event_id: "custom-attempt", cursor_usage_event_id: "" } },
  } });
  assert.equal(result.graph.requestedModel, "caller");
  assert.equal(result.graph.upstreamModel, "vendor");
  assert.equal(result.graph.weight, 30);
  assert.equal(result.graph.attempt, 2);
  assert.deepEqual(fallbackRouteEventIds(result, "custom-attempt"), ["custom-attempt"]);
});

test("source fallback exposes the target and nested trace without inferring credential transport", () => {
  const result = moderationFallback(source);
  assert.equal(result.role, "source");
  assert.equal(result.targetModel, "grok-4.6");
  assert.equal(result.reviewId, trace.review_id);
  assert.equal(result.sourceEventId, trace.source_usage_event_id);
  assert.equal(result.providerEventId, trace.cursor_usage_event_id);
  assert.equal(result.sourceKeyId, trace.source_key_id);
  assert.equal(result.sourceProvider, "codex");
  assert.equal(result.invocationId, trace.invocation_id);
  assert.equal(result.transport, "");
  assert.match(result.label, /审核 Fallback · 源请求 → grok-4.6/);
  assert.doesNotMatch(result.label, /成功|正常结束/);
});

test("internal Grok and Cursor calls share the flat trace and remain distinguishable", () => {
  for (const transport of ["cursor", "grok"]) {
    const result = moderationFallback({ ...provider, routing_diagnostics_json: { ...provider.routing_diagnostics_json, transport } });
    assert.equal(result.role, "provider");
    assert.equal(result.reviewId, trace.review_id);
    assert.equal(result.sourceEventId, trace.source_usage_event_id);
    assert.equal(result.providerEventId, trace.cursor_usage_event_id);
    assert.equal(result.transport, transport);
    assert.match(result.label, /内部调用 → grok-4.6/);
  }
});

test("ordinary Grok requests, unrelated fallback and review invocations are not mislabeled", () => {
  for (const diagnostics of [{}, { moderation_fallback: trace }, { special_request_type: "codex_content_review" }, { kiro_policy_fallback: { triggered: true } }]) {
    assert.equal(moderationFallback({ model: "grok-4.6", account_name: "moderation-fallback/cursor", routing_diagnostics_json: diagnostics }), null);
  }
});

test("malformed or absent diagnostics do not break the usage list", () => {
  for (const diagnostics of [undefined, null, "", "{invalid", "null", "[]", [], true, 7]) {
    assert.equal(moderationFallback({ routing_diagnostics_json: diagnostics }), null);
  }
});

test("incomplete historical traces retain their role without inventing review or related IDs", () => {
  const source = moderationFallback({ id: "source", model: "original-model", routing_diagnostics_json: { special_request_type: "moderation_fallback" } });
  assert.equal(source.reviewId, "");
  assert.equal(source.sourceEventId, "source");
  assert.equal(source.providerEventId, "");
  assert.equal(source.targetModel, "");
  assert.match(source.label, /目标未记录/);
  const inner = moderationFallback({ id: "inner", model: "grok-4.6", routing_diagnostics_json: { special_request_type: "moderation_fallback_provider" } });
  assert.equal(inner.sourceEventId, "");
  assert.equal(inner.providerEventId, "inner");
});

test("subsequent sticky requests reuse the review ID with distinct invocation and event IDs", () => {
  const second = moderationFallback({ ...source, routing_diagnostics_json: {
    special_request_type: "moderation_fallback",
    moderation_fallback: { trace: { ...trace, source_usage_event_id: "source-2", cursor_usage_event_id: "provider-2", invocation_id: "invocation-2" } },
  } });
  assert.equal(second.reviewId, moderationFallback(source).reviewId);
  assert.equal(second.sourceEventId, "source-2");
  assert.equal(second.providerEventId, "provider-2");
  assert.equal(second.invocationId, "invocation-2");
});

test("Antigravity fallback retains preceding failed attempts and their usage links", () => {
  const row = { ...source, mapped_model: "claude-sonnet-4-6", routing_diagnostics_json: {
    special_request_type: "moderation_fallback",
    moderation_fallback: { trace, target_model: "claude-sonnet-4-6", target_provider: "antigravity" },
    moderation_fallback_chain: { attempt: 3, target_count: 3, previous_attempts: [{ model: "grok-4.6", provider_type: "cursor", status_code: 429, error: "quota exhausted", source_usage_event_id: "first-source", provider_usage_event_id: "first-provider" }] },
  } };
  const result = moderationFallback(row);
  assert.equal(result.attempt, 3); assert.equal(result.targetCount, 3);
  assert.equal(result.previousAttempts[0].sourceEventId, "first-source");
  assert.equal(result.previousAttempts[0].status, "429");
  assert.equal(result.targetModel, "claude-sonnet-4-6");
});


test("key-selected chains and nested reviews keep distinct reasons and event links", () => {
  for (const trigger of ["key_route", "key_route_review"]) {
    const result = moderationFallback({ ...source, routing_diagnostics_json: {
      special_request_type: "codex_key_fallback",
      moderation_fallback: { target_model: "gemini-3.8-flash-tiered", target_provider: "antigravity", trace: { ...trace, trigger, review_id: "" } },
    } });
    assert.equal(result.trigger, trigger);
    assert.equal(result.targetProvider, "antigravity");
    assert.equal(result.reviewId, "");
    assert.equal(result.sourceEventId, trace.source_usage_event_id);
    assert.match(result.label, trigger === "key_route" ? /Key 模型链/ : /模型链审核/);
    const inner = moderationFallback({ ...provider, provider_type: "antigravity", routing_diagnostics_json: {
      special_request_type: "codex_key_fallback_provider", moderation_fallback: { ...trace, trigger },
    } });
    assert.equal(inner.role, "provider");
    assert.equal(inner.trigger, trigger);
    assert.equal(inner.targetProvider, "antigravity");
    assert.equal(inner.sourceEventId, result.sourceEventId);
  }
});


test("route visualization resolves Cursor's provider-side mapped model and preserves all linked usage IDs", () => {
  const fallback = moderationFallback(source);
  const ids = fallbackRouteEventIds(fallback, "current-event");
  assert.deepEqual(ids, ["source-event", "provider-event", "current-event"]);
  const step = fallbackRouteStep({
    id: "provider-event",
    model: "grok-4.6",
    mapped_model: "cursor-grok-4.6-medium",
    account_name: "cursor-account",
    status_code: 200,
    routing_diagnostics_json: { special_request_type: "codex_key_fallback_provider", transport: "cursor" },
  }, fallback, "provider-event");
  assert.equal(step.role, "provider");
  assert.equal(step.provider, "cursor");
  assert.equal(step.effectiveModel, "cursor-grok-4.6-medium");
  assert.equal(step.outcome, "success");
});


test("Codex fallback exposes its observation-only billing scope and target usage", () => {
  const result = moderationFallback({ ...source, input_uncached_tokens: 8, output_tokens: 5, billable_tokens: 0,
    routing_diagnostics_json: { special_request_type: "codex_key_fallback", billing_scope: "fallback_observation",
      moderation_fallback: { trace: { ...trace, trigger: "codex_primary_error" }, target_model: "grok-4.6" } } });
  assert.equal(result.billingScope, "fallback_observation");
  assert.equal(result.targetModel, "grok-4.6");
  assert.equal(result.sourceEventId, trace.source_usage_event_id);
});

test("Kiro infrastructure fallback has source and provider roles without a moderation label", () => {
  const kiroTrace = { ...trace, source_provider: "kiro", trigger: "kiro_primary_error", review_id: "" };
  const result = moderationFallback({ ...source, routing_diagnostics_json: { special_request_type: "kiro_key_fallback", moderation_fallback: { target_model: "gemini", trace: kiroTrace } } });
  assert.equal(result.role, "source");
  assert.equal(result.trigger, "kiro_primary_error");
  assert.equal(result.reviewId, "");
  assert.match(result.label, /Kiro 主链路回退/);
  const inner = moderationFallback({ ...provider, routing_diagnostics_json: { special_request_type: "kiro_key_fallback_provider", moderation_fallback: kiroTrace } });
  assert.equal(inner.role, "provider");
  assert.equal(inner.sourceProvider, "kiro");
  assert.match(inner.label, /Kiro 主链路回退/);
});

test("provider links open the canonical original Usage instead of an embedded attempt", () => {
  for (const nested of [false, true]) {
    const linked = { ...trace, source_usage_event_id: "embedded-attempt", request_chain: { request_usage_event_id: "original-request" } };
    const row = { ...provider, routing_diagnostics_json: { special_request_type: nested ? "codex_key_fallback" : "codex_key_fallback_provider", moderation_fallback: nested ? { trace: linked } : linked } };
    const result = moderationFallback(row);
    assert.equal(result.sourceEventId, "original-request");
    assert.ok(fallbackRouteEventIds(result, provider.id).includes("original-request"));
    assert.ok(!fallbackRouteEventIds(result, provider.id).includes("embedded-attempt"));
  }
});
