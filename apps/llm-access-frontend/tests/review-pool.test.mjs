import assert from "node:assert/strict";
import test from "node:test";
import { reviewRecords } from "../src/console/usage-review.ts";
import { evidence, modelError, moveModel } from "../src/console/review-pool.ts";
import { graphFromConfig, graphErrors } from "../src/console/fallback-graph.ts";

test("both reviews survive chain aggregation with independent verdicts, links and permitted targets", () => {
  const content = { matched: true, review_id: "c", review_outcome: "allow", review_usage_event_id: "content-event" };
  const guard = { matched: true, review_id: "g", review_outcome: "identity_probe", review_model: "jev" };
  const pool = { usage_event_id: "pool-event", fallback_reason: "review_kiro_timeout" };
  const fallback = { trigger: "thinking_guard", eligible_nodes: ["allowed"], excluded_nodes: ["denied"] };
  const attempts = [
    { routing_diagnostics_json: "malformed" },
    { routing_diagnostics_json: JSON.stringify({ content_review: content, kiro_thinking_guard: { ...guard, review_pool: pool }, review_fallback: fallback }) },
    { routing_diagnostics_json: { content_review: content } },
  ];
  const result = reviewRecords({ kiro_thinking_guard: guard, request_chain: { attempts } });
  assert.deepEqual(result.map(r => r.kind), ["content_review", "kiro_thinking_guard"]);
  assert.equal(result[0].data.review_usage_event_id, "content-event");
  assert.deepEqual(result[0].fallback, {});
  assert.deepEqual(result[1].pool, pool);
  assert.deepEqual(result[1].fallback, fallback);
  assert.equal(result[1].data.review_model, "jev");
});

test("sample review or failure is never inferred from an HTTP success", () => {
  assert.deepEqual(reviewRecords({ status_code: 200, kiro_thinking_guard: { matched: false } }), []);
  const [entry] = reviewRecords({ special_request_type: "content_review", review_sample: true,
    review_id: "r", review_pool: { model: "glm-5" }, review_failure_kind: "review_kiro_invalid_decision" });
  assert.equal(entry.event, true);
  assert.equal(entry.pool.model, "glm-5");
  assert.equal(entry.data.review_outcome, undefined);
});

test("review pool order is explicit, immutable and restricted to concrete non-Claude IDs", () => {
  const models = ["gpt-5.6-sol", "glm-5", "minimax-m2.5"];
  assert.equal(modelError(models), "");
  assert.deepEqual(moveModel(models, 1, -1), ["glm-5", "gpt-5.6-sol", "minimax-m2.5"]);
  assert.deepEqual(moveModel(models, 0, -1), models);
  for (const invalid of ["AUTO", "permission-classifier", "us.anthropic.claude", "GLM-5", "*", "", "x\n"]) {
    assert.ok(modelError([...models, invalid]));
  }
  assert.equal(models[0], "gpt-5.6-sol");
  assert.ok(evidence[models[0]].score > evidence[models[1]].score);
  assert.equal(evidence[models[0]].parameters, "未公开");
});

test("legacy nodes default closed and per-node permissions round trip independently", () => {
  const original = graphFromConfig({ targets: [{ provider_type: "cursor", model: "grok-4.7" }] });
  const target = original.stages[0].nodes[0];
  assert.equal(target.policy.allow_moderation_fallback, false);
  assert.equal(target.policy.allow_thinking_guard_fallback, false);
  target.policy.allow_thinking_guard_fallback = true;
  const read = graphFromConfig(JSON.parse(JSON.stringify({ graph: original })));
  assert.equal(read.stages[0].nodes[0].policy.allow_thinking_guard_fallback, true);
  assert.equal(read.stages[0].nodes[0].policy.allow_moderation_fallback, false);
  assert.deepEqual(graphErrors(read), []);
});
