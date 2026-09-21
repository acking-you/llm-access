import test from "node:test";
import assert from "node:assert/strict";
import { graphFromConfig, graphErrors, previewStage, orderedStages, moveNode, newNode } from "../src/console/fallback-graph.ts";

function node(id, model, weight, alias = null) {
  return { ...newNode(), id, name: id, service_id: "service", weight: 900,
    models: [{ model, upstream_model: alias, weight, enabled: true }] };
}
const graph = () => ({ entry: "first", continue_after_stream_failure: true, stages: [
  { id: "last", name: "last", strategy: "weighted", next: null, nodes: [node("c", "M", 100)] },
  { id: "first", name: "first", strategy: "weighted", next: "last", nodes: [node("a", "M", 20, "alias"), node("b", "M", 80), node("excluded", "other", 999)] },
] });

test("same-model weights override node defaults and do not leak aliases", () => {
  const policy = graph();
  assert.deepEqual(graphErrors(policy), []);
  const preview = previewStage(policy.stages[1], "M");
  assert.deepEqual(preview.map(p => p.share), [.2, .8, 0]);
  assert.equal(preview[0].upstream, "alias");
  assert.equal(previewStage(policy.stages[0], "M")[0].upstream, "M");
  policy.stages[1].nodes[0].models.push({ model: "another", weight: 10000, upstream_model: null, enabled: true });
  assert.deepEqual(previewStage(policy.stages[1], "M").map(p => p.share), [.2, .8, 0]);
});

test("explicit connections determine order and reject cycles or detached stages", () => {
  const policy = graph();
  assert.deepEqual(orderedStages(policy).map(s => s.id), ["first", "last"]);
  policy.stages[0].next = "first";
  assert.ok(graphErrors(policy).some(error => error.includes("环路")));
  policy.stages[0].next = null; policy.stages[1].next = null;
  assert.ok(graphErrors(policy).length);
});

test("moving a node preserves its identity and policies; an empty stage blocks saving", () => {
  const original = graph(); const moved = moveNode(original, "c", "first");
  assert.equal(original.stages[0].nodes.length, 1);
  assert.equal(moved.stages[1].nodes.at(-1).id, "c");
  assert.ok(graphErrors(moved).some(error => error.includes("1–16")));
});

test("legacy conversion is explicit and retains forced models as aliases", () => {
  const policy = graphFromConfig({ first_output_timeout_seconds: 7, targets: [{ provider_type: "cursor", model: "grok" }, { provider_type: "antigravity", model: "gemini" }] });
  assert.deepEqual(graphErrors(policy), []);
  assert.equal(policy.stages[0].nodes[0].models[0].upstream_model, "grok");
  assert.equal(policy.stages[0].nodes[0].policy.headers_timeout_seconds, null);
  assert.equal(policy.stages[1].nodes[0].models[0].upstream_model, "gemini");
});

test("disabled rules and zero weights exclude traffic and custom nodes cannot wildcard", () => {
  const policy = graph(); policy.stages[1].nodes[0].models[0].weight = 0;
  assert.equal(previewStage(policy.stages[1], "M")[0].eligible, false);
  policy.stages[1].nodes[1].models[0].enabled = false;
  assert.equal(previewStage(policy.stages[1], "M")[1].eligible, false);
  policy.stages[0].nodes[0].models[0].model = "*";
  assert.ok(graphErrors(policy).some(error => error.includes("明确模型")));
});
