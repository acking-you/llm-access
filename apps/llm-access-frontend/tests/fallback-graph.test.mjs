import test from "node:test";
import assert from "node:assert/strict";
import {
  API_ENTRY,
  graphFromConfig,
  graphErrors,
  previewStage,
  orderedStages,
  moveNode,
  newNode,
  parseStatusCodes,
  explicitGraph,
  connectStages,
  providerName,
} from "../src/console/fallback-graph.ts";

test("Kiro native pools share explicit graph conversion and rewiring", () => {
  const draft = explicitGraph(graph(), "kiro");
  const native = orderedStages(draft)[0];
  assert.equal(native.nodes[0].provider_type, "kiro");
  assert.equal(providerName(native.nodes[0]), "Kiro 账号池");
  assert.deepEqual(graphErrors(draft), []);
  const moved = connectStages(draft, "last", native.id);
  assert.deepEqual(graphErrors(moved), []);
  assert.equal(orderedStages(moved).at(-1).id, native.id);
  assert.equal(orderedStages(moved)[0].id, "first");
});

function node(id, model, weight, alias = null) {
  return {
    ...newNode(),
    id,
    name: id,
    service_id: "service",
    weight: 900,
    models: [{ model, upstream_model: alias, weight, enabled: true }],
  };
}
const graph = () => ({
  entry: "first",
  continue_after_stream_failure: true,
  stages: [
    {
      id: "last",
      name: "last",
      strategy: "weighted",
      next: null,
      nodes: [node("c", "M", 100)],
    },
    {
      id: "first",
      name: "first",
      strategy: "weighted",
      next: "last",
      nodes: [
        node("a", "M", 20, "alias"),
        node("b", "M", 80),
        node("excluded", "other", 999),
      ],
    },
  ],
});

test("same-model weights override node defaults and do not leak aliases", () => {
  const policy = graph();
  assert.deepEqual(graphErrors(policy), []);
  const preview = previewStage(policy.stages[1], "M");
  assert.deepEqual(
    preview.map((p) => p.share),
    [0.2, 0.8, 0],
  );
  assert.equal(preview[0].upstream, "alias");
  assert.equal(previewStage(policy.stages[0], "M")[0].upstream, "M");
  policy.stages[1].nodes[0].models.push({
    model: "another",
    weight: 10000,
    upstream_model: null,
    enabled: true,
  });
  assert.deepEqual(
    previewStage(policy.stages[1], "M").map((p) => p.share),
    [0.2, 0.8, 0],
  );
});

test("explicit connections determine order and reject cycles or detached stages", () => {
  const policy = graph();
  assert.deepEqual(
    orderedStages(policy).map((s) => s.id),
    ["first", "last"],
  );
  policy.stages[0].next = "first";
  assert.ok(graphErrors(policy).some((error) => error.includes("环路")));
  policy.stages[0].next = null;
  policy.stages[1].next = null;
  assert.ok(graphErrors(policy).length);
});

test("moving a node preserves its identity and policies; an empty stage blocks saving", () => {
  const original = graph();
  const moved = moveNode(original, "c", "first");
  assert.equal(original.stages[0].nodes.length, 1);
  assert.equal(moved.stages[1].nodes.at(-1).id, "c");
  assert.ok(graphErrors(moved).some((error) => error.includes("1–16")));
});

test("legacy conversion is explicit and retains forced models as aliases", () => {
  const policy = graphFromConfig({
    first_output_timeout_seconds: 7,
    targets: [
      { provider_type: "cursor", model: "grok" },
      { provider_type: "antigravity", model: "gemini" },
    ],
  });
  assert.deepEqual(graphErrors(policy), []);
  assert.equal(policy.stages[0].nodes[0].models[0].upstream_model, "grok");
  assert.equal(policy.stages[0].nodes[0].policy.headers_timeout_seconds, null);
  assert.equal(policy.stages[1].nodes[0].models[0].upstream_model, "gemini");
});

test("disabled rules and zero weights exclude traffic and custom nodes cannot wildcard", () => {
  const policy = graph();
  policy.stages[1].nodes[0].models[0].weight = 0;
  assert.equal(previewStage(policy.stages[1], "M")[0].eligible, false);
  policy.stages[1].nodes[1].models[0].enabled = false;
  assert.equal(previewStage(policy.stages[1], "M")[1].eligible, false);
  policy.stages[0].nodes[0].models[0].model = "*";
  assert.ok(graphErrors(policy).some((error) => error.includes("明确模型")));
});

test("moving preserves shared catalogs and refuses a full destination", () => {
  const original = graph();
  const moved = moveNode(original, "a", "last");
  assert.equal(moved.stages[0].nodes.at(-1), original.stages[1].nodes[0]);
  assert.equal(moved.stages[1].nodes[0], original.stages[1].nodes[1]);
  assert.equal(moveNode(original, "missing", "last"), original);
  original.stages[0].nodes = Array.from({ length: 16 }, (_, i) =>
    node(`full-${i}`, "M", 1),
  );
  assert.equal(moveNode(original, "a", "last"), original);
});

test("normalizing an edit draft does not mutate the saved graph", () => {
  const saved = graph();
  const draft = graphFromConfig({ graph: saved });
  draft.stages[0].nodes[0].models[0].model = "changed";
  draft.stages[0].nodes[0].policy.retry_statuses.push(408);
  assert.equal(saved.stages[0].nodes[0].models[0].model, "M");
  assert.ok(!saved.stages[0].nodes[0].policy.retry_statuses.includes(408));
});

test("status lists reject incomplete or forbidden input without losing text", () => {
  assert.equal(parseStatusCodes("429,"), null);
  assert.equal(parseStatusCodes("429, abc"), null);
  assert.equal(parseStatusCodes("499"), null);
  assert.equal(parseStatusCodes("200"), null);
  assert.deepEqual(parseStatusCodes(" 429, 503 "), [429, 503]);
  assert.deepEqual(parseStatusCodes(""), []);
});

test("managed inner model pins and weights preserve outer routing", async () => {
  const { previewManagedRoutes, managedUpstreamModel } =
    await import("../src/console/fallback-graph.ts");
  const policy = graph();
  const managed = policy.stages[1].nodes[0];
  managed.provider_type = "cursor";
  managed.service_id = null;
  managed.models[0].upstream_model = null;
  managed.managed_routing = {
    strategy: "weighted",
    routes: [
      {
        id: "build",
        provider: "grok",
        model: "grok-4.6",
        weight: 25,
        enabled: true,
      },
      {
        id: "cursor",
        provider: "cursor",
        model: "grok-4.6",
        weight: 75,
        enabled: true,
      },
      {
        id: "bot",
        provider: "grok_bot",
        model: "grok-4.20",
        weight: 0,
        enabled: true,
      },
    ],
  };
  assert.deepEqual(graphErrors(policy), []);
  assert.deepEqual(
    previewManagedRoutes(managed.managed_routing).map((route) => route.share),
    [0.25, 0.75, 0],
  );
  assert.deepEqual(
    previewStage(policy.stages[1], "M").map((item) => item.share),
    [0.2, 0.8, 0],
  );
  assert.equal(
    managedUpstreamModel(managed.managed_routing.routes[0]),
    "grok:grok-4.6",
  );
  assert.equal(previewStage(policy.stages[0], "M")[0].upstream, "M");
  const restored = graphFromConfig({ graph: policy });
  restored.stages[1].nodes[0].managed_routing.routes[0].weight = 999;
  assert.equal(
    managed.managed_routing.routes[0].weight,
    25,
    "editor draft must not mutate saved config",
  );
  managed.managed_routing.routes[0].model = "cursor:grok-4.6";
  assert.ok(graphErrors(policy).some((error) => error.includes("跨渠道")));
});

test("managed ordered/round-robin preview and disabled candidates match dispatch", async () => {
  const { previewManagedRoutes } =
    await import("../src/console/fallback-graph.ts");
  const n = newNode("antigravity");
  n.managed_routing = {
    strategy: "ordered",
    routes: [
      {
        id: "a",
        provider: "antigravity",
        model: "gemini-a",
        weight: 100,
        enabled: false,
      },
      {
        id: "b",
        provider: "antigravity",
        model: "gemini-b",
        weight: 100,
        enabled: true,
      },
      {
        id: "c",
        provider: "antigravity",
        model: "claude-c",
        weight: 100,
        enabled: true,
      },
    ],
  };
  assert.deepEqual(
    previewManagedRoutes(n.managed_routing).map((r) => r.share),
    [0, 1, 0],
  );
  n.managed_routing.strategy = "round_robin";
  assert.deepEqual(
    previewManagedRoutes(n.managed_routing).map((r) => r.share),
    [0, 0.5, 0.5],
  );
  n.managed_routing.routes.forEach((r) => (r.enabled = false));
  assert.equal(
    previewStage({ nodes: [n], strategy: "weighted" }, "gpt-original")[0]
      .eligible,
    false,
  );
});

test("explicit conversion preserves native-first behavior and rewiring retains every stage", () => {
  const saved = graph();
  const draft = explicitGraph(graphFromConfig({ graph: saved }));
  assert.equal(draft.start_from_graph, true);
  assert.equal(orderedStages(draft)[0].nodes[0].provider_type, "codex");
  assert.equal(saved.start_from_graph, undefined);
  const native = draft.entry;
  const customFirst = connectStages(draft, API_ENTRY, "first");
  assert.deepEqual(
    orderedStages(customFirst).map((s) => s.id),
    ["first", native, "last"],
  );
  assert.deepEqual(graphErrors(customFirst), []);
  const nativeLast = connectStages(customFirst, "last", native);
  assert.deepEqual(
    orderedStages(nativeLast).map((s) => s.id),
    ["first", "last", native],
  );
  assert.deepEqual(graphErrors(nativeLast), []);
  assert.equal(connectStages(nativeLast, native, native), nativeLast);
  assert.equal(connectStages(nativeLast, "missing", native), nativeLast);
  assert.equal(explicitGraph(nativeLast), nativeLast);
  assert.equal(
    moveNode(nativeLast, nativeLast.stages.at(-1).nodes[0].id, "first"),
    nativeLast,
  );
  assert.equal(moveNode(nativeLast, "a", native), nativeLast);
});

test("a persisted stage named entry never collides with the API port", () => {
  const policy = explicitGraph(graphFromConfig({ graph: graph() }));
  const native = policy.entry;
  policy.stages[1].id = "entry";
  policy.stages[2].next = "entry";
  const changed = connectStages(policy, "entry", native);
  assert.deepEqual(graphErrors(changed), []);
  assert.equal(orderedStages(changed).at(-1).id, native);
});
