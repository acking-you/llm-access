// Manual microbenchmark: node --expose-gc tests/benchmark-fallback-graph.mjs [module URL]
import { performance } from "node:perf_hooks";
const moduleUrl =
  process.argv[2] ??
  new URL("../src/console/fallback-graph.ts", import.meta.url).href;
const { newNode, moveNode } = await import(moduleUrl);
const stages = Array.from({ length: 16 }, (_, s) => ({
  id: `s${s}`,
  name: `stage ${s}`,
  next: s < 15 ? `s${s + 1}` : null,
  strategy: "weighted",
  nodes: Array.from({ length: 4 }, (_, n) => ({
    ...newNode(),
    id: `n${s}-${n}`,
    service_id: "service",
    models: Array.from({ length: 256 }, (_, m) => ({
      model: `model-${m}`,
      upstream_model: null,
      weight: null,
      enabled: true,
    })),
  })),
}));
const graph = { entry: "s0", continue_after_stream_failure: true, stages };
let result;
const samples = [];
for (let round = 0; round < 7; round++) {
  global.gc?.();
  const start = performance.now();
  for (let i = 0; i < 100; i++) result = moveNode(graph, "n0-0", "s1");
  samples.push(performance.now() - start);
}
samples.sort((a, b) => a - b);
console.log(
  JSON.stringify({
    nodes: 64,
    modelRules: 16384,
    moves: 100,
    medianMs: samples[3],
    retainedNodeIdentity:
      result.stages[1].nodes.at(-1) === graph.stages[0].nodes[0],
  }),
);
