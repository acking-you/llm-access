import assert from "node:assert/strict";
import test from "node:test";
import { chartCeiling, chartSegments, filterProcesses, nearestPoint, processFamily } from "../src/console/pages/system-resources-model.ts";

const points = [
  { sampled_at_ms: 1_000, metrics: { cpu_percent: 3 } },
  { sampled_at_ms: 2_000, metrics: { cpu_percent: null } },
  { sampled_at_ms: 3_000, metrics: { cpu_percent: 8 } },
];

test("resource charts preserve gaps instead of drawing missing samples as zero", () => {
  assert.equal(chartSegments(points, "cpu_percent", 1_000, 3_000, 10).length, 2);
  assert.deepEqual(chartSegments(points, "cpu_percent", 1_000, 3_000, 10)[0], [{ x: 0, y: 70 }]);
  assert.equal(chartCeiling([3, 8], 1), 8);
});

test("chart hover picks the nearest sample and handles empty history", () => {
  assert.equal(nearestPoint(points, 2_400), 1);
  assert.equal(nearestPoint([], Date.now()), null);
});

test("process filters search service ownership and sort by descending metric", () => {
  const processes = [
    { id: "a", label: "", metrics: { cpu_percent: 2, rss_bytes: 100 }, pid: 1, ppid: 0, name: "llm-access", service: "llm-access.service", state: "S", started_at_ms: 0 },
    { id: "b", label: "", metrics: { cpu_percent: 6, rss_bytes: 80 }, pid: 2, ppid: 0, name: "juicefs", service: "juicefs-llm-access.service", state: "S", started_at_ms: 0 },
  ];
  assert.equal(processFamily(processes[0]), "llm-access");
  assert.equal(processFamily(processes[1]), "juicefs");
  assert.deepEqual(filterProcesses(processes, "juice", "juicefs", "cpu_percent").map((item) => item.pid), [2]);
  assert.deepEqual(filterProcesses(processes, "", "all", "cpu_percent").map((item) => item.pid), [2, 1]);
});
