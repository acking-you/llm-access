import assert from "node:assert/strict";
import { test } from "node:test";
import { readFile } from "node:fs/promises";
import { harnessIds, harnessScope, readHarness, unknownSources } from "../src/console/usage-harness.ts";

const signature = "0123456789abcdef01234567";

test("client marks resolve locally and independently of route metadata", async () => {
  const recognized = harnessIds.filter(id => readHarness({ harness: { id } }).mark);
  assert.deepEqual(recognized, ["claude-code", "codex", "opencode", "omp", "pi", "dsh"]);
  for (const id of recognized) {
    const info = readHarness({ provider_type: "kiro", client_type: "grok", harness: { id, tool_count: 18,
      base_blocks: 1, developer_blocks: 2, skill_blocks: 1, bytes_before: 5000, bytes_after: 320 } });
    assert.equal(info.id, id);
    assert.equal(info.saved, 4680);
    assert.equal(info.skills, 1);
    const svg = await readFile(new URL("../public/harness/" + info.mark + ".svg", import.meta.url), "utf8");
    assert.match(svg, /<svg viewBox=/);
    assert.doesNotMatch(svg, /<script|<foreignObject|\shref=|\sonload=/);
  }
});

test("unknown, missing, no-tool and internal evidence stay distinct and never claim savings", () => {
  const unknown = readHarness({ harness: { id: "unknown", signature, reason: "mixed_signatures",
    bytes_before: 900, bytes_after: 300, base_blocks: 1, tool_name: "private" } });
  assert.equal(unknown.signature, signature);
  assert.match(unknown.reason, /多个客户端/);
  assert.equal(unknown.base, 0);
  assert.equal(unknown.saved, 0);
  assert.equal(readHarness({ harness: { id: "unknown", reason: { toString: 1 } } }).reason, "客户端签名未识别");
  assert.ok(!JSON.stringify(unknown).includes("private"));
  assert.equal(readHarness({ client_type: "codex", model: "claude" }).id, "legacy");
  for (const id of ["no_tools", "internal", "legacy", "unavailable"]) {
    assert.equal(readHarness({ harness: { id } }).id, id);
  }
  for (const id of ["unreleased", "constructor", "__proto__"]) {
    assert.equal(readHarness({ harness: { id } }).id, "unknown");
    assert.equal(harnessScope(id).harness, "");
  }
});

test("only anonymous unknown signatures and valid representative request IDs support drilldown", () => {
  assert.deepEqual(harnessScope("unknown", signature), { harness: "unknown", signature });
  assert.equal(harnessScope("codex", signature).signature, "");
  assert.equal(harnessScope("unknown", "secret-tool").signature, "");
  const group = { signature, request_count: 91, tool_count: 3, example_event_id: "usage:91", last_seen_ms: 1700000000000 };
  assert.deepEqual(unknownSources({ events: [1], unknown_harnesses: [
    group, { ...group, signature: "private" }, { ...group, example_event_id: "../untrusted" },
    { ...group, request_count: -1 }, { ...group, last_seen_ms: Number.MAX_SAFE_INTEGER },
  ] }), [{ signature, example: "usage:91", requests: 91, lastSeen: group.last_seen_ms, tools: 3 }]);
  assert.deepEqual(unknownSources({ events: [group] }), []);
  assert.equal(unknownSources({ unknown_harnesses: Array(500).fill(group) }).length, 64);
});
