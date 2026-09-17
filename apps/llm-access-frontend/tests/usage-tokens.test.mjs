import assert from "node:assert/strict";
import test from "node:test";
import { cursorUsageTokens } from "../src/console/usage-tokens.ts";

function row(usage, read = null, write = null) {
  return { input_uncached_tokens: 0, input_cached_tokens: 0, output_tokens: 0, usage_missing: usage.input_tokens == null || usage.output_tokens == null, routing_diagnostics_json: JSON.stringify({ protocol: "cursor-agent-run", cursor_usage: usage, cache_read_tokens: read, cache_write_tokens: write }) };
}

test("unknown cache and estimated tokens stay distinguishable from zero", () => {
  const value = cursorUsageTokens(row({ input_tokens: null, output_tokens: null, estimated_input_tokens: 37153, estimated_output_tokens: 478 }));
  assert.equal(value.read, null);
  assert.equal(value.write, null);
  assert.equal(value.input, null);
  assert.equal(value.estimatedInput, 37153);
  assert.equal(value.estimatedOutput, 478);
  assert.equal(value.complete, false);
  assert.match(value.source, /估算/);
});

test("real zero and full-cache input are not replaced with estimates", () => {
  const zero = cursorUsageTokens(row({ input_tokens: 0, output_tokens: 0, estimated_input_tokens: 999 }, 0, 0));
  assert.equal(zero.read, 0);
  assert.equal(zero.write, 0);
  assert.equal(zero.input, 0);
  assert.equal(zero.estimatedInput, null);
  assert.equal(zero.complete, true);
  const cached = cursorUsageTokens(row({ input_tokens: 100, output_tokens: 7 }, 80, 20));
  assert.equal(cached.uncached, 0);
  assert.equal(cached.read, 80);
  assert.equal(cached.write, 20);
});

test("partial observations retain known cache writes without inventing reads", () => {
  const value = cursorUsageTokens(row({ output_tokens: 7 }, null, 100));
  assert.equal(value.read, null);
  assert.equal(value.write, 100);
  assert.match(value.source, /部分/);
  assert.equal(value.complete, false);
});

test("totals without a cache breakdown do not claim known ordinary input", () => {
  const value = cursorUsageTokens(row({ input_tokens: 100, output_tokens: 7 }, null, 15));
  assert.equal(value.input, 100);
  assert.equal(value.uncached, null);
  assert.equal(value.complete, false);
  assert.match(value.source, /部分/);
  const invalid = cursorUsageTokens(row({ input_tokens: 100, output_tokens: 7 }, 80, 30));
  assert.equal(invalid.uncached, null);
  assert.equal(invalid.complete, false);
});

test("historical aggregates are not inferred to be cache reads", () => {
  const value = cursorUsageTokens({ input_uncached_tokens: 4, input_cached_tokens: 100, output_tokens: 2, routing_diagnostics_json: { protocol: "cursor-agent-run", cache_read_tokens: null, cache_write_tokens: 100 } });
  assert.equal(value.input, 104);
  assert.equal(value.read, null);
  assert.equal(value.write, 100);
  assert.equal(value.source, "未记录来源");
});

test("other providers and malformed data do not acquire Cursor semantics", () => {
  for (const value of [null, "{", "[]", {}, { protocol: "kiro" }]) {
    assert.equal(cursorUsageTokens({ routing_diagnostics_json: value }), null);
  }
});

test("configured Cursor estimates are visible on direct and source-key events", () => {
  const estimation = { input_tokens: true, output_tokens: true, cache_read_tokens: true, cache_write_tokens: true, cache_hit_rate_bps: 7500 };
  const value = cursorUsageTokens({ routing_diagnostics_json: {
    protocol: "cursor-agent-run", cursor_usage: { input_tokens: null, output_tokens: null, estimated_input_tokens: 1000, estimated_output_tokens: 37 },
    cursor_usage_accounting: { input_tokens: 1000, output_tokens: 37 },
    cursor_usage_estimation: estimation, cache_read_tokens: 750, cache_write_tokens: 0,
  }});
  assert.deepEqual([value.input, value.uncached, value.read, value.output], [1000, 250, 750, 37]);
  assert.match(value.source, /估算.*75%/);
  const source = cursorUsageTokens({ routing_diagnostics_json: { moderation_fallback: { provider_usage_body: { samples: [{ usage: {
    input_tokens: 1000, output_tokens: 37, input_tokens_details: { cached_tokens: 750, cache_write_tokens: 0 }, estimation,
  }}] } } } });
  assert.deepEqual([source.input, source.uncached, source.read, source.output], [1000, 250, 750, 37]);
  assert.match(source.source, /估算.*75%/);
});
