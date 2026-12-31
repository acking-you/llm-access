import assert from "node:assert/strict";
import test from "node:test";
import { accountTimeline, requestChainRole, usageDiagnostics } from "../src/console/usage-chain.ts";
import { protocolName, protocolTarget, protocolTimeline } from "../src/console/usage-protocol.ts";

test("per-attempt model evidence preserves the route and never guesses historical or unrelated sends", () => {
  const row = { model: "claude-opus-5.6", protocol: "kiro_responses" };
  const report = { status: "different", reported: "claude-sonnet-5.6" };
  const calls = protocolTimeline({ protocol_attempts: [
    row,
    { ...row, model_receipt: report },
    { ...row, protocol: "kiro_generate", model_receipt: { status: "alias", reported: "claude-opus-5-6" } },
    { ...row, model_receipt: { status: "conflict" } },
    { ...row, model_receipt: { ...report, reported: "https://example.invalid/?private" } },
    { ...row, protocol: "kiro_mcp", model_receipt: report },
  ] });
  assert.equal(calls[0].receipt, null);
  assert.equal(calls[1].model, row.model);
  assert.match(calls[1].receipt.text, /上游回报 claude-sonnet-5.6/);
  assert.ok(calls[1].receipt.warning);
  assert.ok(!calls[2].receipt.warning);
  assert.match(calls[2].receipt.text, /同一模型别名/);
  assert.ok(calls[3].receipt.warning);
  assert.equal(calls[4].receipt, null);
  assert.equal(calls[5].receipt, null);
});

test("entry, selections, physical retries and fallback are separate observations", () => {
  const first = usageDiagnostics({ routing_diagnostics_json: JSON.stringify({
    client_protocol: "openai_responses",
    kiro_cache_routing: { attempts: [
      { selected_account: "alpha", capability: "missing" },
      { selected_account: "beta", protocol_attempt_ids: [1, 2], capability: "listed" },
    ] },
    protocol_attempts: [
      { account_name: "beta", model: "original", protocol: "kiro_generate", status_code: 502, elapsed_ms: 0, endpoint: "/generateAssistantResponse" },
      { account_name: "beta", model: "original", protocol: "kiro_generate", outcome: "timeout" },
    ],
  }) });
  assert.equal(protocolName(first.client_protocol), "OpenAI Responses");
  assert.deepEqual(accountTimeline(first).map(a => a.sendIds), [[], [1, 2]]);
  const calls = protocolTimeline(first);
  assert.equal(calls[0].protocol, "Kiro Generate");
  assert.equal(calls[0].elapsedMs, 0);
  assert.equal(calls[0].endpoint, "/generateAssistantResponse");
  assert.equal(calls[0].status.text, "HTTP 502");
  assert.match(calls[1].status.text, /超时/);
  const next = protocolTimeline({ protocol_attempts: [{ protocol: "openai_chat_completions", model: "fallback", status_code: 200 }] });
  assert.equal(next[0].number, 1);
  assert.equal(next[0].protocol, "OpenAI Chat Completions");
  assert.equal(next[0].status.tone, "neutral");
});

test("protocol evidence does not infer sends from legacy URLs or leak query strings", () => {
  assert.equal(protocolTimeline({ request_url: "/v1/responses", model: "claude" }), null);
  assert.equal(protocolTimeline({ protocol_attempts: [null] }), null);
  assert.deepEqual(protocolTimeline({ protocol_attempts: [] }), []);
  const rows = protocolTimeline({ protocol_attempts: [
    { protocol: "kiro_responses", endpoint: "/v1/responses?secret=hidden", outcome: "cancelled" },
    { protocol: "opencode_decisions", scope: "managed_review", outcome: "transport_error" },
  ] });
  assert.equal(rows[0].endpoint, "");
  assert.equal(rows[0].protocol, "Kiro Responses");
  assert.equal(rows[0].status.text, "已取消");
  assert.equal(rows[1].protocol, "OpenCode Decisions");
  assert.equal(rows[1].managed, true);
  assert.equal(rows[1].status.tone, "danger");
  assert.equal(protocolName("__proto__"), "未知协议");
});

test("fallback labels follow actual sends even when the owner is Kiro", () => {
  const managed = { scope: "managed_hop", protocol: "anthropic_messages" };
  assert.equal(protocolTarget({ protocol_attempts: [managed, managed] }), "托管服务转发");
  assert.equal(protocolTarget({ protocol_attempts: [{ ...managed, scope: "inference" }] }), "Anthropic 通道");
  assert.equal(protocolTarget({ protocol_attempts: [managed, null] }), "");
  assert.equal(protocolTarget({ protocol_attempts: [] }), "");
  assert.equal(requestChainRole({ provider_type: "kiro", routing_diagnostics_json: {
    request_chain: { chain_id: "id", record_kind: "request", attempts: [{}, {}] },
  } }), "整条请求 · 2 层路由");
});
