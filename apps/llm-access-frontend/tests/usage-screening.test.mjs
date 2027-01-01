import assert from "node:assert/strict";
import test from "node:test";
import { contentChecks, reviewReceipts } from "../src/console/usage-review.ts";
import { accountSends, originalUsageId } from "../src/console/usage-chain.ts";
import { protocolTimeline } from "../src/console/usage-protocol.ts";

test("review credit skips have no sends, classifier and balance faults stay distinct", () => {
  const send = { model: "permission-classifier", protocol: "kiro_generate", status_code: 400 };
  const fault = { ...send, upstream_error_class: "classifier_model_unavailable", cooldown_ms: 180000 };
  const attempts = [fault, { ...send, status_code: 402 }, send];
  const [sent, held] = reviewReceipts({ review_receipts: [
    { id: "attached", status_code: 502, protocol_attempts: attempts },
    { id: "held", local_skip: "review_kiro_no_funded_account", status_code: 503, protocol_attempts: [] },
  ] });
  const calls = protocolTimeline(sent.trace);
  assert.match(calls[0].reason, /INVALID_MODEL_ID.*3 分钟/);
  assert.equal(calls[1].reason, "账号额度耗尽");
  assert.equal(calls[2].reason, "");
  assert.equal(sent.skipped, undefined);
  assert.match(held.skipped, /保留线/);
  assert.equal(held.trace, undefined);
  const legacy = { protocol_attempts: [send], upstream_error_class: "classifier_model_unavailable" };
  assert.match(protocolTimeline(legacy)[0].reason, /INVALID_MODEL_ID/);
  assert.doesNotMatch(protocolTimeline(legacy)[0].reason, /冷却/);
  const other = { protocol_attempts: [{ protocol: "anthropic_messages", status_code: 402 }] };
  assert.equal(protocolTimeline(other)[0].reason, "");
});

test("the account dashboard sees the review account once with the parent Usage ID", () => {
  const send = { account_name: "unit", model: "test", protocol: "kiro_responses", started_at_ms: 123, status_code: 200 };
  const leaf = { kind: "content_review", id: "review", account_name: "unit", status_code: 200, protocol_attempts: [send] };
  const event = { id: "request", routing_diagnostics_json: { review_receipts: [leaf, leaf],
    content_review: { review_pool: leaf }, request_chain: { record_kind: "request", attempts: [{}] } } };
  const list = accountSends([event], "unit");
  assert.equal(list.length, 1);
  assert.equal(list[0].usage_id, "request");
  assert.equal(list[0].layer_status, 200);
  assert.deepEqual(accountSends([event], "other"), []);
});

const screen = { state: "matched", keyword_checked: true, matched: true, review_id: "signal", keyword_scan_ms: 0 };
const decision = { matched: true, review_id: "signal", review_model: "demo", review_action: "allow",
  review_attempted: true, review_latency_ms: 15, review_usage_event_id: "receipt" };
const checked = data => contentChecks({ content_screening: screen, content_review: data })[0];

test("a hit needs an explicit verdict for this signal, never a HTTP status or a Guard result", () => {
  for (const data of [null, { matched: true }, { ...decision, review_id: "other" },
    { ...decision, review_completed: false }, { ...decision, review_attempted: false },
    { ...decision, review_failure_kind: "timeout" }, { ...decision, review_policy_changed: true }]) {
    assert.equal(checked(data).tone, "warning");
  }
  assert.equal(contentChecks({ content_screening: screen, kiro_thinking_guard: decision, status_code: 200 })[0].tone, "warning");
  assert.equal(checked(decision).tone, "success");
  assert.equal(checked({ ...decision, review_action: "block" }).tone, "danger");
  assert.deepEqual(contentChecks({ kiro_thinking_guard: decision }), []);
});

test("keyword misses and confirmed or unmarked prior bans keep distinct provenance", () => {
  const scan = data => contentChecks({ content_screening: data })[0];
  assert.match(scan({ state: "clear", keyword_checked: true, matched: false }).note, /无需调用/);
  assert.match(scan({ state: "existing_ban", review_confirmed: true }).note, /此前已由模型确认/);
  assert.match(scan({ state: "existing_ban", review_confirmed: false }).note, /缺少/);
  const duplicate = scan({ state: "existing_ban", identity_scope: "content", review_confirmed: true, review_id: "same" });
  assert.equal(duplicate.label, "相同请求 · 沿用拦截");
  assert.match(duplicate.note, /未重审，未封禁会话/);
  assert.equal(duplicate.review, "same");
  assert.equal(duplicate.model, "");
  assert.equal(scan({ state: "clear" }), undefined);
});

test("a late decision replaces only its own unfinished keyword scan", () => {
  const root = {
    request_chain: { attempts: [{ routing_diagnostics_json: { content_screening: screen } }] },
    content_review: decision,
  };
  const proof = contentChecks(root);
  assert.equal(proof.length, 1);
  assert.equal(proof[0].tone, "success");
  assert.equal(proof[0].scanMs, 0);
  assert.equal(proof[0].reviewMs, 15);
  for (const [scope, label] of [["request", "仅拦截本次请求"], ["session", "模型拦截 · 会话封禁"], ["content", "模型拦截 · 相同请求"], ["node", "仅跳过当前节点"]]) {
    const scoped = contentChecks({ ...root, content_review: { ...decision, review_action: "block", review_block_scope: scope } });
    assert.equal(scoped[0].label, label);
  }
  const other = contentChecks({ ...root, content_review: { ...decision, review_id: "other" } });
  assert.deepEqual(other.map(item => item.tone), ["warning", "success"]);
  assert.equal(other[1].scanMs, undefined);
  const failed = { ...decision, review_completed: false, review_failure_kind: "timeout" };
  const attempt = { routing_diagnostics_json: { content_screening: screen, content_review: failed } };
  assert.equal(contentChecks({ ...root, request_chain: { attempts: [attempt] } })[0].tone, "warning");
});

test("an entry miss cannot hide a separate node review", () => {
  const clear = { state: "clear", matched: false, keyword_checked: true, keyword_scan_ms: 2 };
  const checks = contentChecks({ content_screening: clear, content_review: decision });
  assert.deepEqual(checks.map(item => item.tone), ["neutral", "success"]);
  assert.equal(checks[0].scanMs, 2);
  assert.equal(checks[1].reviewMs, 15);
  assert.equal(checks[1].scanMs, undefined);
});

test("duplicate verdicts across retries collapse, while receipt and parent remain addressable", () => {
  const reused = { ...decision, reused_for_attempt: true };
  const attempt = data => ({ routing_diagnostics_json: { content_screening: screen, content_review: data } });
  const receipt = { kind: "content_review", id: "leaf", status_code: 200, model: "demo" };
  const root = { request_chain: { attempts: [attempt(decision), attempt(reused)] },
    review_receipts: [receipt, receipt, null, { id: "" }], content_review: reused };
  assert.deepEqual(contentChecks(root), [checked(decision)]);
  assert.equal(checked(reused).reviewMs, undefined);
  assert.equal(checked(decision).scanMs, 0);
  assert.deepEqual(reviewReceipts(root), [{ label: "内容审核", id: "leaf", model: "demo", status: 200 }]);
  for (const links of [{ request_owner_id: "root" }, { kiro_request_chain: { request_usage_event_id: "root" }, moderation_fallback: { source_usage_event_id: "hop" } }]) {
    assert.equal(originalUsageId({ routing_diagnostics_json: JSON.stringify(links) }), "root");
  }
});

test("the live screening window is visible without rewriting historical reports", () => {
  const older = contentChecks({ content_screening: screen, content_review: decision })[0];
  const current = contentChecks({ content_screening: { ...screen, recent_message_limit: 4 }, content_review: decision })[0];
  assert.equal(current.label, older.label);
  assert.equal(current.model, older.model);
  assert.match(current.note, /最近最多 4 条有效消息/);
  assert.doesNotMatch(older.note, /最近最多/);
});
