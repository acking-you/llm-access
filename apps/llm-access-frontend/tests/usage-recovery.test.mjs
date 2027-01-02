import assert from "node:assert/strict";
import test from "node:test";
import { continuationUsage, nativeCacheHitRate, recoveryInfo, recoverySummary } from "../src/console/usage-recovery.ts";
import { receipt } from "./usage-recovery.fixture.mjs";

test("cache reads are divided by all input including writes, never guessed from an incomplete receipt", () => {
  const sample = { inputTokens: 20, cachedReadTokens: 750, cachedWriteTokens: 230, outputTokens: 300 };
  assert.equal(nativeCacheHitRate(sample), "75.0%");
  assert.equal(nativeCacheHitRate({ ...sample, cachedReadTokens: 0 }), "0.0%");
  assert.equal(nativeCacheHitRate({ inputTokens: 0, cachedReadTokens: 0, cachedWriteTokens: 0 }), "—");
  for (const value of [undefined, null, "0", -1, Number.MAX_SAFE_INTEGER]) {
    assert.equal(nativeCacheHitRate({ ...sample, cachedWriteTokens: value }), "—");
  }
});

test("continuations show only a verified final sample without changing incremental accounting", () => {
  const row = { id: receipt.usage_id, status_code: 200, input_uncached_tokens: 0, input_cached_tokens: 0, output_tokens: 0 };
  const usage = { inputTokens: 4, cachedReadTokens: 21, cachedWriteTokens: 200, outputTokens: 80 };
  const visit = { ...receipt, stage: "P0", transfer: { usage_shared: true, native_usage: usage } };
  const diagnostics = { liftgate_recovery: visit };
  const result = continuationUsage(row, diagnostics);
  assert.equal(result.kind, "shared");
  assert.equal(result.output, 80);
  assert.equal(row.output_tokens, 0);
  assert.equal(continuationUsage(row, { liftgate_recovery: receipt }).kind, "unknown");
  assert.equal(continuationUsage(row, { liftgate_recovery: { ...visit, receipt_verified: false } }), null);
  assert.equal(continuationUsage({ ...row, id: "other" }, diagnostics), null);
  assert.equal(continuationUsage({ ...row, output_tokens: 4 }, diagnostics), null);
  assert.equal(continuationUsage({ ...row, status_code: 503 }, diagnostics), null);
  const attempts = [{ ...row, routing_diagnostics_json: diagnostics }];
  const chain = { ...diagnostics, request_chain: { attempts } };
  assert.equal(continuationUsage(row, chain).kind, "shared");
  attempts[0].id = row.id + "-1";
  assert.equal(continuationUsage(row, chain).kind, "shared");
  assert.equal(continuationUsage(row, { ...diagnostics, moderation_fallback: { target_provider: "cursor" } }), null);
  assert.match(recoveryInfo({ ...visit, transfer: { method: "inline_history", reuse: "expired_tool_results" } }).reuse, /迟到的工具/);
  attempts.push({ id: row.id + "-1", routing_diagnostics_json: {} });
  assert.equal(continuationUsage(row, chain), null);
  const list = { ...chain, moderation_fallback: { target_provider: "liftgate-claude-code" },
    liftgate_recovery: { ...receipt, status: "waiting" } };
  const late = { id: receipt.id, usage_id: receipt.usage_id, native_usage: usage, usage_shared: true };
  assert.equal(continuationUsage(row, list).kind, "unknown");
  const pending = { id: receipt.id, usage_id: receipt.usage_id, state: "pending" };
  assert.equal(continuationUsage({ ...row, liftgate_usage: pending }, list).label, "回执待核对，请稍后刷新");
  assert.equal(continuationUsage({ ...row, liftgate_usage: { ...pending, id: "bad" } }, list).label, "未收到独立用量回执");
  assert.equal(continuationUsage({ ...row, liftgate_usage: pending }, diagnostics).kind, "shared");
  assert.deepEqual(continuationUsage({ ...row, liftgate_usage: late }, list), result);
  for (const changed of [{id: "f".repeat(32)}, {usage_id: row.id + "-1"},
    {usage_shared: "true"}, {native_usage: { ...usage, outputTokens: -1 }}]) {
    assert.equal(continuationUsage({ ...row, liftgate_usage: { ...late, ...changed } }, list).kind, "unknown");
  }
  attempts.at(-1).routing_diagnostics_json = { moderation_fallback: { target_provider: "grok" } };
  assert.equal(continuationUsage({ ...row, liftgate_usage: late }, list), null);
  assert.equal(list.liftgate_recovery.transfer.native_usage, undefined);
});

test("per-visit receipt separates tool source, actual protocol, P2 confirmation and cleanup", () => {
  const state = recoveryInfo(receipt);
  assert.equal(state.source, "Grok · grok-4.7");
  assert.equal(state.target, "claude-code · claude-opus-5-6");
  assert.equal(state.stage, "P2 · 历史导入");
  assert.equal(state.fileState, "已回收");
  assert.equal(state.trimCause, "数量和体积");
  assert.equal(state.loading, "完整加载");
  assert.equal(state.cli, "已提交");
  assert.equal(state.sourceId, receipt.source_usage_id);
  assert.equal(state.detailPath, "/admin/llm-gateway/liftgate-recoveries/" + receipt.id + "?usage_id=" + receipt.usage_id);
  for (const [stage, expected] of [["fresh", "新会话"], ["P0", "P0 · 原会话续接"], ["P1", "P1 · 增量恢复"]]) {
    const r = recoveryInfo({ ...receipt, stage, files: "none" });
    assert.equal(r.stage, expected);
    assert.equal(r.loading, "");
  }
});

test("a submitted partial read is never counted as a completed import or replayed on the Grok row", () => {
  const failed = { ...receipt, status: "failed", stage: "P3", failed_stage: "P2",
    transfer: { ...receipt.transfer, confirmed_parts: 2 }, fallback_reason: "incomplete_read" };
  const info = recoveryInfo(failed);
  assert.equal(info.submitted, true);
  assert.equal(info.loading, "未完整加载");
  assert.equal(info.via, "P2 · 历史导入");
  assert.equal(info.confirmed, false);
  const summary = recoverySummary({ request_chain: { attempts: [
    { routing_diagnostics_json: { liftgate_recovery: failed } },
    { routing_diagnostics_json: { moderation_fallback: { target_provider: "cursor" } } },
  ] } });
  assert.equal(summary.label, "P3 · 交回原链");
  assert.equal(summary.tone, "warning");
  assert.match(summary.title, /历史分段未全部确认/);
  assert.match(summary.title, /裁剪 3 张/);
  assert.equal(recoverySummary({}), null);
});

test("missing, foreign, and denied artifacts cannot turn into success or unsafe links", () => {
  assert.equal(recoveryInfo({ ...receipt, id: "../other" }), null);
  assert.equal(recoveryInfo({ ...receipt, instance: "another" }), null);
  assert.equal(recoveryInfo({ ...receipt, usage_id: "https://example.invalid/", source_usage_id: "../unsafe" }).detailPath, "");
  const unknown = recoveryInfo({ ...receipt, receipt_verified: false, status: "unknown", stage: null });
  assert.equal(unknown.confirmed, false);
  assert.equal(unknown.cli, "提交未确认");
  const skipped = recoveryInfo({ ...receipt, stage: "P3", receipt_verified: false, sent_to_liftgate: false,
    source_usage_id: "forged", failure: "scope_conflict", status: "failed" });
  assert.equal(skipped.sourceId, "");
  assert.equal(skipped.detailPath, "");
  assert.equal(skipped.cli, "未提交");
  assert.equal(skipped.status, "未发送");
  assert.match(skipped.failure, /归属/);
});

test("separate session matches, visible summaries and relay timing from signed or missing blocks", () => {
  const input = { ...receipt, session_ref: "ab".repeat(12), transfer: { ...receipt.transfer, method: "native_resume",
    reuse: "verified_checkpoint", matched_messages: 176, delta_messages: 1, relay_text_ms: 397, signature: "ignored" } };
  const r = recoveryInfo(input);
  assert.equal(r.session, input.session_ref);
  assert.equal(r.reuse, "已核验检查点");
  assert.equal(r.method, "从原生检查点恢复");
  assert.equal(r.publicSummary, "未收到公开摘要");
  assert.equal(r.textTime, "网关收到 · 397 ms");
  const timing = recoveryInfo({ ...input, status: "waiting", stream_finished: true, transfer: {
    ...input.transfer, relay_summary_ms: 0, relay_summary_chars: 16, relay_tool_ms: 1400,
    sse_summary_ms: 3, sse_summary_chars: 16, sse_tool_ms: 1402,
  } });
  assert.deepEqual(timing.delivery.events.map(e => e.kind), ["公开摘要", "正文", "工具调用"]);
  assert.equal(timing.delivery.events[0].received, "0 ms");
  assert.equal(timing.delivery.events[0].sent, "3 ms");
  assert.equal(timing.delivery.mismatch, false);
  assert.equal(timing.toolTime, "网关收到 · 1,400 ms");
  const missing = recoveryInfo({ ...input, transfer: { ...input.transfer, relay_summary_chars: 16, sse_summary_chars: 0 } });
  assert.equal(missing.delivery.mismatch, true);
  assert.equal(recoveryInfo({ ...input, receipt_verified: false }).delivery, null);
  const live = recoveryInfo({ ...input, session_ref: "bad/value", transfer: { ...input.transfer,
    first_summary_ms: 0, summary_source: "transcript", first_text_ms: 386, text_source: "display" } });
  assert.equal(live.publicSummary, "公开摘要 · 0 ms");
  assert.equal(live.textTime, "MessageDisplay · 386 ms");
  assert.equal(live.session, "");
  assert.equal(recoveryInfo({ ...input, receipt_verified: false }).session, "");
  const rejected = recoveryInfo({ ...input, stage: "P3", status: "failed", failure: "unverified_fork" });
  assert.match(rejected.failure, /未提交增量/);
});

test("tool matching distinguishes checked peer failures from local issuer conflicts", () => {
  const failure = { ...receipt, status:"failed", stage:"P3", failure:"invalid_batch",
    acknowledged_ms:null, transfer:{tool_match_failure:"parent_mismatch"} };
  assert.equal(recoveryInfo(failure).beforePreparation, true);
  assert.equal(recoveryInfo(failure).cli, "未提交");
  const prepared = recoveryInfo({...failure,transfer:{...failure.transfer,submitted_ms:123}});
  assert.equal(prepared.beforePreparation,false);
  assert.equal(prepared.cli,"已提交");
  assert.equal(recoveryInfo(failure).mismatch, "来源请求或裁剪前的历史指纹不一致");
  const replay = {...failure,transfer:{tool_match_failure:"already_received"}};
  assert.equal(recoveryInfo(replay).mismatch, "这批工具结果已经接收，请从最新回复继续");
  assert.equal(recoveryInfo({...replay,receipt_verified:false}).mismatch, "");
  assert.equal(recoveryInfo({...failure,receipt_verified:false}).mismatch, "");
  assert.equal(recoveryInfo({...failure,transfer:{tool_match_failure:"never show private text"}}).mismatch,"");
  const local = {...failure,sent_to_liftgate:false,receipt_verified:false,failure:"scope_conflict",
    tool_match_failure:"arguments_changed"};
  assert.equal(recoveryInfo(local).mismatch,"工具名或参数与实际发出时不一致");
  assert.equal(recoveryInfo({...local,stage:"P0",status:"completed"}).mismatch,"");
});

test("Bash echo markers are bounded and distinguish a denied handoff", () => {
  const valid = recoveryInfo({ ...receipt, restored_directory_echoes: 2 });
  assert.equal(valid.directoryEchoes, 2);
  for (const value of [-1, 0, 1.1, 513, "2", null, undefined]) {
    assert.equal(recoveryInfo({ ...receipt, restored_directory_echoes: value }).directoryEchoes, 0);
  }
  const failure = recoveryInfo({ ...receipt, stage: "P3", status: "failed", sent_to_liftgate: false,
    receipt_verified: false, tool_match_failure: "directory_echo_unverified" });
  assert.match(failure.mismatch, /工作目录/);
});
