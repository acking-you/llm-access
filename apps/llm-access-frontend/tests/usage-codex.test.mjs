import assert from "node:assert/strict";
import test from "node:test";
import { codexUsageEvidence, codexUsageSummary } from "../src/console/usage-codex.ts";

test("successful failover retains failed prologue and cumulative queue evidence", () => {
  const diagnostics = {
    codex_admission: { queued: true, wait_ms: 1250 },
    codex_attempt_events: [
      { decision: "queued", reasons: ["account_concurrency"] },
      { decision: "admitted", account: "a" },
      { decision: "precommit_failure", account: "a", status: 503, event_types: ["response.created", "response.in_progress", "response.failed"] },
      { decision: "retry_account", account: "a", attempt: 1, attempt_limit: 5 },
      { decision: "admitted", account: "b" },
      { decision: "stream_committed", account: "b" },
    ],
    codex_session_events: [{ decision: "draining_root" }],
  };
  const result = codexUsageEvidence(diagnostics);
  assert.equal(result.precommitFailures, 1);
  assert.equal(result.failovers, 1);
  assert.equal(result.stopReason, "");
  assert.equal(result.waitMs, 1250);
  assert.equal(result.rotations, 1);
  assert.deepEqual(codexUsageSummary([{provider_type: "codex", status_code: 200, routing_diagnostics_json: JSON.stringify(diagnostics)}]),
    { requests: 1, queued: 1, waitMs: 1250, precommitFailures: 1, failovers: 1, stopped: 0, rotations: 1 });
});

test("postcommit errors explain refusal to replay without inventing a failover", () => {
  const result = codexUsageEvidence({codex_attempt_events: [
    {decision: "stream_committed"}, {decision: "retry_stopped", reason: "downstream_committed", status: 503},
  ]});
  assert.equal(result.stopReason, "downstream_committed");
  assert.equal(result.failovers, 0);
  assert.equal(result.precommitFailures, 0);
});

test("malformed or historical diagnostics do not invent queue or retry decisions", () => {
  assert.equal(codexUsageEvidence({codex_attempt_events: [null, "invalid", []]}).events.length, 0);
  assert.deepEqual(codexUsageSummary([
    {provider_type: "kiro", routing_diagnostics_json: "{}"},
    {provider_type: "codex", routing_diagnostics_json: "{"},
    {provider_type: "codex", routing_diagnostics_json: "[]"},
  ]), {requests: 2, queued: 0, waitMs: 0, precommitFailures: 0, failovers: 0, stopped: 0, rotations: 0});
});


test("turn-state evidence distinguishes actual egress, settings and missing historical data", async () => {
  const { turnStateProxyLabel, turnStateSettingLabel } = await import("../src/console/usage-codex.ts");
  assert.equal(turnStateProxyLabel({kind:"direct"}), "直连");
  assert.equal(turnStateProxyLabel({kind:"proxy", name:"主代理", endpoint:"http://127.0.0.1:9000"}), "主代理 · http://127.0.0.1:9000");
  assert.equal(turnStateProxyLabel(undefined), "未记录");
  assert.match(turnStateProxyLabel({kind:"default"}), /继承进程代理/);
  assert.equal(turnStateSettingLabel(true), "已开启");
  assert.equal(turnStateSettingLabel(false), "已关闭");
  assert.equal(turnStateSettingLabel(undefined), "未记录");
});

test("local pool rejection shows each observed blocker without treating 503 as all accounts overloaded", async () => {
  const { codexPoolRejection } = await import("../src/console/usage-codex.ts");
  const result = codexPoolRejection({codex_pool_rejection: {
    source: "local_route_selection", earliest_retry_after_ms: 1500,
    blocker_counts: {model_overload_cooldown: 1, account_rpm: 2, account_concurrency: 1, account_cooldown: 0},
  }});
  assert.deepEqual(result.blockers, [
    {reason:"model_overload_cooldown", label:"模型过载冷却", count:1},
    {reason:"account_rpm", label:"RPM 已满", count:2},
    {reason:"account_concurrency", label:"并发已满", count:1},
  ]);
  assert.equal(result.earliestRetryMs, 1500);
  assert.equal(codexPoolRejection({codex_admission: {error_code:"server_is_overloaded"}}), null);
  assert.equal(codexPoolRejection({codex_pool_rejection: {source:"upstream"}}), null);
  assert.deepEqual(codexPoolRejection({codex_pool_rejection: {source:"local_route_selection", blocker_counts:{a:"2",b:-1,c:Infinity,d:0.5}}}), {blockers:[], earliestRetryMs:null});
});
