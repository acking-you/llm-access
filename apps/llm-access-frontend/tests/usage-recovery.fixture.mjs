import assert from "node:assert/strict";

const id = "0f1e2d3c4b5a6987f0123456789abcde";
const reused = "llm-usage-762dad45-4fb8-4f2a-a101-a40cde7425a9";
const exhausted = "llm-usage-152dad45-4fb8-4f2a-a101-a40cde7425a9";
const ping = "llm-usage-c489400a-a6ce-4b45-8cc7-8b79143517ef";
const exact = "llm-usage-32c156d2-59f1-4b1f-aba4-8b79143517ef";
const usage = "llm-usage-8b002a00-4748-409b-86b9-be7741e3fa21";
const local = "llm-usage-319ab4d7-febe-4648-a142-a40aca773333";
const protectedHistory = "llm-usage-12b207a5-30ec-40ef-bd35-25509b9dd352";
const toolSkipped = "llm-usage-12b207a5-30ec-40ef-bd35-25509b9dd353";
const sol = "llm-usage-974cb308-0569-4b51-af9d-2daef8c229fd";
const source = "llm-usage-f55457bf-d5a7-4856-a035-15f96f15d41d";

export const receipt = {
  id, usage_id: usage, source_usage_id: source, instance: "claude-code", source: "grok",
  model: "claude-opus-5-6", requested_model: "claude-fable-5", source_model: "grok-4.7",
  protocol: "openai_responses", stage: "P2", files: "reclaimed", receipt_verified: true,
  sent_to_liftgate: true, messages: 184, tools: 12, calls: 63, results: 63, file_bytes: 1220016,
  status: "completed", estimated_tokens: 418200, elapsed_ms: 3911, created_ms: 1774321100000,
  accessed_ms: 1774321110912, acknowledged_ms: 1774321103911, deleted_ms: 1774321103914,
  transfer: {
    trigger: "both", input_limit: 1048576, normalized_bytes: 1187733, prompt_bytes: 712,
    reader_parts: 4, confirmed_parts: 4, reader_bytes: 1220016, submitted_ms: 1774321101040,
    image_count: 19, image_bytes: 28835840, image_count_limit: 16, image_bytes_limit: 25165824,
    prepared_count: 16, prepared_bytes: 20971520, removed: 3, removed_bytes: 7864320, optimized: 1,
    count_exceeded: true, bytes_exceeded: true,
  },
};

const fork = {
  ...receipt, session_ref: "34a7b98cfcb2490789abcdef", transfer: {
    ...receipt.transfer, method: "transcript_fork", reuse: "foreign_results", matched_messages: 175, delta_messages: 9,
    archived_images: 14, reader_calls: 0, reader_parts: 0, confirmed_parts: 0, reader_bytes: 0, paste_limit: 131072,
    relay_summary_ms: 4200, relay_text_ms: 5050,
    terminal: { prepare_ms: 187, paste_ms: 7, pasted_bytes: 712, suffix_visible: true, enter_sent: true, hook_received: true, ack_ms: 51, issue: null },
  },
};

export function recoveryFixture() {
  let queries = 0;
  return {
    get count() { return queries; },
    response(url) {
      if (url.pathname === "/admin/llm-gateway/liftgate-recoveries/" + id) {
        queries++;
        assert.equal(url.searchParams.get("usage_id"), usage);
        return { ...fork, transfer: { ...fork.transfer, first_summary_ms: 4190, first_text_ms: 5030,
          text_source: "display", summary_source: "transcript" }, status: "completed", retired_ms: 1774321111211, unexpected_field: "never-print-this" };
      }
      if (url.pathname.endsWith("/usage/" + local)) {
        const original = "claude-fable-5-1";
        const actual = "claude-opus-5.5";
        const decision = {
          requested_model: original, effective_model: actual,
          kiro_tool_policy:{version:1,action:"compiled",declared:20,builtin:2,mcp:17,hosted:0,excluded:1,history_only:2},
          kiro_catalog_discovery: { model: "claude-fable-5.1", native_model: null, candidates: 250, listed: 0, not_listed: 250,
            checks: [], substitute: { model: actual, accounts: 121, reason: "not_listed" } },
          kiro_cache_routing: {
            catalog_selection: { candidates: 250, live: 4, from_valkey: 246, from_postgres: 0, unknown: 0, runtime_ready: 250,
              refresh_due: 0, listed: 121, not_listed: 129, restricted: 0, cooldown: 0 },
            attempts: [{ selected_account: "claude-demo", upstream_model: actual, capability: "listed", protocol_attempt_ids: [1],
              catalog: { source: "valkey", memory_hit: true, age_seconds: 1080, runtime_ready: true, refreshed: false } }],
          },
          protocol_attempts: [{ account_name: "claude-demo", model: actual, scope: "inference", protocol: "kiro_responses",
            attempt: 1, status_code: 200, elapsed_ms: 890, outcome: "completed" }],
        };
        return { id: local, provider_type: "kiro", key_name: "研发环境", status_code: 200, model: original, mapped_model: actual,
          request_method: "POST", request_url: "/v1/messages", account_name: "claude-demo", input_tokens: 2167, output_tokens: 35,
          routing_diagnostics_json: JSON.stringify({ ...decision, client_protocol: "anthropic_messages",
            harness: { id:"claude-code",tool_count:20,kiro_tools:{version:2,policy:"claude_builtin_mcp",declared:20,mapped:2,mcp:17,
              excluded:1,history_only:2,hosted:0,restored:1,mcp_restored:3,excluded_reasons:{panel:1},
              bindings:[{source:"Read",target:"read_file",arguments:[["file_path","path"]],restored:1},
                {source:"Write",target:"fs_write",arguments:[["file_path","path"],["content","text"]]}]}},
            request_chain: {
            chain_id: "local", request_usage_event_id: local, record_kind: "request", complete: true, attempts: [
              { id: local, provider_type: "kiro", model: actual, account_name: "claude-demo", mapped_model: actual, status_code: 200,
                routing_diagnostics_json: decision, input_tokens: 2167, output_tokens: 35 },
            ] } }) };
      }
      if (url.pathname.endsWith("/usage/" + toolSkipped)) {
        return { id:toolSkipped,provider_type:"kiro",model:"claude-opus-5.5",status_code:200,
          routing_diagnostics_json: JSON.stringify({client_protocol:"anthropic_messages",request_chain:{
            chain_id:"skip-tools",request_usage_event_id:toolSkipped,record_kind:"request",complete:true,attempts:[
              {id:toolSkipped,provider_type:"kiro",model:"claude-opus-5.5",status_code:503,input_uncached_tokens:0,output_tokens:0,
                error_message:"private fixture message",routing_diagnostics_json:{protocol_attempts:[],
                  kiro_tool_policy:{version:1,action:"skip",reason:"collision",sent:false,declared:12}}},
              {id:toolSkipped+"-1",provider_type:"cursor",model:"grok-4.7",status_code:200,input_uncached_tokens:24,output_tokens:7,
                routing_diagnostics_json:{protocol_attempts:[{attempt:1,model:"grok-4.7",protocol:"anthropic_messages",status_code:200}]}}
            ]}}) };
      }
      if (url.pathname.endsWith("/usage/" + protectedHistory)) {
        const original = "claude-opus-5.6", alternative = "claude-opus-5.5";
        const decision = {
          requested_model: original, effective_model: alternative, protocol_attempts: [],
          kiro_catalog_discovery: { model: original, candidates: 200, listed: 0, not_listed: 199, busy: 1,
            substitute: { model: alternative, accounts: 84, reason: "no_verified_match" } },
          kiro_refusal_guard: { action: "history_skip", sent: false, fallback_eligible: true,
            prior: { reason: "conversation", usage_id: source, until_ms: Date.UTC(2026, 4, 14, 10, 28) },
            history_match: { source: "normalized", matched_messages: 3, messages: 11 } },
        };
        return { id: protectedHistory, provider_type: "kiro", model: original, status_code: 200,
          routing_diagnostics_json: JSON.stringify({ client_protocol: "anthropic_messages", request_chain: {
            chain_id: "protected", request_usage_event_id: protectedHistory, record_kind: "request", complete: true,
            attempts: [
              { id: protectedHistory, provider_type: "kiro", model: alternative, status_code: 403,
                error_class: "kiro_upstream_refusal", error_message: "previous refusal (gateway)",
                input_uncached_tokens: 0, output_tokens: 0, routing_diagnostics_json: decision },
              { id: protectedHistory + "-1", provider_type: "kiro", model: "grok-4.7", status_code: 200,
                account_name: "demo", output_tokens: 23, routing_diagnostics_json: {
                  moderation_fallback: { target_provider: "grok" } } },
            ],
          } }) };
      }
      if (url.pathname.endsWith("/usage/" + exhausted)) {
        const model = "grok-4.7";
        const original = "claude-opus-5-6";
        const quota = { reason: "liftgate_quota_window", window: "five_hour", retry_after_ms: 2760000, reset_ms: Date.UTC(2026, 11, 30, 10, 30) };
        const report = {
          liftgate: { provider: "liftgate-claude-code", rpm: 20, approved: false, reason: quota.reason, quota, sent: false },
          moderation_fallback: { target_provider: "cursor", target_model: model, attempted: true },
          protocol_attempts: [{ attempt: 1, protocol: "anthropic_messages", model, scope: "managed_hop", status_code: 200, elapsed_ms: 1261, outcome: "completed" }],
        };
        return { id: exhausted, key_name: "研发环境", provider_type: "kiro", status_code: 200, model: original, mapped_model: model,
          request_method: "POST", request_url: "/v1/messages", routing_diagnostics_json: JSON.stringify({ ...report, request_chain: {
            chain_id: "limit", request_usage_event_id: exhausted, record_kind: "request", complete: true, attempts: [
              { id: exhausted, provider_type: "kiro", model: original, status_code: 400, routing_diagnostics_json: {} },
              { id: exhausted + "-1", provider_type: "kiro", account_name: "cursor", mapped_model: model, status_code: 200,
                routing_diagnostics_json: report, output_tokens: 95 },
            ] } }) };
      }
      if (url.pathname.endsWith("/usage/" + reused)) {
        const model = "claude-opus-5-6";
        const live = { ...receipt, usage_id: reused, stage: "P0", source: "liftgate", source_usage_id: usage,
          model, requested_model: model, source_model: model, session_ref: fork.session_ref, protocol: "anthropic_messages",
          files: "none", file_bytes: 0, messages: 325, tools: 16, calls: 179, results: 179, elapsed_ms: 8,
          transfer: { trigger: "live", method: "live_tool", reuse: "awaiting_tool", matched_messages: 323,
            delta_messages: 1, archived_images: 0, reader_calls: 0, pruned_prefix_images: 1, image_count: 1,
            native_usage: { inputTokens: 7, outputTokens: 125, cachedReadTokens: 1280, cachedWriteTokens: 264 }, usage_shared: true,
            image_bytes: 55231, prepared_count: 1, prepared_bytes: 55231, submitted_ms: 1774321101040 } };
        const info = { liftgate_affinity: { priority: true, reason: "verified_tool_batch", session_ref: live.session_ref, source_usage_id: usage, age_ms: 3812 },
          liftgate_recovery: live, liftgate_admission: { allowed: true }, liftgate: { provider: "liftgate-claude-code", approved: true,
          reason: "handoff_reused", model, requested_model: model, rpm: 20, mapping: { family: "opus", source: "instance" },
          review: { review_policy: "liftgate_keywords_v2", keyword_checked: true, keyword_scan_ms: 2, tool_scan_ms: 3,
            matched: true, match_scope: "tool_call", review_reused: true, review_attempted: false, review_completed: true,
            upstream_allowed: true, review_outcome: "allow", review_model: "gpt-5.6-sol", review_usage_event_id: sol,
            prior_messages: 184, prior_tool_calls: 63, new_tool_calls: 2, review_age_ms: 25700 } } };
        return { id: reused, key_name: "研发环境", provider_type: "kiro", status_code: 200, model,
          request_method: "POST", request_url: "/v1/messages", routing_diagnostics_json: JSON.stringify(info) };
      }
      if (url.pathname.endsWith("/usage/" + sol)) {
        const model = "gpt-5.6-sol";
        const original = "claude-opus-5-6";
        const info = {
          sol_pool_fallback: { model, terminal: true, previous_status: 402, pool: {
            ready: 43, eligible: 50, busy: 7, restored: 63, from_valkey: 54, from_postgres: 9, live: 36, candidates: 100,
            unknown: 1, runtime_ready: 86, refresh_due: 7, has_claude: 40, restricted: 2, no_model: 7,
          } },
          sol_authorized_accounts: 41,
          kiro_cache_routing: { attempts: [{ selected_account: "sol-demo", upstream_model: model, capability: "listed",
            catalog: { source: "valkey", age_seconds: 300, memory_hit: true, runtime_ready: true, refreshed: false } }] },
          kiro_context_compaction: {
            outcome: "compacted", model, duration_ms: 27, triggers:["input_tokens"], budget: {input_tokens:272000,content_chars:1000000},
            sol_short_context:{limit:272000,estimator:"o200k_base+vision", omitted_tool_reasoning_blocks:3},
            stages:[{operation:"omit_settled_tool_reasoning",before:{estimated_input_tokens:298546},after:{estimated_input_tokens:172546},shortened_results:0,removed_exchanges:0}],
            before: { estimated_input_tokens:298546, input_content_chars:3200, pdf:{documents:1,bytes:337202,pages:4,estimated_tokens:168601} },
            after: { estimated_input_tokens:172546, input_content_chars:3200, pdf:{documents:1,bytes:337202,pages:4,estimated_tokens:168601} },
          },
          protocol_attempts: [{ protocol: "kiro_responses", attempt: 1, model, scope: "inference",
            status_code: 200, outcome: "completed", account_name: "sol-demo", elapsed_ms: 920 }],
        };
        return { id: sol, provider_type: "kiro", key_name: "研发环境", status_code: 200, model: original,
          mapped_model: model, request_url: "/v1/messages", request_method: "POST",
          routing_diagnostics_json: JSON.stringify({ ...info, client_protocol: "anthropic_messages", request_chain: {
            chain_id: "sol-route", request_usage_event_id: sol, record_kind: "request", complete: true, attempts: [
              { id: sol, model: original, provider_type: "kiro", status_code: 429, account_name: "claude-demo", mapped_model: "claude-sonnet-5.6",
                routing_diagnostics_json: {
                  kiro_cache_routing: {
                    catalog_selection: { candidates: 16, live: 10, from_valkey: 4, from_postgres: 1, unknown: 1,
                      runtime_ready: 14, refresh_due: 1, not_listed: 4, restricted: 0, cooldown: 1 },
                    attempts: [{ selected_account: "claude-demo", upstream_model: original, capability: "listed",
                      catalog: { source: "postgres", age_seconds: 96000, refresh_due: true, runtime_ready: false,
                        memory_hit: false, refreshed: true } }],
                  },
                  kiro_model_cooldown: { accounts: ["example-01","example-02","example-03","example-04","example-05"], skipped_count: 5, model: original },
                  kiro_policy_fallback: { failure_status: 429, switches: [
                    { from: original, to: "claude-sonnet-5.6", selection: "configured", result:"refused", sent_upstream:true, first_protocol_attempt:2 },
                    { from: "claude-sonnet-5.6", to: "claude-haiku-5.5", selection: "same_account_claude", configured_skip:"already_tried", result:"failed", sent_upstream:false, local_rpm:{limit:10, observed:10, retry_after_ms:3700} },
                  ] },
                  protocol_attempts: [original,"claude-sonnet-5.6"].map((model, i) => ({
                    protocol: "kiro_responses", attempt: i + 1, model, account_name: "claude-demo", scope: "inference",
                    status_code: 200, outcome: "refused", elapsed_ms: 180 + i * 64,
                  })) } },
              { id: sol + "-1", model: original, provider_type: "kiro", status_code: 402, mapped_model: "grok-4.7",
                routing_diagnostics_json: { moderation_fallback: { target_provider: "cursor", target_model: "grok-4.7", attempted: true },
                  kiro_policy_fallback: { switches: [{from:original,to:"claude-sonnet-5.6",result:"failed"}] },
                  grok_balance: { state:"snapshot", managed_service_contacted:true, sent_to_upstream:false, retry_after_seconds:60 },
                  protocol_attempts: [{ protocol: "anthropic_messages", attempt: 1, model: "grok-4.7", scope: "managed_hop",
                    status_code: 402, outcome: "failed", elapsed_ms: 92 }] } },
              { id: sol + "-2", model: original, provider_type: "kiro", status_code: 200, mapped_model: model, account_name: "sol-demo",
                routing_diagnostics_json: info, output_tokens: 28 },
            ],
          } }),
        };
      }
      if (url.pathname.endsWith("/usage/" + ping) || url.pathname.endsWith("/usage/" + exact)) {
        const ok = url.pathname.endsWith("/usage/" + exact);
        return { id: ok ? exact : ping, key_name: "本地测试", provider_type: "kiro", status_code: 200, model: "claude-opus-5-6", request_method: "POST",
          request_url: "/v1/messages", routing_diagnostics_json: JSON.stringify({ special_request_type: "local_ping",
            client_protocol: "anthropic_messages", protocol_attempts: [], local_ping: {
              kind: ok ? "exact_ok" : "ping", synthetic_response: true, upstream_called: false, stream: !ok,
            } }) };
      }
      if (url.pathname.endsWith("/usage/" + source)) {
        return { id: source, provider_type: "kiro", status_code: 200, model: "grok-4.7", mapped_model: "grok-4.7", request_method: "POST", request_url: "/v1/responses" };
      }
      if (!url.pathname.endsWith("/usage/" + usage)) return undefined;
      const { model, requested_model: original, protocol } = receipt;
      const report = {
        liftgate_recovery: fork, moderation_fallback: { target_provider: "liftgate-claude-code", target_model: model, attempted: true },
        liftgate_admission: { allowed: true }, liftgate: { provider: "liftgate-claude-code", approved: true, rpm: 20,
          reason: "keyword_clear", requested_model: original, model,
          mapping: { family: "fable", source: "instance", override: false },
          review: { review_policy: "liftgate_keywords_v2", keyword_checked: true, keyword_scan_ms: 4, tool_scan_ms: 2,
            keyword_action: "allow", matched: false, review_attempted: false, review_completed: false } },
        protocol_attempts: [{ attempt: 1, protocol, account_name: "claude-code", model, scope: "managed_hop", status_code: 200, elapsed_ms: 3940, outcome: "completed" }],
      };
      return {
        id: usage, provider_type: "kiro", model: original, mapped_model: model, key_name: "研发环境", status_code: 200,
        request_url: "/v1/responses", request_method: "POST",
        routing_diagnostics_json: JSON.stringify({ ...report, client_protocol: protocol, request_chain: {
          chain_id: "demo", request_usage_event_id: usage, record_kind: "request", complete: true, attempts: [
            { id: usage, provider_type: "kiro", account_name: "kiro-primary", model: original, status_code: 400, routing_diagnostics_json: {} },
            { id: usage + "-1", provider_type: "kiro", account_name: "claude-code", mapped_model: model, status_code: 200,
              routing_diagnostics_json: report, output_tokens: 238 },
          ],
        } }),
      };
    },
  };
}

export async function verifyRecovery(page, address, fixture, shot, mobile = false) {
  const before = fixture.count;
  await page.goto(address + "/usage?usage_id=" + local);
  const choice = page.getByLabel("Kiro 型号选择", { exact: true });
  await choice.getByText("型号预查 · 250 个候选账号", { exact: true }).waitFor();
  await choice.getByText("claude-fable-5-1", { exact: true }).waitFor();
  await choice.getByText("claude-opus-5.5", { exact: true }).waitFor();
  await choice.getByText("121 个账号支持", { exact: true }).waitFor();
  await choice.getByText("预查未匹配", { exact: true }).waitFor();
  assert.equal(await choice.count(), 1);
  await choice.evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  assert.equal(await choice.evaluate(el => [el, ...el.querySelectorAll("b, span, small")].every(item => item.scrollWidth <= item.clientWidth + 2)), true);
  await shot(mobile ? "mobile-native-opus" : "native-opus");
  const mcp = page.getByLabel("Kiro 工具映射", { exact: true });
  await mcp.getByText(/MCP 已还原 3 次/).waitFor();
  await mcp.evaluate(el => el.scrollIntoView({block:"center",behavior:"instant"}));
  assert.equal(await mcp.evaluate(el => el.scrollWidth <= el.clientWidth + 2), true);
  await shot(mobile ? "mobile-mcp" : "mcp");
  await page.goto(address + "/usage?usage_id=" + toolSkipped);
  const toolSkip = page.getByLabel("Kiro 主池工具策略", { exact:true });
  await toolSkip.getByText(/存在工具名或参数名冲突/).waitFor();
  await page.getByText("网关跳过 · HTTP 503", {exact:true}).waitFor();
  const skippedNode = toolSkip.locator("xpath=ancestor::li[1]");
  assert.doesNotMatch(await skippedNode.innerText(), /输入：0|private fixture message|本次 HTTP 503/);
  await page.getByText("本次 HTTP 200", {exact:true}).first().waitFor();
  await toolSkip.evaluate(el => el.scrollIntoView({block:"center",behavior:"instant"}));
  await shot(mobile ? "mobile-skip-tools" : "skip-tools");
  await page.goto(address + "/usage?usage_id=" + protectedHistory);
  const history = page.getByLabel("Kiro 拒答历史保护", { exact: true });
  await history.getByText(/11 条消息中的前 3 条/).waitFor();
  await choice.getByText("84 个账号支持", { exact: true }).waitFor();
  await page.getByText("网关跳过 · HTTP 403", { exact: true }).waitFor();
  await page.getByText("本次 HTTP 200", { exact: true }).first().waitFor();
  assert.equal(await choice.getByRole("link").getAttribute("href"), "/console/kiro/claude-access");
  const skippedStep = history.locator("xpath=ancestor::li[1]");
  assert.doesNotMatch(await skippedStep.innerText(), /0 \/ 200|输入：0|previous refusal|本次 HTTP 403/);
  await history.evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  await shot(mobile ? "mobile-protected-history" : "protected-history");
  await page.goto(address + "/usage?usage_id=" + exhausted);
  const skipped = page.getByLabel("Liftgate 内容审核", { exact: true });
  await skipped.getByText(/5 小时额度.*未向该节点发送请求.*预计恢复/).waitFor();
  assert.equal(await page.getByText("未发送 · 200", { exact: true }).count(), 0);
  await page.getByText("本次 HTTP 200", { exact: true }).first().waitFor();
  await skipped.evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  await shot(mobile ? "mobile-exhausted" : "exhausted");
  await page.goto(address + "/usage?usage_id=" + reused);
  await page.getByText("Liftgate · 沿用审核", { exact: true }).first().waitFor();
  const original = page.getByRole("button", { name: "查看原审核 Usage" }).first();
  const carried = page.getByLabel("Liftgate 内容审核", { exact: true });
  await carried.getByText("工具回传优先", { exact: true }).waitFor();
  await carried.getByRole("button", { name: "查看工具发起记录" }).waitFor();
  await carried.getByText("2 次 · 未命中", { exact: true }).waitFor();
  await carried.getByText("0 次", { exact: true }).waitFor();
  await carried.getByText("gpt-5.6-sol", { exact: true }).waitFor();
  assert.equal(await carried.evaluate(el => [el, ...el.querySelectorAll("dl, dd, button")].every(e => e.scrollWidth <= e.clientWidth + 2)), true);
  await original.evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  await shot(mobile ? "mobile-reused" : "reused");
  const live = page.getByLabel("Liftgate 会话恢复", { exact: true });
  await live.getByText("P0 · 原会话续接", { exact: true }).waitFor();
  await live.getByText("沿用原会话，少传 1 张旧图", { exact: true }).waitFor();
  await live.getByText("共享回复 · 只计一次", { exact: true }).waitFor();
  await live.getByText("共享回复缓存命中率", { exact: true }).waitFor();
  await live.getByText("82.5%", { exact: true }).waitFor();
  await live.getByText("7 / 125", { exact: true }).waitFor();
  await page.getByText("共享回复 · 不重复计费", { exact: true }).first().waitFor();
  await live.evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  assert.equal(await live.evaluate(el => [el, ...el.querySelectorAll("dl, dd")].every(e => e.scrollWidth <= e.clientWidth + 2)), true);
  await shot(mobile ? "mobile-pruned" : "pruned");
  await original.click();
  await page.waitForURL(url => url.searchParams.get("usage_id") === sol);
  const terminal = page.getByLabel("Sol 末级回退", { exact: true });
  await terminal.getByText(/gpt-5.6-sol · 前序 HTTP 402/).waitFor();
  await terminal.getByText("池内可用 43 / 50 · 本 Key 可选 41").waitFor();
  const inventory = terminal.getByLabel("模型目录来源");
  await inventory.getByText(/Valkey 恢复/).waitFor();
  await inventory.getByText("99 / 100", {exact:true}).waitFor();
  const initial = page.getByLabel("模型目录来源").filter({hasText: "本次选路目录"});
  await initial.getByText("15 / 16", {exact:true}).waitFor();
  assert.equal(await initial.evaluate(el => el.scrollWidth <= el.clientWidth + 2), true);
  assert.equal(await inventory.evaluate(el => el.scrollWidth <= el.clientWidth + 2), true);
  const change = page.getByLabel("同账号模型切换");
  await change.getByText(/指定模型已尝试.*本地 RPM 已满 10\/10.*HTTP 429/).waitFor();
  assert.equal(await change.count(), 1);
  await change.getByText("未发送", { exact:true }).waitFor();
  await change.getByText(/上游请求 #2/).waitFor();
  const balance = page.getByLabel("Grok 账号余额");
  await balance.getByText(/内部服务检查后跳过.*60 秒后可复查余额/).waitFor();
  for (const spot of [change, balance]) {
    assert.equal(await spot.evaluate(el => [el, ...el.querySelectorAll(".lg-rc-head, .lg-rc-hop, .lg-rc-note")]
      .every(item => item.scrollWidth <= item.clientWidth + 2)), true);
  }
  await balance.evaluate(el => el.scrollIntoView({block:"center",behavior:"instant"}));
  await shot(mobile ? "mobile-grok-balance" : "grok-balance");
  await page.getByText(/Valkey 恢复.*已恢复模型参数.*内存命中/).first().waitFor();
  await page.getByText(/Sol 输入预算 ·/).first().click();
  await page.getByText(/未将 Base64 作为正文/).first().waitFor();
  await page.getByText(/省略 3 块 · 仅处理已配对/).first().waitFor();
  await page.getByText("省略已完成工具轮的历史思考块", {exact:true}).first().waitFor();
  await page.getByText("旧工具轮思考块", {exact:true}).first().evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  await shot(mobile ? "mobile-budget" : "budget");
  await initial.evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  await shot(mobile ? "mobile-directory" : "directory");
  await terminal.evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  await shot(mobile ? "mobile-sol" : "sol");
  await page.goto(address + "/usage?usage_id=" + ping);
  await page.getByText("本地探活 · 零上游", { exact: true }).first().waitFor();
  await page.getByText("ping → pong", { exact: true }).waitFor();
  await page.getByText("本地 SSE", { exact: true }).waitFor();
  assert.equal(await page.getByText("实际协议", { exact: true }).count(), 0);
  await shot(mobile ? "mobile-ping" : "ping");
  await page.goto(address + "/usage?usage_id=" + exact);
  await page.getByText("Reply with exactly: OK → OK", { exact: true }).waitFor();
  await page.getByText("本地 JSON", { exact: true }).waitFor();
  await shot(mobile ? "mobile-exact" : "exact");
  await page.goto(address + "/usage?usage_id=" + usage);
  await page.getByText("Liftgate · 规则通过", { exact: true }).first().waitFor();
  await page.getByText(/规则扫描 6 ms · 模型复核 0 次/).first().waitFor();
  assert.equal(await page.getByText("查看内容审核 Usage", { exact: true }).count(), 0);
  const section = page.getByLabel("Liftgate 会话恢复", { exact: true });
  await section.getByText("P2 · 历史导入", { exact: true }).waitFor();
  await section.getByText(/MiB · 已回收/).waitFor();
  await section.getByText("Grok · grok-4.7", { exact: true }).waitFor();
  await section.getByText("1,187,733 B / 1,048,576 B", { exact: true }).waitFor();
  await section.getByText(/数量和体积超限/).waitFor();
  await section.getByText("175 / 9", { exact: true }).waitFor();
  await section.getByText("14 / 0", { exact: true }).waitFor();
  await section.getByText("网关收到 · 4,200 ms", { exact: true }).waitFor();
  await section.getByText("187 ms / 7 ms", { exact: true }).waitFor();
  await section.getByText("匿名会话", { exact: true }).waitFor();
  await section.evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  assert.equal(fixture.count, before);
  await shot(mobile ? "mobile-recovery" : "recovery");
  await section.getByRole("button", { name: "查看恢复详情" }).click();
  await section.getByText("Liftgate 当前记录", { exact: true }).waitFor();
  await section.getByText("文件回收时间", { exact: true }).waitFor();
  await section.getByText("公开摘要 · 4,190 ms", { exact: true }).waitFor();
  await section.getByText("MessageDisplay · 5,030 ms", { exact: true }).waitFor();
  assert.equal(fixture.count, before + 1);
  assert.equal(await section.getByText("never-print-this").count(), 0);
  assert.equal(await section.evaluate(el => [el, ...el.querySelectorAll("dl, .lg-rc-media, .lg-rc-actions")].every(e => e.scrollWidth <= e.clientWidth + 2)), true);
  await section.getByText("Liftgate 当前记录").evaluate(el => el.scrollIntoView({ block: "center", behavior: "instant" }));
  await shot(mobile ? "mobile-recovery-detail" : "recovery-detail");
  await section.getByRole("button", { name: "查看来源 Usage" }).click();
  await page.waitForURL(url => url.searchParams.get("usage_id") === source);
}
