import assert from "node:assert/strict";
import { test } from "node:test";
import { readFile } from "node:fs/promises";
import { harnessIds, harnessScope, originalSlot, pageToolMappings, readHarness, replacedSpan, unknownSources } from "../src/console/usage-harness.ts";

const signature = "0123456789abcdef01234567";

test("Claude 主池分别展示内置映射、客户端 MCP 和移除项，保持未知身份和旧版含义", () => {
  const gate = {source:"system",blocked:false,kiro_mapping:"custom",kiro_custom:19};
  const plan = {version:2,policy:"claude_builtin_mcp",declared:20,mapped:1,restored:2,hosted:0,
    mcp:18,mcp_restored:4,excluded:1,history_only:1,excluded_reasons:{panel:1},
    bindings:[{source:"Read",target:"read_file",arguments:[["file_path","path"]]}], secret:"private-data"};
  const get = (edit = {}) => readHarness({harness:{id:"unknown",signature,tool_count:20,
    unknown_policy:gate,kiro_tools:{...plan,...edit}}});
  const info=get();
  assert.equal(info.id,"unknown");
  assert.equal(info.compatible,true);
  assert.equal(info.decision.label,"工具目录已校验");
  assert.equal(info.native.restored,6);
  assert.equal(info.native.custom,undefined);
  assert.deepEqual(info.native.claude,{mcp:18,mcpRestored:4,hosted:0,excluded:1,historyOnly:1,panel:1,duplicate:0});
  const group=pageToolMappings([{info,eventId:"first"},{info,eventId:"second"}]).groups[0];
  assert.equal(group.mcp,36);
  assert.equal(group.excluded,2);
  assert.doesNotMatch(JSON.stringify(info),/private-data/);
  for(const edit of [{mcp:0},{excluded:0},{policy:"unknown"},{mcp_restored:-1},{custom:19},{history_only:1024},
    {excluded_reasons:{unknown:1}},{hosted:1,mcp:17}]) assert.equal(get(edit).native,undefined);
});

test("tool receipts render reviewed aliases and counts only, without guessing old records", () => {
  const plan = {version: 1, declared: 5, mapped: 1, restored: 2,
    bindings: [{source:"Write",target:"fs_write",arguments:[["file_path","path"],["content","text"]],history:4,restored:2}],
    skipped:{collision:1,no_equivalent:3,secret:1},failure:"argument_name"};
  const info = (kiro_tools, id = "claude-code") => readHarness({harness:{id,kiro_tools}}).native;
  assert.deepEqual(info(plan), {total:5,mapped:1,restored:2,
    bindings:[{source:"Write",target:"fs_write",fields:["file_path → path","content → text"],history:4,restored:2}],
    skipped:["没有等价工具 × 3","名称冲突 × 1"],failure:"参数名冲突"});
  assert.equal(info(undefined), undefined);
  assert.equal(info(plan,"unknown"), undefined);
  assert.equal(info({...plan,version:2}), undefined);
  assert.equal(info({...plan,mapped:2}), undefined);
  assert.equal(info({...plan,bindings:[{...plan.bindings[0],source:"secret"}]}), undefined);
  assert.equal(info({...plan,bindings:[{...plan.bindings[0],arguments:[["secret","path"]]}]}), undefined);
  assert.equal(info({...plan,failure:"secret"}).failure, "返回格式异常");
  assert.equal(info({...plan,mapped:0,bindings:[],skipped:{pinned:5}}).skipped[0], "客户端指定了工具 × 5");
  assert.deepEqual(info({...plan,skipped:{same_name:1,no_equivalent:3}}, "dsh").skipped,
    ["工具已同名，沿用原声明 × 1", "没有等价工具 × 3"]);
  const summary = pageToolMappings([
    {eventId:"legacy", info:readHarness({})},
    {eventId:"ok",info:readHarness({harness:{id:"claude-code",kiro_tools:{...plan,failure:null}}})},
    {eventId:"failed",info:readHarness({harness:{id:"claude-code",kiro_tools:{...plan,restored:0}}})},
  ]);
  assert.deepEqual(summary,{requests:2,restored:2,failures:1,
    groups:[{id:"claude-code",requests:2,mapped:2,total:10,restored:2,failures:1,example:"failed"}]});
});

test("shape evidence explains real attribution but never promotes a hint or malformed record", () => {
  const shape = {candidate: "pi", matched: 3, strong: 1, considered: 4, runner_up: 2};
  const harness = {reason:"tool_shape", id:"pi", tool_count:14, shape};
  const matched = readHarness({harness});
  assert.match(matched.reason, /参数结构/);
  assert.equal(matched.shape.confirmed, true);
  assert.equal(matched.shape.candidate, "Pi");
  const mixed = readHarness({harness: {...harness, id:"unknown", reason:"schema_conflict",
    conflicts:[{candidate:"pi",operation:"file_edit",missing:0},
      {candidate:"pi",operation:"execution",missing:1},{candidate:"pi",operation:"private",missing:2}],
    client:{source:"app_title",id:"claude-agent-sdk"}}});
  assert.equal(mixed.id, "unknown");
  assert.equal(mixed.shape.confirmed, false);
  assert.match(mixed.reason, /不匹配/);
  assert.match(mixed.reason, /文件编辑嵌套结构不匹配/);
  assert.match(mixed.reason, /命令执行缺少 1 个核心参数/);
  assert.doesNotMatch(mixed.reason, /private/);
  assert.equal(mixed.client.name,"Claude Agent SDK");
  for (const patch of [{candidate:"private"}, {matched:7}, {considered:99}, {strong:8}, {runner_up:3}, {runner_up:-1}]) {
    assert.equal(readHarness({harness:{...harness, shape:{...shape,...patch}}}).shape,undefined);
  }
  assert.equal(readHarness({harness:{...harness,id:"internal"}}).shape,undefined);
});

test("highlight only the complete replaced UTF-8 prefix", () => {
  const prefix = "工具🚀 task";
  const full = "  " + prefix + "\r\n# AGENTS.md\nkeep";
  assert.deepEqual(replacedSpan(full, Buffer.byteLength(prefix)), [2, 2 + prefix.length]);
  assert.equal(replacedSpan(full, 8), undefined);
  assert.equal(replacedSpan("x-anthropic-billing-header: marker\nbase", 4), undefined);
  assert.equal(replacedSpan("x".repeat(12_100), 12_030), undefined);
});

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

test("unknown harness decisions need explicit evidence and never guess from a 403", () => {
  const decision = policy => readHarness({ harness: { id:"unknown", unknown_policy: policy }, status_code: 403 }).decision;
  assert.equal(decision({source:"instructions",blocked:true}).blocked, true);
  assert.match(decision({source:"system",blocked:true}).detail,/未封禁会话/);
  assert.equal(decision({source:null,blocked:false}).label,"无系统指令");
  assert.equal(decision({source:"system",availability_probe:true,blocked:false}).label,"可用性探测");
  assert.equal(decision({source:"input.system",blocked:false}).label,"仅观察");
  assert.ok(!decision(undefined).blocked);
  assert.ok(!decision({source:"private",blocked:true}).detail.includes("private"));
  assert.equal(readHarness({harness:{id:"codex",unknown_policy:{source:"system",blocked:true}}}).decision,undefined);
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

test("rewrites show actual growth and distinguish SDK evidence from verified tools", () => {
  const replacement = { version: 1, model: "claude-opus-5-6[1m]", path: "/system/2/text", before: 20, after: 194 };
  const report = { id: "codex", client: { source: "codex_turn", host: "t3-code", id: "codex" },
    base_blocks: 1, bytes_before: 20, bytes_after: 194, rewrite: replacement };
  const info = readHarness({ harness: report, effective_model: "grok-4.7" });
  assert.deepEqual(info.rewrite, replacement);
  assert.equal(info.saved, 0);
  assert.equal(info.changed, true);
  assert.equal(info.base, 1);
  assert.equal(info.client.host, "T3 Code");
  const hint = { source: "user_agent", id: "claude-code", library: "urllib" };
  const unverified = readHarness({ harness: { ...report, id: "unknown", client: hint } });
  assert.equal(unverified.client.name, "Claude Code");
  assert.equal(unverified.client.library, "Python urllib");
  assert.equal(unverified.id, "unknown");
  assert.equal(unverified.rewrite, undefined);
  assert.equal(unverified.changed, false);
  assert.equal(readHarness({ harness: { id: "internal", client: hint } }).client, undefined);
  assert.equal(readHarness({ harness: { id: "unknown", client: { ...hint, id: "private-agent" } } }).client.name, "");
  for (const path of ["/api_key", "/messages/1/output", "/system/../auth", "__proto__", "/headers/authorization"]) {
    assert.equal(readHarness({ harness: { ...report, rewrite: { ...replacement, path } } }).rewrite, undefined);
    assert.equal(originalSlot({ full_request_json: '{"api_key":"private"}' }, path), undefined);
  }
});

test("only the recorded client system block can be opened without a second payload", () => {
  const body = JSON.stringify({system: [{text:"banner"}, {text:"old system"}, {text:"appendix"}]});
  assert.equal(originalSlot({ client_request_body_json: body }, "/system/1/text"), "old system");
  assert.equal(originalSlot({ upstream_request_body_json: body }, "/system/1/text"), undefined);
  assert.equal(originalSlot({ full_request_json: "{" }, "/instructions"), undefined);
  const message = JSON.stringify({type:"response.create",response:{input:[{role:"system",content:"original"}]}});
  assert.equal(originalSlot({ full_request_json: message }, "/input/0/content"), "original");
  for (const role of ["user", "developer", "assistant", "tool"]) {
    const wrong = { messages: [{ role, content: "never" }] };
    assert.equal(originalSlot({ full_request_json: JSON.stringify(wrong) }, "/messages/0/content"), undefined);
  }
  const parts = { messages: [{ role: "system", content: [
    {type: "tool_result", text: "never"}, {type: "input_text", text: "yes"},
  ]}] };
  assert.equal(originalSlot({full_request_json: JSON.stringify(parts)}, "/messages/0/content/0/text"), undefined);
  assert.equal(originalSlot({full_request_json: JSON.stringify(parts)}, "/messages/0/content/1/text"), "yes");
  assert.equal(originalSlot({ full_request_json: '{"system":"' + "x".repeat(2 * 1024 * 1024) + '"}' }, "/system"), undefined);
  assert.match(originalSlot({ full_request_json: JSON.stringify({ instructions: "x".repeat(13000) }) }, "/instructions"), /12,000/);
});

test("full admission stays unknown and is distinct from a real binding receipt", () => {
  const h = {id:"unknown", tool_count:1, signature, reason:"no_match",
    unknown_policy:{source:"system", blocked:false, kiro_mapping:"complete"}};
  const read = (patch={}) => readHarness({harness:{...h,...patch}});
  assert.equal(read().id, "unknown");
  assert.equal(read().decision.label, "工具映射放行");
  assert.equal(read().native, undefined);
  assert.equal(read().rewrite, undefined);
  const plan = {version:1,declared:1,mapped:1,restored:1,bindings:[
    {source:"read_file",target:"read_file",arguments:[],restored:1}]};
  const verified = read({kiro_tools:plan});
  assert.equal(verified.native.restored,1);
  assert.equal(pageToolMappings([{info:verified,eventId:"id"}]).groups[0].id,"unknown");
  for (const patch of [{tool_count:2},{tool_count:0},{signature:"unsafe"},{unknown_policy:{...h.unknown_policy,blocked:true}},
    {unknown_policy:{...h.unknown_policy,availability_probe:true}},{unknown_policy:{blocked:false,kiro_mapping:"complete"}}]) {
    assert.equal(read({kiro_tools:plan,...patch}).native,undefined);
  }
  const blocked=reason=>read({unknown_policy:{source:"instructions",blocked:true,kiro_mapping:reason}}).decision;
  assert.match(blocked("collision").detail,/名称冲突/);
  const location = (position, category) => read({unknown_policy: {
    source:"system",blocked:true,kiro_mapping:"no_equivalent",kiro_blocker:{position,category},
  }}).decision.detail;
  assert.match(location(1, "web_search"), /第 1 个工具（网络搜索）.*没有等价工具/);
  assert.doesNotMatch(location(2, "other"), /第 2 个/);
  assert.doesNotMatch(location(1, "private-client"), /private-client|第 1 个/);
  assert.doesNotMatch(blocked("private-tool").detail,/private/);
  assert.equal(read({kiro_tools:{...plan,bindings:[{source:"private",target:"private",arguments:[]}]}}).native,undefined);
});

test("blocked catalogs report safe coverage and independent declaration issues", () => {
  const checks = { checked:6, compatible:4, issues:[
    {position:1,category:"other",reason:"no_equivalent",shape:"query"},
    {position:5,category:"read",reason:"parameter_collision",shape:"multiple_paths"},
  ]};
  const read = (receipt, overrides = {}) => readHarness({harness:{
    id:"unknown",signature,tool_count:6,unknown_policy:{blocked:true,source:"system",
      kiro_mapping:"no_equivalent",kiro_blocker:{position:1,category:"other"},
      kiro_checks:receipt,...overrides}
  }}).checks;
  const view=read(checks);
  assert.deepEqual(view.issues[1],{position:5,category:"读取",shape:"多个路径字段",reason:"参数映射冲突",contract:undefined});
  const contract={signature,fields:3,required:1,required_paths:0};
  const viewWith=patch=>read({...checks,issues:[checks.issues[0],
    {...checks.issues[1],contract:{...contract,...patch}}]}).issues[1].contract;
  assert.deepEqual(viewWith({}),{signature,fields:3,required:1,paths:0});
  for (const patch of [{signature:"private"},{fields:65},{required:4},{required_paths:2},{fields:1}]) {
    assert.equal(viewWith(patch),undefined);
  }
  assert.equal(view.failed,2);
  const clue=(patch={})=>readHarness({harness:{id:"unknown",tool_count:4,
    signature,catalog_hint:"openclaw_sessions",...patch}});
  assert.equal(clue().sessionSuite,true);
  assert.equal(clue().id,"unknown");
  for (const patch of [{tool_count:3},{id:"codex"},{signature:null},{catalog_hint:"private"}]) {
    assert.equal(clue(patch).sessionSuite,false);
  }
  for(const patch of [{checked:7},{compatible:-1},{compatible:6},{issues:[]},{issues:[checks.issues[0],checks.issues[0]]},
    ...["shape","category","reason","position"].map(k=>({issues:[checks.issues[0],{...checks.issues[1],[k]:"private"}]}))]) {
    assert.equal(read({...checks,...patch}),undefined);
  }
  assert.equal(read(checks,{blocked:false}),undefined);
  assert.equal(read(undefined),undefined);
  const group = {signature, request_count:34, example_event_id:"usage:42", tool_count:6, last_seen_ms:1650000000000,
    blocked_count:31, no_equivalent_count:25,collision_count:3,schema_count:1};
  const count = (g) => unknownSources({unknown_harnesses:[g]})[0].denials;
  assert.deepEqual(count(group),{blocked:31,missing:25,collision:3,schema:1,other:2});
  for(const patch of [{blocked_count:36},{collision_count:20},{schema_count:-1}]) {
    assert.equal(count({...group,...patch}),undefined);
  }
  const mapped=readHarness({harness:{id:"unknown",signature,tool_count:1,
    unknown_policy:{blocked:false,source:"system",kiro_mapping:"complete"},
    kiro_tools:{version:1,declared:1,mapped:1,restored:1,bindings:[
      {source:"readFile",target:"read_file",arguments:[["filePath","path"]],history:0,restored:1}
    ]}}});
  assert.equal(mapped.native.bindings[0].source,"readFile");
});

test("full custom contracts admit unknown callers without inferring identity or exposing tool arguments", () => {
  const policy = { source:"instructions", blocked:false, kiro_mapping:"custom", kiro_custom:18 };
  const plan = { version:1, declared:20, mapped:2, restored:1, custom:18, custom_restored:3,
    bindings:[{source:"readFile",target:"read_file",arguments:[]},{source:"writeFile",target:"fs_write",arguments:[]}],
    private_name:"not-displayable" };
  const harness = {id:"unknown",signature,tool_count:20,unknown_policy:policy,kiro_tools:plan,base_blocks:1,
    bytes_before:711, bytes_after:118, rewrite:{version:2,path:"/instructions",model:"requested",before:711,after:118}};
  const info = readHarness({harness});
  assert.equal(info.id,"unknown");
  assert.equal(info.compatible,true);
  assert.equal(info.mark,"");
  assert.equal(info.decision.label,"自定义工具放行");
  assert.equal(info.rewrite.model,"requested");
  assert.equal(info.native.custom,18);
  assert.equal(info.native.restored,4);
  assert.equal(info.native.customRestored,3);
  assert.equal(info.native.clientSearch,false);
  assert.equal(readHarness({harness:{...harness,kiro_tools:{...plan,client_web_search:true}}}).native.clientSearch,true);
  assert.equal(pageToolMappings([{info,eventId:"event"}]).groups[0].custom,18);
  assert.doesNotMatch(JSON.stringify(info), /not-displayable/);
  for (const edit of [{blocked:true},{kiro_custom:0},{kiro_custom:21},{kiro_custom:1},{kiro_custom:"18"},
    {source:"user"},{kiro_mapping:"complete"},{availability_probe:true}]) {
    const invalid=readHarness({harness:{...harness,unknown_policy:{...policy,...edit}}});
    assert.equal(invalid.compatible,false);
    assert.equal(invalid.native,undefined);
    assert.equal(invalid.rewrite,undefined);
  }
  for(const edit of [{custom:19},{declared:19},{custom_restored:-1},{custom:"18"},{mapped:-1}]) {
    assert.equal(readHarness({harness:{...harness,kiro_tools:{...plan,...edit}}}).native,undefined);
  }
});
