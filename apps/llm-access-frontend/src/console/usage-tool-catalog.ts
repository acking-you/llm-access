import type { JsonObject } from "./model";

const actions = new Map([
  ["builtin", "内置映射"], ["mcp", "MCP 兼容映射"], ["deferred_placeholder", "移除延迟加载占位项"], ["panel", "移除界面开关"],
  ["duplicate_search", "移除重复发现入口"], ["hosted", "托管搜索"], ["client", "客户端自定义"],
  ["invalid", "校验失败"], ["uncompiled", "未确认转换"], ["historical", "历史名称"],
]);
const failures = new Map([
  ["reserved", "名称保留或不合规"], ["declarations", "无法核实声明"], ["pinned", "无法保持指定工具"],
  ["schema", "无法保持参数约束"], ["collision", "工具名或参数名冲突"], ["history", "调用历史不匹配"],
  ["parameter_collision", "参数名冲突"], ["target_collision", "工具名冲突"],
  ["budget", "目录过大"], ["ambiguous", "映射不唯一"], ["no_equivalent", "无等价工具"],
]);
const object = (x: unknown): JsonObject => x && typeof x === "object" && !Array.isArray(x) ? x as JsonObject : {};
const failure = (x: unknown) => typeof x === "string" ? failures.get(x) ?? "无法安全转换" : "";

function identifier(x: unknown) {
  if (typeof x !== "string" || !/^[a-z0-9_.:/-]{1,512}$/i.test(x) || x.startsWith("/") ||
    /\/\/|\.\.|^sf_emit_structured_output|^mcp__responses__|(?:^|__)(?:sk-|ghp_|github_pat_|bearer|eyj|xox[bp]-|akia|asia)/i.test(x) ||
    x.split(/[_.:/-]/).some(s => s.length >= 32 && /\d/.test(s))) return "";
  return x;
}

function row(position: number, raw: unknown, status: unknown, rawTarget: unknown) {
  const name = identifier(raw);
  const action = typeof status === "string" && actions.has(status) ? status : "uncompiled";
  const target = name && ["builtin", "mcp", "hosted", "client"].includes(action) ? identifier(rawTarget) : "";
  const reason = action === "invalid" ? failure(rawTarget) : "";
  const removed = action === "panel" || action === "duplicate_search" || action === "deferred_placeholder";
  const label = action === "mcp" && name
    ? (/^mcp__[^_].*__.+/.test(name) ? "客户端 MCP 声明" : "MCP 兼容映射")
    : actions.get(action);
  return { position, name, action, label, target, reason, removed,
    nonNative: removed || action === "mcp" || action === "client" };
}

// Called on details only. Never fetch an old body to reconstruct missing names.
// A prior name by itself cannot prove which adapter processed the request.
export function readToolCatalog(diagnostics: JsonObject, detail: JsonObject, allowHistorical: boolean) {
  const index = object(diagnostics.kiro_tool_catalog);
  const issues = object(object(object(diagnostics.harness).unknown_policy).kiro_checks).issues;
  const blockers = new Map<number, string>();
  if (Array.isArray(issues)) for (const item of issues.slice(0, 6)) {
    const issue = object(item);
    if (typeof issue.position === "number" && typeof issue.reason === "string") blockers.set(issue.position, issue.reason);
  }
  if (index.version === 1 && typeof index.total === "number" && Number.isSafeInteger(index.total) &&
    index.total > 0 && Array.isArray(index.entries) && index.entries.length <= Math.min(index.total, 1024)) {
    const rows = index.entries.map((item, i) => {
      const [source, status, target] = Array.isArray(item) ? item : [];
      return blockers.has(i+1) && status === "uncompiled" ? row(i+1,source,"invalid",blockers.get(i+1)) : row(i+1,source,status,target);
    });
    return { total: index.total, rows, historical: false, error: failure(object(index.failure).reason) };
  }
  if (!allowHistorical) return;
  let seen = "";
  for (const raw of [detail.client_request_body_json, detail.full_request_json]) {
    if (typeof raw !== "string" || !raw || raw === seen || raw.length > 2 * 1024 * 1024) continue;
    seen = raw;
    let request: JsonObject;
    try { request = object(JSON.parse(raw)); } catch { continue; }
    const body = request.type === "response.create" ? object(request.response) :
      request.type === "session.update" ? object(request.session) : request;
    if (!Array.isArray(body.tools) || body.tools.length === 0) continue;
    const rows = body.tools.slice(0,1024).map((raw,i) => {
      const tool = object(raw);
      return row(i+1, tool.name ?? object(tool.function).name, "historical", null);
    });
    return { total: body.tools.length, rows, historical: true, error: "" };
  }
}
export const catalogFilters = [
  ["all", "全部"], ["unmapped", "无内置映射"], ["mcp", "MCP"], ["removed", "已移除"],
  ["invalid", "校验失败"], ["uncompiled", "未确认"], ["builtin", "内置"],
] as const;
export function matchesTool(item: ReturnType<typeof row>, selection: string, query: string) {
  const matches = selection === "all" || (selection === "unmapped" ? item.nonNative : selection === "removed" ? item.removed : item.action === selection);
  const needle = query.trim().toLowerCase();
  return matches && (!needle || item.name.toLowerCase().includes(needle) || item.target.toLowerCase().includes(needle));
}
