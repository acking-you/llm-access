import type { JsonObject } from "./model";

export const harnesses = {
  "claude-code": { label: "Claude Code", mark: "claude" },
  codex: { label: "Codex", mark: "codex" },
  opencode: { label: "OpenCode", mark: "opencode" },
  omp: { label: "Oh My Pi", mark: "omp" },
  pi: { label: "Pi", mark: "pi" },
  dsh: { label: "DeepSeek Harness", mark: "dsh" },
  unknown: { label: "未识别", mark: "" },
  no_tools: { label: "无工具", mark: "" },
  internal: { label: "内部调用", mark: "" },
  unavailable: { label: "未检查", mark: "" },
  legacy: { label: "未记录客户端", mark: "" },
} as const;

export type HarnessId = keyof typeof harnesses;

export type HarnessScope = {
  harness: HarnessId | "";
  signature: string;
};

export const harnessIds = Object.keys(harnesses) as HarnessId[];

function isId(value: unknown): value is HarnessId {
  return typeof value === "string" && Object.hasOwn(harnesses, value);
}

function digest(value: unknown): string {
  return typeof value === "string" && /^[0-9a-f]{24}$/.test(value) ? value : "";
}

function count(value: unknown): number {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0 ? value : 0;
}

export function harnessScope(id: unknown, signature?: unknown): HarnessScope {
  return { harness: isId(id) ? id : "", signature: id === "unknown" ? digest(signature) : "" };
}

function record(value: unknown): JsonObject {
  return value && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : {};
}

const reasons = new Map<string, string>([
  ["mixed_signatures", "工具声明同时匹配多个客户端"],
  ["schema_conflict", "工具名与声明的参数不匹配"],
  ["duplicate_name", "工具名重复，无法可靠判断"],
  ["catalog_limit", "工具目录超出识别预算"],
  ["invalid_catalog", "工具目录缺少有效声明"],
  ["no_match", "工具组合尚未匹配已知客户端"],
]);

const productLabels: Record<string, string> = {
  "claude-agent-sdk": "Claude Agent SDK", "trae-code": "Trae Code", zcode: "ZCode",
  "grok-build": "Grok Build", chatbox: "Chatbox",
  "claude-desktop": "Claude Desktop", cursor: "Cursor", cline: "Cline", "roo-code": "Roo Code",
  "kilo-code": "Kilo Code", copilot: "GitHub Copilot", "gemini-cli": "Gemini CLI",
  "cherry-studio": "Cherry Studio", hermes: "Hermes Agent", openclaw: "OpenClaw",
  zed: "Zed", goose: "Goose", "kimi-code": "Kimi Code", "qwen-code": "Qwen Code",
  droid: "Factory Droid", "t3-code": "T3 Code", orca: "Orca", lobehub: "LobeHub",
  kettu: "Kettu", magpie: "Magpie",
};
const libraries: Record<string, string> = {
  openai: "OpenAI SDK", anthropic: "Anthropic SDK", genai: "Google Gen AI SDK",
  "ai-sdk": "AI SDK", urllib: "Python urllib", httpx: "HTTPX", requests: "Requests",
  python: "Python", go: "Go HTTP", cli: "命令行 HTTP", js: "JavaScript HTTP",
  browser: "浏览器", reqwest: "Reqwest", okhttp: "OkHttp",
};
const attributionLabels: Record<string, string> = {
  user_agent: "User-Agent", app_title: "应用标题", codex_turn: "宿主与轮次头",
  library: "通用请求库", conflict: "声明冲突",
};

function labelFor(labels: Record<string, string>, key: unknown): string {
  return typeof key === "string" && Object.hasOwn(labels, key) ? labels[key] : "";
}
function product(id: unknown) {
  return isId(id) && harnesses[id].mark ? harnesses[id].label : labelFor(productLabels, id);
}

// Evidence is an explanation, never a source of identity. Ignore impossible
// combinations from older or unrecognized versions of the receipt.
function shapeEvidence(raw: JsonObject, id: HarnessId) {
  if (id !== "unknown" && !harnesses[id].mark) return;
  const { candidate, matched, strong, considered, runner_up: next } = record(raw.shape);
  if (!isId(candidate) || !harnesses[candidate].mark ||
      typeof matched !== "number" || typeof strong !== "number" ||
      typeof considered !== "number" || typeof next !== "number" ||
      ![matched, strong, considered, next].every(n => Number.isSafeInteger(n) && n >= 0) ||
      matched < 2 || matched > considered || considered > 1024 || considered > count(raw.tool_count) ||
      strong > matched || next >= matched) return;
  const confirmed = raw.reason === "tool_shape" && candidate === id &&
    matched >= 3 && (2 * matched >= considered || strong >= 4);
  return { candidate: harnesses[candidate].label, matched, strong, considered, next, confirmed };
}

const conflictOperations = new Map<string, string>([
  ["file_read", "文件读取"], ["file_write", "文件写入"], ["file_edit", "文件编辑"],
  ["execution", "命令执行"], ["process", "进程交互"], ["image", "图片读取"],
  ["local_search", "文件检索"], ["network", "网络检索"], ["question", "用户问答"],
  ["capabilities", "技能及工具检索"], ["delegation", "任务委派"], ["planning", "任务规划"],
]);

function schemaConflict(raw: JsonObject) {
  if (raw.id !== "unknown" || raw.reason !== "schema_conflict" || !Array.isArray(raw.conflicts)) return "";
  const parts = raw.conflicts.slice(0, 4).flatMap(item => {
    const { candidate, operation, missing } = record(item);
    const label = typeof operation === "string" && conflictOperations.get(operation);
    if (!label || !isId(candidate) || !harnesses[candidate].mark ||
        typeof missing !== "number" || !Number.isSafeInteger(missing) || missing < 0 || missing > 16) return [];
    return [`${harnesses[candidate].label} · ${label}${missing ? `缺少 ${missing} 个核心参数` : "嵌套结构不匹配"}`];
  });
  return parts.length ? `（按候选模板检查，${parts.join("、")}）` : "";
}

function readClient(value: unknown) {
  const hint = record(value);
  const source = labelFor(attributionLabels, hint.source);
  if (!source) return;
  const library = labelFor(libraries, hint.library);
  const name = hint.source === "library" || hint.source === "conflict" ? "" : product(hint.id);
  const mark = name && isId(hint.id) ? harnesses[hint.id].mark : "";
  const host = hint.source === "codex_turn" ? product(hint.host) : "";
  if (name || library || hint.source === "conflict") return { name, source, mark, host, library };
}

const keepReasons: Record<string, string> = {
  budget: "首块超出处理上限，保留原文",
  no_system: "没有可替换的首个系统块",
  no_model: "缺少可安全使用的原始模型名",
  preserved: "首块已是短模板或仅含受保护内容",
};
const slotPath = /^\/(?:system|instructions|(?:input|messages)\/\d{1,9}\/content)(?:\/\d{1,9}\/text)?$/;

function receipt(value: unknown) {
  const change = record(value);
  const version = count(change.version);
  const before = count(change.before);
  const after = count(change.after);
  if (!version || !before || !after || typeof change.path !== "string" ||
    !slotPath.test(change.path) ||
    typeof change.model !== "string" || !/^[a-zA-Z0-9_.:/@+~\[\]-]{1,192}$/.test(change.model)) return;
  return {version, before, after, model: change.model, path: change.path};
}

// Called on explicit expand only. Never fetch a body to fill the comparison.
// Work only on client copies already authorized by the detail endpoint.
export function originalSlot(detail: JsonObject, path: string): string | undefined {
  if (!slotPath.test(path)) return;
  let checked: string | undefined;
  for (const raw of [detail.client_request_body_json, detail.full_request_json]) {
    if (typeof raw !== "string" || !raw || raw.length > 2 * 1024 * 1024 || raw === checked) continue;
    checked = raw;
    let request: JsonObject;
    try { request = record(JSON.parse(raw)); } catch { continue; }
    const body = request.type === "response.create" ? record(request.response) :
      request.type === "session.update" ? record(request.session) : request;
    const [field, index, , part] = path.slice(1).split("/");
    let item = body[field];
    let block = index;
    if (field === "messages" || field === "input") {
      if (!Array.isArray(item)) continue;
      const message = record(item[Number(index)]);
      if (message.role !== "system" || (message.type !== undefined && message.type !== "message")) continue;
      item = message.content;
      block = part;
    }
    if (block !== undefined) {
      if (!Array.isArray(item)) continue;
      const entry = record(item[Number(block)]);
      if (entry.type !== undefined && entry.type !== "text" && entry.type !== "input_text") continue;
      item = entry.text;
    }
    if (typeof item === "string") {
      if (item.length <= 12_000) return item;
      const end = /[\uD800-\uDBFF]/.test(item[11_999]) ? 11_999 : 12_000;
      return item.slice(0, end) + "\n…（仅预览前 12,000 字符）";
    }
  }
}

// UTF-8 lengths come from the ingress receipt. Never guess a boundary in
// truncated content or when the original slot also contained billing lines.
export function replacedSpan(original: string, bytes: number): [number, number] | undefined {
  if (!count(bytes) || original.includes("x-anthropic-billing-header:")) return;
  const start = original.length - original.trimStart().length;
  let end = start;
  for (const char of original.slice(start, 12_000)) {
    const point = char.codePointAt(0) ?? 0;
    bytes -= point < 0x80 ? 1 : point < 0x800 ? 2 : point < 0x10000 ? 3 : 4;
    if (bytes < 0) return;
    end += char.length;
    if (!bytes) return [start, end];
  }
}

// Attribution belongs to the request owner. Never infer it from prompts,
// model names, provider type, or the last hop in a fallback chain.
const locations = new Set(["system", "instructions", "messages.system", "input.system"]);
function admittedByTools(raw: JsonObject) {
  const gate = record(raw.unknown_policy);
  const tools = count(raw.tool_count);
  const custom = count(gate.kiro_custom);
  const verified = gate.kiro_mapping === "complete" ? gate.kiro_custom == null || gate.kiro_custom === 0
    : gate.kiro_mapping === "custom" && custom > 0 && custom <= tools;
  return raw.id === "unknown" && verified && gate.blocked === false &&
    typeof gate.source === "string" && locations.has(gate.source) && gate.availability_probe !== true &&
    !!digest(raw.signature) && tools > 0 && tools <= 1024 && tools - custom <= nativeTargets.size;
}

const blockerCategories = {
  read: "读取", write: "写入", edit: "编辑", shell: "命令执行", file_search: "文件检索",
  web_search: "网络搜索", web_fetch: "网页读取", agent: "代理任务", discovery: "工具发现",
  interaction: "交互确认", tasks: "任务管理", structured: "结构化输出", mcp: "MCP 扩展", other: "其他工具",
  session: "会话管理", memory: "记忆管理", process: "进程控制", runtime: "代码执行",
  computer: "界面操作", search: "搜索",
};

function unknownDecision(raw: JsonObject) {
  const gate = record(raw.unknown_policy);
  const field = typeof gate.source === "string" && locations.has(gate.source) ? gate.source : "";
  if (field && gate.blocked === true) {
    const why = labelFor(mappingFailures, gate.kiro_mapping);
    const blocker = record(gate.kiro_blocker);
    const position = count(blocker.position);
    const category = labelFor(blockerCategories, blocker.category);
    const location = category && position > 0 && position <= Math.min(1024, count(raw.tool_count))
      ? `第 ${position} 个工具（${category}）` : "工具";
    const message = why ? `${location}映射未通过（${why}）。` : "";
    return { blocked: true, label: "已拦截", detail: `检测到 ${field} 系统指令。${message}未调用上游，未封禁会话。` };
  }
  if (gate.blocked === false) {
    if (admittedByTools(raw)) {
      const n = count(raw.tool_count);
      const custom = count(gate.kiro_custom);
      if (custom) return { blocked: false, label: "自定义工具放行",
        detail: `整份目录已校验，内置映射 ${n - custom} 个，自定义工具 ${custom} 个。客户端身份仍未识别，继续执行常规审核和路由。` };
      return { blocked: false, label: "工具映射放行", detail: `${n} / ${n} 个工具均可与 Kiro 双向转换，继续执行常规审核和路由。` };
    }
    if (field && gate.availability_probe === true) {
      return { blocked: false, label: "可用性探测", detail: "符合短探测格式，继续执行常规审核和路由。" };
    }
    if (gate.source === null) return { blocked: false, label: "无系统指令", detail: "未发现系统指令，继续执行常规审核和路由。" };
    if (field) return { blocked: false, label: "仅观察", detail: `检测到 ${field} 系统指令，本次未启用未知客户端拦截。` };
  }
  return { blocked: false, label: "未改写", detail: "本条日志没有记录客户端拦截判定。" };
}

// Receipts are aggregate metadata. Do not echo arbitrary names, arguments or
// failure messages from the journal, including records from newer servers.
const nativeTargets = new Map([
  ["read_file", ["Read", "read", "readFile"]],
  ["fs_write", ["Write", "write", "write_file", "writeFile", "fsWrite"]],
  ["str_replace", ["Edit", "edit", "strReplace"]],
  ["run_command", ["Bash", "bash", "shell", "exec_command", "runCommand", "shell_command"]],
  ["file_search", ["Glob", "glob", "fileSearch"]],
  ["grep_search", ["Grep", "grep", "grepSearch"]],
  ["list_directory", ["list", "ls", "list_dir", "listDirectory"]],
  ["web_fetch", ["WebFetch", "webfetch", "webFetch"]],
]);
const parameterPairs = new Set([
  "file_path:path", "filePath:path", "content:text", "old_string:oldStr", "new_string:newStr",
  "oldString:oldStr", "newString:newStr", "oldText:oldStr", "newText:newStr", "replaceAll:replace_all",
  "cmd:command", "workdir:cwd", "run_in_background:start_in_background", "background:start_in_background",
  "pattern:query", "glob:includePattern", "include:includePattern",
]);
const nativeSkips: Record<string, string> = {
  same_name: "工具已同名，沿用原声明",
  no_equivalent: "没有等价工具", collision: "名称冲突", schema: "参数结构不兼容",
  history: "历史调用不兼容", pinned: "客户端指定了工具", budget: "超出映射上限",
};
const mappingFailures = {
  reserved: "工具名无效或已保留", instructions: "无法安全定位首个系统块",
  ...nativeSkips, declarations: "缺少可核验的直接工具声明", ambiguous: "存在多种参数映射",
};
const issueReasons = {
  ...mappingFailures, target_collision: "目标工具重名", parameter_collision: "参数映射冲突",
};
const shapes = {
  multiple_paths: "多个路径字段", path: "路径", path_content: "路径与内容", url: "网址",
  session: "会话标识", command: "命令", code: "代码", edit: "编辑内容", query: "检索条件",
  tool: "工具选择", task: "任务", text: "文本输入", action: "操作类型", empty: "无参数",
  other: "其他结构", unavailable: "未提供结构",
};
function natural(value: unknown, limit: number) {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 && value <= limit;
}
function failedContract(value: unknown, multiple: boolean) {
  const entry = record(value);
  const signature = digest(entry.signature);
  if (!signature || !natural(entry.fields, 64) || !natural(entry.required, count(entry.fields))) return;
  const fields = count(entry.fields);
  const required = count(entry.required);
  if (multiple && (fields < 2 || !natural(entry.required_paths, Math.min(3, required)))) return;
  if (!multiple && entry.required_paths !== undefined) return;
  const paths = multiple ? count(entry.required_paths) : undefined;
  return { signature, fields, required, paths };
}

function declarationChecks(raw: JsonObject) {
  const gate = record(raw.unknown_policy);
  if (raw.id !== "unknown" || gate.blocked !== true || !labelFor(mappingFailures, gate.kiro_mapping)) return;
  const checks = record(gate.kiro_checks);
  const total = count(raw.tool_count);
  const checked = count(checks.checked);
  if (!total || total > 1024 || !checked || checked > Math.min(32, total) ||
    !natural(checks.compatible, checked - 1) || !Array.isArray(checks.issues)) return;
  const compatible = count(checks.compatible);
  const failed = checked - compatible;
  if (checks.issues.length !== Math.min(6, failed)) return;
  const issues = [];
  let previous = 0;
  for (const item of checks.issues) {
    const x = record(item);
    const position = count(x.position);
    const reason = labelFor(issueReasons, x.reason);
    const category = labelFor(blockerCategories, x.category);
    const shape = labelFor(shapes, x.shape);
    if (!reason || !category || !shape || position <= previous || position > checked) return;
    if (!previous) {
      const first = record(gate.kiro_blocker);
      const reasonCode = x.reason === "target_collision" || x.reason === "parameter_collision" ? "collision" : x.reason;
      if (first.position !== position || first.category !== x.category || gate.kiro_mapping !== reasonCode) return;
    }
    const contract = failedContract(x.contract, x.shape === "multiple_paths");
    issues.push({ position, reason, category, shape, contract });
    previous = position;
  }
  return { checked, total, compatible, failed, issues };
}
const nativeErrors: Record<string, string> = {
  argument_name: "参数名冲突", argument_json: "参数 JSON 不完整或有重复字段",
  argument_shape: "参数与客户端声明不符", invalid_sequence: "调用顺序或 ID 冲突",
  undeclared: "模型返回了未声明的工具", incomplete: "工具调用未完整返回", budget: "调用超出处理上限",
};
function nativeReceipt(value: unknown, expectedCustom: number) {
  const raw = record(value);
  const total = count(raw.declared);
  const mapped = count(raw.mapped);
  const strict = raw.version === 2 && raw.policy === "claude_builtin_mcp";
  const mcp = count(raw.mcp);
  const mcpRestored = count(raw.mcp_restored);
  const excluded = count(raw.excluded);
  const hosted = count(raw.hosted);
  const historyOnly = count(raw.history_only);
  const reasons = record(raw.excluded_reasons);
  const panel = count(reasons.panel);
  const duplicate = count(reasons.duplicate_search);
  const placeholder = count(reasons.deferred_placeholder);
  const custom = count(raw.custom);
  const customRestored = count(raw.custom_restored);
  if (strict) {
    if (!natural(raw.declared, 1024) || !natural(raw.mcp, total) || !natural(raw.excluded, total) ||
      !natural(raw.hosted, 1) || !natural(raw.history_only, 1024 - total) || !natural(raw.mcp_restored, 1_000_000) ||
      !natural(raw.restored, 1_000_000) || raw.custom != null || raw.custom_restored != null ||
      total !== mapped + mcp + excluded + hosted || excluded !== panel + duplicate + placeholder ||
      (!mcp && mcpRestored) || (!total && !historyOnly)) return;
  } else if (raw.version !== 1 || !total || custom !== expectedCustom || (raw.custom != null && raw.custom !== custom) ||
      (raw.custom_restored != null && raw.custom_restored !== customRestored) ||
      (custom ? custom + mapped !== total : customRestored > 0)) return;
  if (!natural(raw.mapped, nativeTargets.size) || mapped > total ||
      !Array.isArray(raw.bindings) || raw.bindings.length !== mapped) return;
  const seen = new Set<string>();
  const bindings = [];
  for (const item of raw.bindings) {
    const { source, target, arguments: args, history, restored } = record(item);
    if (typeof source !== "string" || typeof target !== "string" ||
        !nativeTargets.has(target) || seen.has(target) || !Array.isArray(args) || args.length > 8 ||
        (source === target ? args.length !== 0 : !nativeTargets.get(target)?.includes(source))) return;
    const fields: string[] = [];
    for (const pair of args) {
      if (!Array.isArray(pair) || pair.length !== 2 ||
          typeof pair[0] !== "string" || typeof pair[1] !== "string" ||
          !parameterPairs.has(pair[0] + ":" + pair[1])) return;
      fields.push(pair[0] + " → " + pair[1]);
    }
    seen.add(target);
    bindings.push({ source, target, fields, history: count(history), restored: count(restored) });
  }
  const skippedCounts = record(raw.skipped);
  const skipped = Object.entries(nativeSkips).flatMap(([key, title]) => {
    const amount = count(skippedCounts[key]);
    return amount ? [title + " × " + amount] : [];
  });
  const failure = raw.failure == null ? "" : labelFor(nativeErrors, raw.failure) || "返回格式异常";
  return { total, mapped, bindings, skipped, restored: count(raw.restored) + customRestored + (strict ? mcpRestored : 0), failure,
    ...(strict ? { claude: { mcp, mcpRestored, hosted, excluded, historyOnly, panel, duplicate, placeholder } } : {}),
    ...(custom ? { custom, customRestored, clientSearch: raw.client_web_search === true } : {}) };
}

export function readHarness(diagnostics: JsonObject) {
  const raw = record(diagnostics.harness);
  const id: HarnessId = isId(raw.id) ? raw.id : raw.id != null ? "unknown" : "legacy";
  const { mark, label } = harnesses[id];
  const shape = shapeEvidence(raw, id);
  const reason = id === "unknown" ? (reasons.get(typeof raw.reason === "string" ? raw.reason : "") ?? "客户端签名未识别") + schemaConflict(raw)
    : id === "no_tools" ? "请求未声明工具，无法判断客户端"
    : id === "internal" ? "网关内部调用，不参与客户端识别"
    : id === "legacy" ? "这条日志没有保存客户端识别结果，未计入未知来源"
    : id === "unavailable" ? "未读取到可检查的请求体"
    : shape?.confirmed ? "已通过工具名称和参数结构识别" : "已匹配工具签名";
  const compatible = admittedByTools(raw);
  const custom = compatible ? count(record(raw.unknown_policy).kiro_custom) : 0;
  const template = mark || custom;
  const before = template ? count(raw.bytes_before) : 0;
  const after = template ? count(raw.bytes_after) : 0;
  const identities = mark ? count(raw.identity_blocks) : 0;
  const changed = before > 0 && (after > 0 || identities > 0);
  const saved = changed ? Math.max(0, before - after) : 0;
  const rewrite = template && changed && raw.base_blocks === 1 ? receipt(raw.rewrite) : undefined;
  const client = id === "internal" || id === "legacy" ? undefined : readClient(raw.client);
  const retained = template && !rewrite ? labelFor(keepReasons, raw.retained) : "";
  const policy = record(raw.unknown_policy);
  const verifiedPolicy = record(raw.kiro_tools).version === 2 && (id === "no_tools" ||
    (id === "unknown" && policy.blocked !== true && !policy.source));
  const receiptPlan = mark || compatible || verifiedPolicy ? nativeReceipt(raw.kiro_tools, custom) : undefined;
  const native = compatible && (receiptPlan?.mapped !== count(raw.tool_count) - custom || receiptPlan?.total !== raw.tool_count
    || (receiptPlan?.claude && receiptPlan.claude.mcp + receiptPlan.claude.excluded !== custom))
    ? undefined : receiptPlan;
  return {
    id, label, mark, reason, before, after, saved, changed, client, rewrite, retained, shape, identities,
    decision: compatible && native?.claude
      ? { blocked: false, label: "工具目录已校验", detail: "客户端身份仍未识别。Claude 主池逐项转换工具，保留客户端的执行授权。" }
      : raw.id === "unknown" ? unknownDecision(raw) : undefined,
    checks: declarationChecks(raw),
    sessionSuite: raw.id === "unknown" && raw.catalog_hint === "openclaw_sessions" &&
      count(raw.tool_count) >= 4 && !!digest(raw.signature),
    native, compatible,
    signature: digest(raw.signature),
    tools: count(raw.tool_count),
    base: changed ? count(raw.base_blocks) : 0,
    developer: changed ? count(raw.developer_blocks) : 0,
    skills: changed ? count(raw.skill_blocks) : 0,
  };
}

export type HarnessInfo = ReturnType<typeof readHarness>;

/** A page summary uses already decoded receipts. It never requests payloads. */
export function pageToolMappings(rows: ReadonlyArray<{ info: HarnessInfo; eventId: string }>) {
  const groups = new Map<HarnessId, {
    id: HarnessId; requests: number; mapped: number; total: number; restored: number;
    failures: number; example: string; custom?: number; mcp?: number; excluded?: number; hosted?: number;
  }>();
  let requests = 0;
  let restored = 0;
  let failures = 0;
  for (const {info: {native, id}, eventId} of rows) {
    if (!native) continue;
    const group = groups.get(id) ?? {id, requests: 0, mapped: 0, total: 0, restored: 0, failures: 0, example: ""};
    requests++;
    group.requests++;
    group.mapped += native.mapped;
    if (native.custom) group.custom = (group.custom ?? 0) + native.custom;
    if (native.claude) {
      group.mcp = (group.mcp ?? 0) + native.claude.mcp;
      group.excluded = (group.excluded ?? 0) + native.claude.excluded;
      group.hosted = (group.hosted ?? 0) + native.claude.hosted;
    }
    group.total += native.total;
    restored += native.restored;
    group.restored += native.restored;
    if (native.failure) {
      if (!group.failures) group.example = eventId;
      group.failures++;
      failures++;
    } else if (!group.example) {
      group.example = eventId;
    }
    groups.set(id, group);
  }
  return { requests, restored, failures, groups: [...groups.values()].sort((a,b) => b.failures - a.failures || b.requests - a.requests) };
}

// The server aggregates over every matching partition before pagination.
// Never extrapolate global counts from the visible rows.
export function unknownSources(snapshot: JsonObject) {
  if (!Array.isArray(snapshot.unknown_harnesses)) return [];
  return snapshot.unknown_harnesses.slice(0, 64).flatMap(item => {
    const group = record(item);
    const signature = digest(group.signature);
    const example = group.example_event_id;
    const requests = count(group.request_count);
    const lastSeen = count(group.last_seen_ms);
    if (!requests || !lastSeen || lastSeen > 8.64e15 ||
        typeof example !== "string" || !/^[\w.:-]{1,160}$/.test(example) ||
        (group.signature != null && !signature)) return [];
    const blocked = count(group.blocked_count);
    const missing = count(group.no_equivalent_count);
    const collision = count(group.collision_count);
    const schema = count(group.schema_count);
    const other = blocked - missing - collision - schema;
    const valid = blocked > 0 && blocked <= requests && other >= 0 &&
      [group.no_equivalent_count, group.collision_count, group.schema_count].every(n => natural(n, blocked));
    return [{ signature, example, requests, lastSeen, tools: count(group.tool_count),
      ...(valid ? { denials: { blocked, missing, collision, schema, other } } : {}) }];
  });
}
