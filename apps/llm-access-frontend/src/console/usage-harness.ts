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
  legacy: { label: "历史未采集", mark: "" },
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
  ["duplicate_name", "工具名重复，无法可靠判断"],
  ["catalog_limit", "工具目录超出识别预算"],
  ["invalid_catalog", "工具目录缺少有效声明"],
  ["no_match", "工具组合尚未匹配已知客户端"],
]);

// Attribution belongs to the request owner. Never infer it from prompts,
// model names, provider type, or the last hop in a fallback chain.
export function readHarness(diagnostics: JsonObject) {
  const raw = record(diagnostics.harness);
  const id: HarnessId = isId(raw.id) ? raw.id : raw.id != null ? "unknown" : "legacy";
  const { mark, label } = harnesses[id];
  const reason = id === "unknown" ? reasons.get(typeof raw.reason === "string" ? raw.reason : "") ?? "客户端签名未识别"
    : id === "no_tools" ? "请求未声明工具，无法判断客户端"
    : id === "internal" ? "网关内部调用，不参与客户端识别"
    : id === "legacy" ? "这条日志没有客户端识别记录"
    : id === "unavailable" ? "未读取到可检查的请求体"
    : "已匹配工具签名";
  const before = mark ? count(raw.bytes_before) : 0;
  const after = mark ? count(raw.bytes_after) : 0;
  const saved = after > 0 && before > after ? before - after : 0;
  return {
    id, label, mark, reason, before, after, saved,
    signature: digest(raw.signature),
    tools: count(raw.tool_count),
    base: saved ? count(raw.base_blocks) : 0,
    developer: saved ? count(raw.developer_blocks) : 0,
    skills: saved ? count(raw.skill_blocks) : 0,
  };
}

export type HarnessInfo = ReturnType<typeof readHarness>;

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
    return [{ signature, example, requests, lastSeen, tools: count(group.tool_count) }];
  });
}
