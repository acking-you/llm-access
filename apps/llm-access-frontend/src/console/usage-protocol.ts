import type { JsonObject, Tone } from "./model";

const protocols = new Map([
  ["kiro_generate", "Kiro Generate"],
  ["kiro_responses", "Kiro Responses"],
  ["kiro_mcp", "Kiro MCP"],
  ["anthropic_messages", "Anthropic Messages"],
  ["openai_responses", "OpenAI Responses"],
  ["openai_responses_compact", "OpenAI Responses Compact"],
  ["openai_chat_completions", "OpenAI Chat Completions"],
  ["opencode_decisions", "OpenCode Decisions"],
  ["managed_other", "托管服务"],
]);

// A managed fallback can still carry the original Kiro provider type.
export function protocolTarget(detail: JsonObject): string {
  const sends = detail.protocol_attempts;
  if (!Array.isArray(sends) || !sends.length ||
      !sends.every((row): row is JsonObject => row !== null && typeof row === "object" && !Array.isArray(row))) return "";
  if (sends.every(row => row.scope === "managed_hop")) return "托管服务转发";
  if (sends.every(row => row.scope === "fallback")) return "自定义服务转发";
  if (sends.every(row => row.scope === "inference" && row.protocol === "anthropic_messages")) return "Anthropic 通道";
  return "";
}

export function protocolName(value: unknown): string {
  return typeof value === "string" ? protocols.get(value) ?? "未知协议" : "";
}

function label(row: JsonObject): { text: string; tone: Tone } {
  if (row.outcome === "timeout") return { text: "等待响应头超时", tone: "warning" };
  if (row.outcome === "cancelled") return { text: "已取消", tone: "warning" };
  if (row.outcome === "transport_error") return { text: "传输错误", tone: "danger" };
  if (row.outcome === "in_flight") return { text: "等待响应头", tone: "info" };
  const code = row.status_code;
  if (typeof code === "number" && Number.isInteger(code) && code >= 100 && code < 600) {
    return { text: "HTTP " + code, tone: code >= 400 ? "warning" : "neutral" };
  }
  return { text: "响应头未记录", tone: "neutral" };
}

const string = (value: unknown) => typeof value === "string" ? value : "";
const integer = (value: unknown) => typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : null;

// Empty means explicitly observed zero sends. Missing belongs to older Usage
// records. Never infer a physical send from the client path or selected model.
export function protocolTimeline(detail: JsonObject) {
  const source = detail.protocol_attempts;
  if (!Array.isArray(source)) return null;
  const sends = source.filter((value): value is JsonObject => value !== null && typeof value === "object" && !Array.isArray(value));
  if (sends.length !== source.length) return null;
  return sends.map((row, index) => {
    const path = string(row.endpoint);
    return {
      number: integer(row.attempt) ?? index + 1,
      protocol: protocolName(row.protocol) || "未记录协议",
      account: string(row.account_name),
      model: string(row.model),
      endpoint: /^\/[a-zA-Z0-9/_-]{1,80}$/.test(path) && !path.includes("//") ? path : "",
      elapsedMs: integer(row.elapsed_ms),
      managed: row.scope === "managed_hop" || row.scope === "managed_review",
      status: label(row),
    };
  });
}
