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

function modelReceipt(row: JsonObject) {
  if (row.protocol !== "kiro_responses" && row.protocol !== "kiro_generate") return null;
  const raw = row.model_receipt;
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const { status, reported } = raw as JsonObject;
  if (status === "matched") return { text: "上游回报一致", warning: false };
  if (status === "conflict") return { text: "同次发送的模型回报不一致", warning: true };
  if (status === "unrecognized") return { text: "上游模型标识无法核对", warning: true };
  if (typeof reported !== "string" || !/^[a-zA-Z0-9._-]{1,128}$/.test(reported)) return null;
  if (status === "different") return { text: "模型不同 · 上游回报 " + reported, warning: true };
  if (status === "alias") return { text: "同一模型别名 · " + reported, warning: false };
  if (status === "resolved") return { text: "上游回报 " + reported, warning: false };
  return null;
}

const terminalResults = new Map([
  ["tools", "工具参数通过协议校验"],
  ["text", "正文流结束"],
  ["upstream_error", "上游返回错误"],
  ["incomplete", "响应未完成"],
  ["refused", "上游拒绝"],
  ["withheld", "工具调用未完成"],
  ["conflict", "流事件不一致"],
]);
const events = new Set(["completed", "incomplete", "failed", "cancelled", "error"]);
const states = new Set([
  "absent", "null", "empty", "other", "invalid", "mixed", "completed", "incomplete", "in_progress",
  "failed", "cancelled", "canceled", "queued", "requires_action", "tool_use", "tool_calls",
  "function_call", "pending", "success", "error", "stopped", "done", "refused", "interrupted",
]);

function terminalReceipt(row: JsonObject) {
  const raw = row.response_terminal;
  if (row.protocol !== "kiro_responses" || !raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const value = raw as JsonObject;
  const event = string(value.event);
  const result = string(value.result);
  const title = terminalResults.get(result);
  const count = integer(value.calls);
  if (!title || !events.has(event) || count === null) return null;
  const warning = result !== "text" && result !== "tools";
  const text = [
    event === "cancelled" ? "上游已取消" : title,
    count > 0 ? (warning ? `未放行 ${count} 个工具调用` : `${count} 个工具调用`) : "",
  ].filter(Boolean).join(" · ");
  const status = string(value.status);
  const item = string(value.item_status);
  const error = string(value.error);
  const detail = [
    event === "error" ? event : "response." + event,
    status === "requires_action" && result === "tools" && event === "completed"
      ? "工具交接 (requires_action)"
      : states.has(status) && status !== event ? "状态 " + status : "",
    states.has(item) && item !== "completed" ? "工具状态 " + item : "",
    error === "empty" ? "空错误对象" : "",
    warning && result === "upstream_error" && ["absent", "null"].includes(error) ? "未提供错误详情" : "",
  ].filter(Boolean).join(" · ");
  return { text, detail, warning };
}

function reviewFailure(row: JsonObject, detail: JsonObject, count: number) {
  const kiro = ["kiro_generate", "kiro_responses", "kiro_mcp"].includes(string(row.protocol));
  if (!kiro) return "";
  if (row.status_code === 402) return "账号额度耗尽";
  // Older leaf receipts keep their classification on the parent attempt.
  // Never infer INVALID_MODEL_ID from a generic HTTP 400.
  const source = count === 1 && !row.upstream_error_class ? detail : row;
  if (row.status_code !== 400 || !["classifier_model_unavailable", "review_model_unavailable"].includes(string(source.upstream_error_class))) return "";
  const delay = integer(source.cooldown_ms);
  const wait = delay && delay > 0 ? " · 冷却 " + Math.ceil(delay / 60000) + " 分钟" : "";
  return "该账号不支持此审核模型 · INVALID_MODEL_ID" + wait;
}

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
      receipt: modelReceipt(row),
      terminal: terminalReceipt(row),
      endpoint: /^\/[a-zA-Z0-9/_-]{1,80}$/.test(path) && !path.includes("//") ? path : "",
      requestBytes: integer(row.request_bytes),
      elapsedMs: integer(row.elapsed_ms),
      managed: row.scope === "managed_hop" || row.scope === "managed_review",
      status: label(row),
      reason: reviewFailure(row, detail, sends.length),
    };
  });
}
