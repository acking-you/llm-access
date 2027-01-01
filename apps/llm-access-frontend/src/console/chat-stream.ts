export type ChatKey = { id: string; name: string; reviewer: boolean; available: boolean };
export type ChatModel = { id: string; name: string; context_window: number | null; multiplier: number | null; default: boolean };
export type ChatModels = { observed: boolean; models: ChatModel[] };
export type ChatMessage = { role: "user" | "assistant"; content: string };
export type ChatInput = { key_id: string; model: string; messages: ChatMessage[] };
export type ChatUpdate = { text?: string; usageId?: string; output?: number; stop?: string };

type Wire = {
  type?: string;
  error?: {message?: string} | string;
  message?: string;
  delta?: {type?: string; text?: string; stop_reason?: string};
  content_block?: {type?: string; text?: string};
  content?: {type?: string; text?: string}[];
  usage?: {output_tokens?: number};
  stop_reason?: string;
};

export function preferredKey(keys: ChatKey[], requested: string | null): string {
  if (requested) return keys.find(k => k.id === requested && k.available)?.id ?? "";
  // Never spend an internal key just because a business key disappeared.
  return keys.find(k => !k.reviewer && k.available)?.id ?? "";
}

export function chatSize(input: ChatInput) {
  return new TextEncoder().encode(JSON.stringify(input)).byteLength;
}

function failure(data: Wire, fallback: string) {
  const message = typeof data.error === "string" ? data.error : data.error?.message ?? data.message;
  return new Error(typeof message === "string" && message.trim() ? message.slice(0, 1200) : fallback);
}

const maxBytes = 2 * 1024 * 1024;

export async function readChat(response: Response, receive: (update: ChatUpdate) => void) {
  const usageId = response.headers.get("x-llm-usage-id");
  if (usageId && /^[\w.:-]{1,160}$/.test(usageId)) receive({ usageId });
  if (!response.body) throw new Error("没有收到响应体");
  const reader = response.body.getReader();
  const stream = response.ok && response.headers.get("content-type")?.includes("text/event-stream");
  const decoder = new TextDecoder();
  let pending = "", size = 0, complete = false, wrote = false;
  function part(text: unknown) {
    if (typeof text === "string" && text) {
      wrote = true;
      receive({ text });
    }
  }
  function event(data: string) {
    if (!data || complete) return;
    const wire: Wire = JSON.parse(data);
    if (wire.type === "error" || wire.error) throw failure(wire, "对话中断");
    if (wire.type === "content_block_delta" && wire.delta?.type === "text_delta") part(wire.delta.text);
    if (wire.type === "content_block_start" && wire.content_block?.type === "text") part(wire.content_block.text);
    if (wire.type === "message_delta") receive({ output: wire.usage?.output_tokens, stop: wire.delta?.stop_reason });
    if (wire.type === "message_stop") complete = true;
  }
  function frame(raw: string) {
    const payload = raw.split(/\r?\n/).filter(line => line.startsWith("data:"))
      .map(line => line.slice(5).trimStart()).join("\n").trim();
    if (payload) event(payload);
  }
  try {
    while (!complete) {
      const { value, done } = await reader.read();
      size += value?.length ?? 0;
      if (size > maxBytes) throw new Error("回复超过控制台的 2 MiB 显示上限");
      pending += decoder.decode(value, { stream: !done });
      if (stream) {
        const frames = pending.split(/\r?\n\r?\n/);
        pending = frames.pop() ?? "";
        for (const raw of frames) frame(raw);
      }
      if (done) break;
    }
    if (!response.ok) {
      const reason = "请求失败 · HTTP " + response.status;
      let data: Wire = {};
      try { data = JSON.parse(pending) ?? {}; } catch { /* Never render an upstream HTML page. */ }
      throw failure(data, reason);
    }
    if (stream) {
      if (pending.trim()) frame(pending);
      if (!complete) throw new Error("连接提前关闭，未收到结束事件");
    } else {
      const data: Wire = JSON.parse(pending);
      if (data.error) throw failure(data, "请求失败");
      for (const item of data.content ?? []) if (item.type === "text") part(item.text);
      receive({ output: data.usage?.output_tokens, stop: data.stop_reason });
    }
    if (!wrote) throw new Error("这轮没有返回文字，请查看请求追踪");
  } finally {
    await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}
