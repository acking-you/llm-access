import { asArray, asObject, text, type JsonObject } from "./model";
import { kiroHistorySkip, requestChainAttempts, usageDiagnostics } from "./usage-chain";

export type RefusalHold = { reason: string; until_ms: number; usage_id?: string | null };
export type RefusalSample = RefusalHold & {
  account_name: string; key_name: string | null; model: string; observed_at_ms: number;
  scope: string; messages: number; input_kind: string; tool_results: number; tool_errors: number;
  history_tag: string | null; downstream_started: boolean; fallback_eligible: boolean;
  session_tag?: string; tool_signature?: string; tool_count?: number; input_images?: number;
};
export type RefusalPage = {
  enabled: boolean; active_accounts: number; active_histories: number; total: number;
  samples: RefusalSample[]; window_ms: number; as_of_ms: number; storage_degraded: boolean;
  excessive_refusals_window_ms?: number; active_excessive_accounts?: number;
};
export const refusalNames: Record<string,string> = {
  conversation: "当前对话无法继续", excessive_refusals: "拒答过多，临时受限",
  model_restricted: "模型访问受限", content_filter: "其他内容拒答",
};
export const inputs: Record<string,string> = {
  mixed: "工具回传与文字", text: "文字", tool_result: "工具回传", other: "其他输入", internal: "内部判定", historical: "旧 Usage 补算",
};
export function stamp(ms: number) {
  return new Date(ms).toLocaleString("zh-CN", {timeZone:"Asia/Shanghai", hour12:false,month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",second:"2-digit"});
}
export function refusalLink(id: string) {
  return "/console/usage?source=all&usage_id=" + encodeURIComponent(id);
}
export function labelFor(reason: unknown) {
  const key = text(reason, "");
  return Object.hasOwn(refusalNames,key) ? refusalNames[key] : "上游拒答";
}

export function refusalBadge(row: JsonObject) {
  for (const part of requestChainAttempts(row) ?? [row]) {
    const di = usageDiagnostics(part);
    const guard = asObject(di.kiro_refusal_guard);
    if (kiroHistorySkip(di)) return "历史保护 · 跳过 Kiro";
    if (guard.action === "account_cooldown") return labelFor(asObject(guard.sample).reason) + " · 整号冷却";
    if (asArray(di.kiro_refusals).some(r => asObject(r).upstream_refused === true)) return "Kiro 上游拒答";
  }
  return "";
}
