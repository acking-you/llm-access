import { Pill } from "./components";
import { formatPercent, type JsonObject } from "./model";

export function grokBotIncludedRemaining(usage: JsonObject): number | null {
  const used = usage.total_percent_used;
  return usage.uses_pooled_enterprise_allowance !== true
    && usage.has_non_zero_included_limit !== false
    && typeof used === "number" && Number.isFinite(used)
    ? Math.max(0, Math.min(100, 100 - used)) : null;
}

export function GrokBotQuotaSummary({ usage }: { usage: JsonObject }) {
  const available = usage.has_available_usage;
  const included = usage.uses_pooled_enterprise_allowance === true ? "企业共享额度"
    : usage.has_non_zero_included_limit === false ? "无套餐内额度"
    : `周套餐内剩余 ${formatPercent(grokBotIncludedRemaining(usage))}`;
  return <div>
    <strong className="tabular">{included}</strong>
    <div><Pill tone={available === true ? "success" : available === false ? "warning" : "info"}>
      {available === true ? "上游额度标志：可用" : available === false ? "上游额度标志：不可用" : "可用额度待刷新"}
    </Pill></div>
    {available === true && grokBotIncludedRemaining(usage) === 0 ? <small>套餐内已用尽，实际推理仍可能受限</small> : null}
  </div>;
}
