import "./UsageContextCompaction.css";
import { KeyValueGrid, Pill, ProgressBar } from "./components";
import { asArray, asObject, compactNumber, numberValue, text, type JsonObject } from "./model";

const outcomes: Record<string, string> = {
  within_budget: "未超预算，无需裁剪",
  compacted: "已自动压缩至预算内",
  cannot_fit: "保护内容仍超限",
  not_applicable: "当前请求不适用",
};
const operations: Record<string, string> = {
  shorten_old_tool_outputs: "缩短旧工具输出",
  minimize_old_tool_outputs: "进一步缩短旧工具输出",
  shorten_current_tool_outputs: "缩短当前工具输出",
  minimize_current_tool_outputs: "进一步缩短当前工具输出",
  omit_completed_tool_exchanges: "移除已完成的旧工具往返",
};

export function UsageContextCompaction({ value }: { value: JsonObject }) {
  const outcome = text(value.outcome, "");
  if (!outcome) return null;
  const before = asObject(value.before);
  const after = asObject(value.after);
  const budget = asObject(value.budget);
  const stages = asArray(value.stages).map(asObject);
  const failed = outcome === "cannot_fit";
  return <section className="console-usage-section console-budget-compaction" aria-label="自动预算压缩">
    <div className="console-section-head"><h3>自动预算压缩</h3><Pill tone={failed ? "danger" : outcome === "compacted" ? "success" : "neutral"}>{outcomes[outcome] ?? outcome}</Pill></div>
    {outcome === "not_applicable" ? <p>此请求未发送原生 Kiro 生成上下文，不进行预算裁剪。</p> : <>
      <KeyValueGrid items={[
        { label: "触发原因", value: asArray(value.triggers).map((item) => item === "input_tokens" ? "输入 Token 预算" : item === "input_content_chars" ? "原生字符上限" : text(item)).join("、") || "未超限" },
        { label: "预算来源", value: value.budget_source === "upstream_catalog" ? "账号上游模型目录" : "模型默认窗口" },
        { label: "本次模型", value: text(value.model) },
        { label: "模型窗口", value: compactNumber(value.context_window_tokens) },
        { label: "输出预留", value: compactNumber(value.output_reserve_tokens) },
        { label: "安全余量", value: compactNumber(value.safety_reserve_tokens) },
        { label: "处理耗时", value: `${numberValue(value.duration_ms)} ms` },
        { label: "摘要模型调用", value: `${numberValue(value.summary_model_calls)} 次` },
      ]} />
      {[{ key: "estimated_input_tokens", limit: "input_tokens", label: "估算输入 Tokens" }, { key: "input_content_chars", limit: "content_chars", label: "原生输入字符" }].map((metric) => {
        const limit = numberValue(budget[metric.limit]);
        const initial = numberValue(before[metric.key]);
        const final = numberValue(after[metric.key]);
        const scale = Math.max(limit, initial, final, 1);
        return <div key={metric.key} className="console-compaction-metric">
          <strong>{metric.label} · {compactNumber(initial)} → {compactNumber(final)} · 预算 {compactNumber(limit)}</strong>
          <ProgressBar value={initial / scale * 100} tone={initial > limit ? "warning" : "info"} label={`裁剪前 ${limit > 0 ? (initial / limit * 100).toFixed(1) : "∞"}%`} />
          <ProgressBar value={final / scale * 100} tone={final > limit ? "danger" : "success"} label={`裁剪后 ${limit > 0 ? (final / limit * 100).toFixed(1) : "∞"}% · 减少 ${compactNumber(Math.max(0, initial - final))}`} />
        </div>;
      })}
      {stages.length > 0 ? <div className="console-table-wrap"><table className="console-table"><thead><tr><th>处理步骤</th><th className="num">工具结果</th><th className="num">移除往返</th><th className="num">估算 Tokens</th></tr></thead><tbody>
        {stages.map((stage, index) => <tr key={index}><td>{operations[text(stage.operation)] ?? text(stage.operation)}</td><td className="num">{numberValue(stage.shortened_results)}</td><td className="num">{numberValue(stage.removed_exchanges)}</td><td className="num">{compactNumber(asObject(stage.before).estimated_input_tokens)} → {compactNumber(asObject(stage.after).estimated_input_tokens)}</td></tr>)}
      </tbody></table></div> : null}
      <p>{failed ? "系统指令、用户内容、媒体或待完成的工具调用仍超过预算，已停止本次生成；客户端可以继续发起会话压缩。" : "保留系统指令、用户内容和工具调用配对；裁剪只作用于本次转发。Token 数为预算估算，实际计费见 Usage Token 明细。"}</p>
    </>}
  </section>;
}
