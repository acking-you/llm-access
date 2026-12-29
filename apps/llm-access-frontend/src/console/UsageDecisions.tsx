import { UsageProtocolTimeline } from "./UsageProtocolTimeline";
import { KeyValueGrid, Pill } from "./components";
import { asObject, text, type JsonObject } from "./model";
import { decisionLabel, decisionRuns, decisionFailureLabel } from "./usage-decisions";
import "./usage-decisions.css";

const count = (value: unknown) => typeof value === "number" ? value.toLocaleString() : "未知";
const duration = (value: unknown) => typeof value === "number" ? value < 1000 ? `${value} ms` : `${(value / 1000).toFixed(2)} s` : "未记录";

export function UsageDecisions({ safeguards }: { safeguards: JsonObject }) {
  if (safeguards.synthetic_response === true) return <section className="console-usage-section console-decisions" aria-label="Claude Code 工具判定直接允许">
    <h3>Claude Code 工具判定直接允许</h3>
    <p>此 Key 启用了直接允许，对 {count(safeguards.tool_count)} 个工具调用返回允许；未调用判定模型。本地估算输入 {count(safeguards.estimated_input_tokens)}、输出 {count(safeguards.estimated_output_tokens)} tokens，已计入请求用量，不增加计费 tokens 或 credits。</p>
  </section>;
  const runs = decisionRuns(safeguards);
  if (!runs.length) return null;
  const calls = runs.flatMap(run => run.calls);
  const switches = runs.reduce((sum, run) => sum + run.switches, 0);
  const knownCredits = calls.reduce((sum, call) => sum + (typeof call.credits === "number" ? call.credits : 0), 0);
  const missing = calls.some(call => typeof call.credits !== "number");
  return <section className="console-usage-section console-decisions" aria-label="Auto mode 判定与换号链">
    <h3>Auto mode 真实判定</h3>
    <p className="console-muted">判断只在当前 Key 的 Kiro 账号池内重试。有效判定按原策略处理；上游故障才会换号。下列用量已合并到本请求，按实际账号和模型归属；判断不占本地 RPM，实际调用仍计入监控。</p>
    <div className="console-decision-summary">
      <Pill tone="info">{runs.length} 个判定阶段</Pill>
      <Pill tone={switches ? "warning" : "neutral"}>{switches} 次换号</Pill>
      <Pill tone="neutral">{calls.filter(call => call.upstream_called === true).length} 次确认调用{calls.some(call => call.upstream_called == null) ? " · 含未确认尝试" : ""}</Pill>
      <Pill tone={missing ? "warning" : "neutral"}>{knownCredits.toFixed(6)} credits{missing ? " + 未知消耗" : ""}</Pill>
    </div>
    {runs.map(run => <article className="console-decision-run" key={`${run.tool}/${run.stage}`}>
      <header><div><strong>阶段 {run.stage}{run.stage === "2" ? " · 风险复核" : " · 初判"}</strong><code>{run.tool}</code></div>
        <Pill tone={run.routing.stop_reason === "completed" ? "success" : "warning"}>{decisionLabel(run.routing.stop_reason, decisionLabel(run.calls.at(-1)?.outcome))}</Pill>
      </header>
      {typeof run.routing.account_limit === "number" && run.routing.account_limit > 0 ? <p className="console-muted">最多 {count(run.routing.account_limit)} 个账号 · 每账号 {duration(run.routing.account_timeout_ms)} · 阶段总预算 {duration(run.routing.total_timeout_ms)} · 选号等待 {duration(run.routing.selection_wait_ms)}</p> : null}
      {Array.isArray(run.routing.skipped) && run.routing.skipped.length ? <details><summary>选号时 {run.routing.skipped.length} 个账号暂不可用</summary><ul>{run.routing.skipped.map((value, index) => {
        const row = asObject(value);
        return <li key={index}>{text(row.account_name)} · {decisionLabel(row.reason)}{typeof row.remaining_ms === "number" ? ` · 当时剩余 ${duration(row.remaining_ms)}` : " · 等待调用释放"}</li>;
      })}</ul></details> : null}
      {!run.calls.length ? <p>本阶段未发起判断请求，无新增判断用量。</p> : null}
      <ol className="console-fallback-route-list">
        {run.calls.map((call, index) => {
          const tokens = asObject(call.tokens);
          const transcript = asObject(call.transcript);
          const trim = asObject(transcript.trim);
          const tone = call.outcome === "unsafe" ? "danger" : ["safe", "completed"].includes(text(call.outcome, "")) ? "success" : "warning";
          const stepTone = tone === "success" ? "success" : tone === "danger" ? "disconnect" : "failure";
          const previous = run.calls[index - 1];
          const changed = previous?.account_name && call.account_name && previous.account_name !== call.account_name;
          return <li className={`console-fallback-route-step ${stepTone}`} key={index}>
            <div className="console-fallback-route-marker">{index + 1}</div>
            <div className="console-fallback-route-body">
              <header><strong>{text(call.account_name, "账号未记录")}</strong><Pill tone={tone}>{decisionLabel(call.outcome)}</Pill></header>
              <div className="console-decision-summary">
                {changed ? <Pill tone="warning">换号</Pill> : index > 0 ? <Pill tone="neutral">{previous?.account_name && call.account_name ? "同账号重试" : "再次尝试"}</Pill> : null}
                <span>{text(call.model)} · {call.outcome === "interrupted" ? "响应未完成 · 耗时未结算" : `HTTP ${text(call.status_code)} · ${duration(call.latency_ms)}`}</span>
              </div>
              <UsageProtocolTimeline diagnostics={call} />
              <p>{call.failure_kind ? `${decisionFailureLabel(call)} · ` : ""}{call.upstream_called === true ? "上游已调用" : call.upstream_called === false ? "未发送" : "是否发送未确认"}
                {typeof call.cooldown_ms === "number" ? ` · 账号冷却 ${duration(call.cooldown_ms)}` : ""}
                {typeof call.retry_after_ms === "number" ? ` · 上游重试间隔 ${duration(call.retry_after_ms)}` : ""}</p>
              <p className="console-decision-tokens">输入 {count(tokens.uncachedInputTokens)} · 缓存读 {count(tokens.cacheReadInputTokens)} / 写 {count(tokens.cacheWriteInputTokens)} · 输出 {count(tokens.outputTokens)} · {typeof call.credits === "number" ? `${call.credits} credits` : "credits 未知"}</p>
              <p className="console-muted">{call.token_source === "upstream" ? "上游真实 tokens" : call.token_source === "local_estimate" ? "本地估算 tokens" : call.token_source === "not_sent" ? "未发送，无消耗" : "token 用量未知"} · {call.usage_complete ? "用量完整" : "用量不完整"}</p>
              <details><summary>上下文与请求明细</summary><KeyValueGrid items={[
                { label: "账号轮次 / 轮内尝试", value: `${count(call.account_attempt)} / ${count(call.account_request_attempt)}` },
                { label: "审核上下文字符数", value: count(transcript.chars) },
                { label: "省略消息 / 工具调用", value: `${count(trim.droppedUserMessages)} / ${count(trim.droppedToolCalls)}` },
                { label: "截短消息 / 工具调用", value: `${count(trim.truncatedUserMessages)} / ${count(trim.truncatedToolCalls)}` },
                { label: "上游请求 ID", value: text(call.upstream_request_id, "未提供") },
              ]} /></details>
              {call.next_action ? <span className="console-fallback-route-arrow">↓ {decisionLabel(call.next_action)}</span> : null}
            </div>
          </li>;
        })}
      </ol>
    </article>)}
  </section>;
}
