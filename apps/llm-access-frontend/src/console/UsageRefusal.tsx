import { asArray, asObject, text, type JsonObject } from "./model";
import { inputs, labelFor, refusalLink, stamp } from "./kiro-refusals";
import { receiptWindow, refusalDuration } from "./refusal-time";
import { kiroHistorySkip } from "./usage-chain";
import { Pill } from "./components";

export function UsageRefusal({diagnostics}: { diagnostics: JsonObject }) {
  const guard = asObject(diagnostics.kiro_refusal_guard);
  const sample = asObject(guard.sample);
  const match = asObject(guard.history_match);
  const proof = match.source === "original_images" ? "裁剪前原始历史"
    : match.source === "normalized" ? "标准化消息" : match.source === "legacy" ? "旧版记录" : "";
  const prior = asObject(guard.prior);
  const events = asArray(diagnostics.kiro_refusals).map(asObject).filter(v => v.upstream_refused === true);
  if (!guard.action && !events.length) return null;
  if (kiroHistorySkip(diagnostics)) {
    const matched = match.matched_messages;
    const total = match.messages;
    const prefix = typeof matched === "number" && typeof total === "number" && Number.isSafeInteger(matched)
      && Number.isSafeInteger(total) && matched > 0 && matched <= total;
    return <section className="usage-liftgate-review usage-history-skip" aria-label="Kiro 拒答历史保护">
      <strong>命中拒答历史，本次跳过 Kiro</strong>
      <div>{prefix ? <>本次 {total} 条消息中的前 {matched} 条与此前被拒答的历史一致{proof && "（" + proof + "）"}。</>
        : "这段对话此前被 Kiro 拒答。"}网关未发起 Kiro 推理，也未换号重试。</div>
      <div className="console-muted">上次拒答原因：{labelFor(prior.reason)}
        {typeof prior.until_ms === "number" && <> · 保护截至 {stamp(prior.until_ms)} 北京时间</>} · 本次不续期</div>
      <div className="usage-history-links">
        {typeof prior.usage_id === "string" && <a href={refusalLink(prior.usage_id)}>首次拒答 Usage ↗</a>}
        <a href="/console/kiro/refusals">拒答样本和冷却 ↗</a>
      </div>
    </section>;
  }
  if (guard.action === "history_skip" && !events.length) return null;
  const until = sample.until_ms;
  const span = typeof until === "number" ? receiptWindow(until, sample.observed_at_ms, guard.window_ms) : undefined;
  const historical = sample.reason === "excessive_refusals" && span != null && span < 86_400_000;
  return <section className="usage-liftgate-review" aria-label="Kiro 上游拒答">
    <strong>Kiro 上游拒答</strong>
    {typeof until === "number" && <p><Pill tone="warning">{labelFor(sample.reason)}</Pill>{" "}
      {historical ? "当时记录的整号冷却" : "整号冷却"}{span ? " " + refusalDuration(span) : ""} · 至 {stamp(until)} 北京时间</p>}
    {historical && <p>这条回执早于 24 小时规则。补算后的期限请看拒答与冷却页。</p>}
    {events.map((e, i) => <p key={i}><b>{text(e.model)}</b> · {text(e.incomplete_reason, text(e.category, "拒答"))}
      {typeof e.message === "string" && <><br/>{e.message}</>}</p>)}
    {guard.action === "account_cooldown" && <>
      <p>{text(sample.account_name)} · {inputs[text(sample.input_kind)] || "未分类"} · {text(sample.messages)} 条消息 · {text(sample.tool_results)} 条工具回传 · {text(sample.tool_errors)} 条工具错误</p>
      {typeof sample.tool_count === "number" && <p>工具声明 {sample.tool_count} 个
        {typeof sample.input_images === "number" && " · 裁剪前图片 " + sample.input_images + " 张"}
        {typeof sample.session_tag === "string" && /^[a-f0-9]{16}$/.test(sample.session_tag) && " · 匿名会话 " + sample.session_tag}</p>}
      <p>{sample.downstream_started === true ? "已向客户端输出，停止重试" :
        sample.fallback_eligible === true ? "可以进入后续链，实际走向见请求链" : "本次没有可安全转交的后续路径"}</p>
      {guard.saved === false && <p>样本索引写入失败，当前进程仍执行冷却。</p>}
      <details><summary>查看样本 · 最近的用户文字</summary>
        <p style={{overflowWrap:"anywhere"}}>{text(guard.user_excerpt, "无可展示的文字节选。工具参数、附件和工具输出不写入节选。")}</p>
        <small>仅供定位上下文，不能证明这段文字触发了拒答。</small>
      </details>
    </>}
    <p><a href="/console/kiro/refusals">查看拒答样本和冷却 ↗</a></p>
  </section>;
}
