import { asArray, asObject, text, type JsonObject } from "./model";
import { inputs, labelFor, refusalLink, stamp } from "./kiro-refusals";
import { receiptWindow, refusalDuration } from "./refusal-time";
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
  const skipped = guard.action === "history_skip";
  const until = skipped ? prior.until_ms : sample.until_ms;
  const span = !skipped && typeof until === "number" ? receiptWindow(until, sample.observed_at_ms, guard.window_ms) : undefined;
  const historical = sample.reason === "excessive_refusals" && span != null && span < 86_400_000;
  return <section className="usage-liftgate-review" aria-label="Kiro 上游拒答">
    <strong>{skipped ? "已拒历史 · 本层未发起推理" : "Kiro 上游拒答"}</strong>
    {typeof until === "number" && <p><Pill tone="warning">{labelFor(skipped ? prior.reason : sample.reason)}</Pill>{" "}
      {skipped ? "沿用原保护窗口，不重复计次" : (historical ? "当时记录的整号冷却" : "整号冷却") + (span ? " " + refusalDuration(span) : "")} · 至 {stamp(until)} 北京时间</p>}
    {historical && <p>这条回执早于 24 小时规则。补算后的期限请看拒答与冷却页。</p>}
    {skipped && proof && typeof match.matched_messages === "number" && typeof match.messages === "number" &&
      <p>{proof} · 匹配前 {match.matched_messages} / {match.messages} 条消息 · 未换号重试</p>}
    {skipped && typeof prior.usage_id === "string" && <a href={refusalLink(prior.usage_id)}>查看首次拒答 Usage ↗</a>}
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
