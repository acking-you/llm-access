import { Pill } from "./components";
import { asArray, asObject, formatDuration, text } from "./model";
import { UsageProtocolTimeline } from "./UsageProtocolTimeline";
import { catalogTrace } from "./usage-chain";
import { UsageCatalog } from "./UsageCatalog";
import { fallbackReason, poolFailure, type ReviewRecord } from "./usage-review";
import "./usage-review.css";

export function UsageReviewPath({ record, onOpen }: { record: ReviewRecord; onOpen: (id: string) => void }) {
  const { data, pool, fallback, event, diagnostics } = record;
  const summary = asObject(pool.summary);
  const hasPool = Object.keys(pool).length > 0;
  const reason = text(pool.fallback_reason, "");
  const settled = text(data.review_usage_event_id, "");
  const poolId = text(pool.usage_event_id, "");
  const triggered = text(fallback.reason, "");
  const enabled = asArray(fallback.eligible_nodes).map(v => text(v)).join("、");
  const skipped = asArray(fallback.excluded_nodes).map(v => text(v)).join("、");
  const hasModel = !!pool.model;
  const actual = text(data.review_model, "");
  const resolvedElsewhere = !!reason && !!actual && actual !== pool.model && data.review_completed !== false;
  if (!hasPool && !settled && !triggered) return null;
  return <section className="usage-review-path" aria-label="审核池路由明细">
    {hasPool && <>
      <div className="urp-title">
        <strong>{diagnostics.review_sample ? "审核池 · 固定样例" : "审核池 · 无 Claude 权限"}</strong>
        <Pill tone={reason ? "warning" : "success"}>{reason ? (resolvedElsewhere ? "已转原审核链" : "本池未完成") : "已完成"}</Pill>
        <span>{formatDuration(pool.latency_ms)}</span>
      </div>
      <div className="urp-stages">
        <div><small>目录筛选</small><strong>{text(summary.eligible)} / {text(summary.candidates)} 入池</strong>
          <span>保有 Claude {text(summary.has_claude)} · 待核验 {text(summary.unknown)}</span>
          {typeof summary.credit_skipped_count === "number" && summary.credit_skipped_count > 0 &&
            <span>余额不足或未确认 · 已跳过 {summary.credit_skipped_count} 个账号</span>}</div>
        <div><small>模型选择{summary.model_rank ? " · 第 " + text(summary.model_rank) + " 顺位" : ""}</small>
          <strong>{hasModel ? text(pool.model) : "未选定"}</strong>
          <span>可用 {text(summary.selected_candidates)} 个 · 繁忙 {text(summary.busy)} 个</span></div>
        <div><small>实际账号</small><strong>{text(pool.account_name, "未发送")}</strong>
          <span>{reason ? poolFailure[reason] ?? reason : "审核 HTTP " + text(pool.status_code)}</span></div>
      </div>
      <UsageCatalog value={summary} title="审核池目录" />
      {asArray(diagnostics.review_kiro_attempts).map((attempt, i) => {
        const trace = catalogTrace(asObject(attempt).catalog);
        return trace && <p key={i}>审核尝试 {i + 1} · {trace}</p>;
      })}
      {resolvedElsewhere && <p>原审核链接手 · {actual}</p>}
      {!event && <UsageProtocolTimeline diagnostics={pool} />}
    </>}
    {triggered && <div className="urp-routing">
      <strong>{record.kind === "content_review" ? "不合规内容回退" : "Thinking Guard 回退"}</strong>
      <span>{fallbackReason[triggered] ?? triggered}</span>
      {enabled && <span>允许接收 · {enabled}</span>}
      {skipped && <span>已排除 · {skipped}</span>}
    </div>}
    {(poolId || (!event && settled)) && <div className="urp-links">
      {poolId && <button type="button" className="ghost" onClick={() => onOpen(poolId)}>查看审核池 Usage ↗</button>}
      {!event && settled && settled !== poolId && <button type="button" className="ghost" onClick={() => onOpen(settled)}>查看最终审核 Usage ↗</button>}
    </div>}
  </section>;
}
