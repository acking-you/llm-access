import { Check, Copy, LoaderCircle } from "lucide-react";
import { useEffect, useState } from "react";
import { ErrorNotice, KeyValueGrid, Pill } from "./components";
import { gatewayApi } from "./gateway-api";
import { formatTime, listAt, text, type JsonObject } from "./model";
import type { ModerationFallback } from "./usage-fallback";

export function UsageFallbackDetail(props: {
  fallback: ModerationFallback;
  eventId: string;
  onOpenEvent: (id: string) => void;
}) {
  const { fallback } = props;
  const [showReview, setShowReview] = useState(false);
  const [review, setReview] = useState<JsonObject | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [retry, setRetry] = useState(0);
  const [copied, setCopied] = useState(false);
  const [copyError, setCopyError] = useState(false);

  useEffect(() => {
    if (!showReview || !fallback.reviewId) return;
    let active = true;
    setLoading(true);
    setReview(null);
    setError(null);
    void gatewayApi.moderationSessionsByReviewId(fallback.reviewId).then((page) => {
      if (!active) return;
      const match = listAt(page, "sessions").find((item) => item.hit_key === fallback.reviewId);
      if (match) setReview(match);
      else setError("未找到对应审核记录；Review ID 已保留，记录可能尚未同步或已被清理。");
    }).catch((cause: unknown) => {
      if (active) setError(cause instanceof Error ? cause.message : String(cause));
    }).finally(() => { if (active) setLoading(false); });
    return () => { active = false; };
  }, [fallback.reviewId, retry, showReview]);

  useEffect(() => {
    if (!copied) return;
    const timer = window.setTimeout(() => setCopied(false), 1500);
    return () => window.clearTimeout(timer);
  }, [copied]);

  const copyReview = async () => {
    try {
      await navigator.clipboard.writeText(fallback.reviewId);
      setCopied(true);
      setCopyError(false);
    } catch { setCopyError(true); }
  };

  return (
    <section className="console-usage-section console-fallback-section" aria-label="模型调用链溯源">
      <div className="console-fallback-heading">
        <h3>模型调用链溯源</h3>
        <Pill tone={fallback.role === "source" ? "warning" : "info"}>{fallback.role === "source" ? "原始请求" : "内部调用"}</Pill>
      </div>
      <p className="console-muted">源请求 Usage 记录用户侧计费，关联的内部调用 Usage 记录上游成本；同一回退链共享 Invocation ID。连接失败等未进入目标服务的尝试可能只有源记录。是否执行成功请结合 HTTP 状态和流结束状态。</p>
      <KeyValueGrid items={[
        { label: "触发原因", value: fallback.trigger === "key_route" ? "Key 独立模型链" : fallback.trigger === "key_route_review" ? "模型链安全审核" : "审核拒绝回退" },
        { label: "目标渠道", value: fallback.targetProvider || "查看内部调用" },
        { label: "目标模型", value: fallback.targetModel || "未记录" },
        ...(fallback.role === "source" ? [{ label: "回退步骤", value: `${fallback.attempt} / ${fallback.targetCount}` }] : []),
        { label: "来源 Provider", value: fallback.sourceProvider || "未记录" },
        { label: "来源 Key ID", value: fallback.sourceKeyId || "未记录" },
        { label: "凭证通道", value: fallback.transport || (fallback.role === "source" ? "查看内部调用" : "未记录") },
        { label: "Invocation ID", value: fallback.invocationId || "未记录" },
      ]} />
      {fallback.previousAttempts.length ? <div className="console-fallback-event-links" aria-label="此前失败的回退尝试">
        {fallback.previousAttempts.map((attempt, index) => <div key={attempt.sourceEventId || index}>
          <span>第 {index + 1} 步 · {attempt.provider} · {attempt.model} · 错误状态 {attempt.status}</span>
          <p>{attempt.error}</p>
          {attempt.sourceEventId ? <button type="button" onClick={() => props.onOpenEvent(attempt.sourceEventId)}>查看此次用量与错误</button> : null}
        </div>)}
      </div> : null}
      {fallback.trigger !== "key_route" || fallback.reviewId ? <div className="console-fallback-review-id">
        <span>Review ID</span>
        <code>{fallback.reviewId || (fallback.trigger === "key_route" ? "本次未触发模型复核" : "未记录")}</code>
        {fallback.reviewId ? <button type="button" className="icon-btn ghost" aria-label="复制 Review ID" title="复制 Review ID" onClick={() => void copyReview()}>{copied ? <Check size={15} /> : <Copy size={15} />}</button> : null}
      </div> : null}
      {copyError ? <p role="status">复制失败，请手动选择上面的 Review ID。</p> : null}
      <div className="console-fallback-event-links">
        {([
          ["原始请求", fallback.sourceEventId],
          ["Fallback 内部调用", fallback.providerEventId],
        ] as const).map(([label, id]) => (
          <div key={label}>
            <span>{label}{id && id === props.eventId ? " · 当前记录" : ""}</span>
            <code>{id || "未记录关联 ID"}</code>
            {id && id !== props.eventId ? <button type="button" onClick={() => props.onOpenEvent(id)}>查看{label}</button> : null}
          </div>
        ))}
      </div>
      {fallback.reviewId ? <button type="button" className="ghost" aria-expanded={showReview} onClick={() => setShowReview((current) => !current)}>{showReview ? "收起审核记录" : "查看审核记录"}</button> : null}
      {showReview ? <div className="console-fallback-review-record">
        {loading ? <span role="status"><LoaderCircle size={16} className="spin" /> 正在查询对应 Review ID…</span> : null}
        {error ? <ErrorNotice error={error} onRetry={() => setRetry((value) => value + 1)} /> : null}
        {review ? <>
          <KeyValueGrid items={[
            { label: "审核记录", value: `#${text(review.id)}` },
            { label: "当前状态", value: review.status === "banned" ? "封禁" : review.status === "unbanned" ? "已解除封禁" : text(review.status) },
            { label: "Session ID", value: text(review.session_id) },
            { label: "Key", value: text(review.key_name) },
            { label: "命中词", value: text(review.matched_keyword) },
            { label: "封禁时间", value: formatTime(review.banned_at_ms) },
            { label: "后台复核时间", value: formatTime(review.reviewed_at_ms) },
          ]} />
          <p className="console-fallback-note">{text(review.review_note, "未记录后台复核备注")}</p>
        </> : null}
        <p className="console-muted">这是当前审核记录状态；同一 Review ID 可被后续会话请求复用，不代表本次重新发起了审核。</p>
      </div> : null}
    </section>
  );
}
