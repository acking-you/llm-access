import { ArrowDown, GitBranch, Maximize2 } from "lucide-react";
import { lazy, Suspense, useEffect, useId, useMemo, useState } from "react";
import { createPortal } from "react-dom";
import { ReviewerSelect } from "./ReviewerSelect";
import { gatewayApi } from "./gateway-api";
import { asArray, asObject, text, type JsonObject } from "./model";
import { graphFromConfig, orderedStages } from "./fallback-graph";
import { ReviewChain, type ReviewChainState } from "./review-chain";
import "./fallback-graph.css";

// Key forms show only a summary; load canvas code when the operator opens it.
const GraphEditor = lazy(() => import("./fallback-editor"));

export function defaultKiroFallback(): JsonObject {
  return {
    enabled: false,
    first_output_timeout_seconds: 10,
    graph: null,
    targets: [
      { provider_type: "cursor", model: "grok-4.7" },
    ],
  };
}

const json = (value: unknown) => value as JsonObject;
export function KiroFallbackEditor({
  value,
  onChange,
  guardEnabled = false,
  guardSavedEnabled = false,
}: {
  value: JsonObject;
  onChange: (value: JsonObject) => void;
  guardEnabled?: boolean;
  guardSavedEnabled?: boolean;
}) {
  const reviewerSelectId = useId();
  const [showReviewer, setShowReviewer] = useState(false);
  const [open, setOpen] = useState(false);
  const [reviewState, setReviewState] = useState<ReviewChainState>({ status: "loading" });
  const [reviewRevision, setReviewRevision] = useState(0);
  const initial = useMemo(() => graphFromConfig(value), [value]);
  const graph = value.graph ? initial : null;
  const stages = graph ? orderedStages(graph) : [];
  useEffect(() => {
    if (!guardEnabled) return;
    const controller = new AbortController();
    setReviewState({ status: "loading" });
    gatewayApi.reviewKeys(controller.signal)
      .then(({ selected }) => {
        if (controller.signal.aborted) return;
        setReviewState(selected ? {
          status: "ready",
          reviewerId: selected.id,
          reviewerName: selected.name,
          opencodeId: selected.review_opencode_key_id,
          pool: selected.review_pool?.models,
        } : { status: "missing" });
      })
      .catch(() => { if (!controller.signal.aborted) setReviewState({ status: "error" }); });
    return () => controller.abort();
  }, [guardEnabled, reviewRevision]);
  const review: ReviewChainState = !guardEnabled ? { status: "disabled", unsaved: guardSavedEnabled }
    : reviewState.status === "ready" ? { ...reviewState, unsaved: !guardSavedEnabled } : reviewState;
  const retryReview = () => setReviewRevision((revision) => revision + 1);
  return (
    <section className="fb-summary">
      <div className="fb-summary-head">
        <span className="fb-brand-icon" aria-hidden="true">
          <GitBranch size={20} />
        </span>
        <div className="fb-summary-copy">
          <div className="fb-eyebrow">FALLBACK ROUTING</div>
          <h3>Fallback 路由编排</h3>
          <p>按请求模型分流，在渠道之间有序回退。</p>
        </div>
        <button type="button" className="ghost" onClick={() => setOpen(true)}>
          <Maximize2 size={15} />
          {graph ? "打开编排画布" : "转换并编辑路由图"}
        </button>
      </div>
      <p className="fb-muted">配置可用服务后自动启用回退；请求校验、审核、额度和并发限制仍在入口执行。</p>
      <ReviewChain state={review} onRetry={retryReview} />
      <details onToggle={event => setShowReviewer(event.currentTarget.open)}>
        <summary>用作共享审核 Key 时的设置</summary>
        {showReviewer && <div className="console-form-field">
          <label htmlFor={reviewerSelectId}>原审核链 OpenCode Key（可选）</label>
          <ReviewerSelect id={reviewerSelectId} provider="opencode"
            value={text(value.review_opencode_key_id, "")}
            onChange={id => onChange({ ...value, review_opencode_key_id: id || null })} />
          <small>仅在此 Kiro Key 被选为共享审核 Key 时使用。新池不可用时，原审核链依次尝试 OpenCode 和 Kiro 分类器。</small>
        </div>}
      </details>
      <h4 className="fb-summary-subhead">推理回退链</h4>
      <div className="fb-summary-chain">
        <span>
          {`Kiro ${graph?.start_from_graph ? "API 入口" : "主账号池"}`}
        </span>
        <ArrowDown size={15} />
        {graph
          ? stages.map((stage) => (
              <span key={stage.id}>
                {stage.name} · {stage.nodes.length} 个节点
              </span>
            ))
          : asArray(value.targets).map((target, i) => (
              <span key={i}>
                {text(asObject(target).provider_type)} /{" "}
                {text(asObject(target).model)}
              </span>
            ))}
      </div>
      <p className="fb-muted">
        {graph
          ? "节点之间始终传递原始请求模型；别名仅在当前节点调用上游时生效。"
          : "当前使用顺序模型链。转换时会将原有目标模型显示为节点别名，应用并保存 Key 后生效。"}
      </p>
      {open &&
        createPortal(
          <Suspense
            fallback={
              <p role="status" className="fb-muted">
                正在打开路由编排…
              </p>
            }
          >
            <GraphEditor
              review={review}
              onRetryReview={retryReview}
              initial={initial}
              legacy={!graph}
              onClose={() => setOpen(false)}
              onApply={(next) => {
                onChange({ ...value, graph: json(next), targets: [] });
                setOpen(false);
              }}
            />
          </Suspense>,
          document.body,
        )}
    </section>
  );
}
