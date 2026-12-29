import { ArrowDown, GitBranch, Maximize2 } from "lucide-react";
import { Fragment, lazy, Suspense, useEffect, useId, useMemo, useState } from "react";
import { createPortal } from "react-dom";
import { withLiftgate } from "./liftgate";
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
    sol_pool_fallback: false,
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
  protectedRoute = false,
}: {
  value: JsonObject;
  onChange: (value: JsonObject) => void;
  guardEnabled?: boolean;
  guardSavedEnabled?: boolean;
  protectedRoute?: boolean;
}) {
  const reviewerSelectId = useId();
  const terminalSol = value.sol_pool_fallback === true && !value.review_pool;
  const [showReviewer, setShowReviewer] = useState(false);
  const [open, setOpen] = useState(false);
  const [reviewState, setReviewState] = useState<ReviewChainState>({ status: "loading" });
  const [reviewRevision, setReviewRevision] = useState(0);
  const initial = useMemo(() => graphFromConfig(value), [value]);
  const graph = value.graph ? initial : null;
  const steps = graph
    ? orderedStages(graph).map(stage => stage.name + " · " + stage.nodes.length + " 个节点")
    : withLiftgate(asArray(value.targets).map(target => {
        const item = asObject(target);
        return text(item.provider_type) + ":" + text(item.model);
      }), protectedRoute).map(label => label.replace(/^cursor:/, "cursor / "));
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
      <p className="fb-muted">配置可用服务后自动启用回退。入口仍会校验请求、审核内容，并检查额度和并发限制。</p>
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
        {steps.map((step, i) => <Fragment key={i}>
          <ArrowDown size={15} />
          <span>{step}</span>
        </Fragment>)}
        {terminalSol && <><ArrowDown size={15} /><span className="fb-sol-tag">末级 · gpt-5.6-sol</span></>}
      </div>
      {!value.review_pool && <label className="fb-sol-option">
        <input type="checkbox" role="switch" aria-label="启用 Sol 末级回退" checked={terminalSol}
          onChange={event => onChange({ ...value, sol_pool_fallback: event.target.checked })} />
        <span><b>Sol 末级回退</b><small>上游限流、超时或服务错误且尚未输出时，尝试审核池中的 gpt-5.6-sol。仅使用本 Key 有权访问的可用账号，共享账号限额。策略阻断时停止。</small></span>
      </label>}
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
              terminalSol={terminalSol}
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
