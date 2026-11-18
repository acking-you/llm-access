import { ArrowDown, GitBranch, Maximize2 } from "lucide-react";
import { lazy, Suspense, useEffect, useMemo, useState } from "react";
import { createPortal } from "react-dom";
import { gatewayApi } from "./gateway-api";
import { asArray, asObject, isObject, text, type JsonObject } from "./model";
import { graphFromConfig, orderedStages } from "./fallback-graph";
import { ReviewChain, type ReviewChainState } from "./review-chain";
import "./fallback-graph.css";

// Key forms show only a summary; load canvas code when the operator opens it.
const GraphEditor = lazy(() => import("./fallback-editor"));

export function defaultCodexFallback(): JsonObject {
  return {
    enabled: false,
    first_output_timeout_seconds: 10,
    graph: null,
    targets: [
      { provider_type: "cursor", model: "grok-4.7" },
      { provider_type: "antigravity", model: "gemini-3.8-flash-tiered" },
    ],
  };
}

const json = (value: unknown) => value as JsonObject;
export function CodexFallbackEditor({
  value,
  onChange,
  provider = "codex",
  guardEnabled = false,
  guardSavedEnabled = false,
}: {
  provider?: "codex" | "kiro";
  value: JsonObject;
  onChange: (value: JsonObject) => void;
  guardEnabled?: boolean;
  guardSavedEnabled?: boolean;
}) {
  const [open, setOpen] = useState(false);
  const [reviewState, setReviewState] = useState<ReviewChainState>({ status: "loading" });
  const [reviewRevision, setReviewRevision] = useState(0);
  const initial = useMemo(() => graphFromConfig(value), [value]);
  const graph = value.graph ? initial : null;
  const stages = graph ? orderedStages(graph) : [];
  useEffect(() => {
    if (provider !== "kiro" || !guardEnabled) return;
    let active = true;
    setReviewState({ status: "loading" });
    void (async () => {
      try {
        const config = await gatewayApi.config();
        const reviewerId = text(config.kiro_thinking_guard_codex_key_id, "").trim();
        if (!reviewerId) {
          if (active) setReviewState({ status: "missing" });
          return;
        }
        let offset = 0;
        let reviewer: JsonObject | undefined;
        do {
          const query = new URLSearchParams({ q: reviewerId, limit: "200", offset: String(offset) });
          const page = await gatewayApi.keys("codex", query.toString());
          const keys = asArray(page.keys).filter(isObject);
          reviewer = keys.find((key) => key.id === reviewerId);
          if (reviewer || !page.has_more || !keys.length) break;
          offset += keys.length;
        } while (active);
        if (!active) return;
        if (!reviewer) {
          setReviewState({ status: "missing" });
          return;
        }
        setReviewState({
          status: "ready",
          reviewerId,
          reviewerName: text(reviewer.name, ""),
          reviewerStatus: text(reviewer.status, ""),
          fallback: asObject(reviewer.codex_fallback),
        });
      } catch {
        if (active) setReviewState({ status: "error" });
      }
    })();
    return () => { active = false; };
  }, [provider, guardEnabled, reviewRevision]);
  const review: ReviewChainState = provider === "codex"
    ? { status: "ready", fallback: value, conditional: true }
    : !guardEnabled ? { status: "disabled", unsaved: guardSavedEnabled }
    : reviewState.status === "ready" ? { ...reviewState, unsaved: !guardSavedEnabled } : reviewState;
  const retryReview = provider === "kiro" ? () => setReviewRevision((revision) => revision + 1) : undefined;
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
      {provider === "codex" && (
        <label className="console-form-field">
          <span>Kiro Thinking Guard 首选的 OpenCode Key ID</span>
          <input
            value={typeof value.review_opencode_key_id === "string" ? value.review_opencode_key_id : ""}
            onChange={(event) => onChange({ ...value, review_opencode_key_id: event.target.value || null })}
            placeholder="留空则使用现有审核链"
          />
          <small>用于 Kiro 请求审核；该节点失败时继续下方的审核链。</small>
        </label>
      )}
      {provider === "codex" && (
        <label className="console-form-field">
          <span>结构化审核优先使用的 Kiro Key ID</span>
          <input
            value={typeof value.review_kiro_key_id === "string" ? value.review_kiro_key_id : ""}
            onChange={(event) => onChange({ ...value, review_kiro_key_id: event.target.value || null })}
            placeholder="留空则直接使用原有审核链"
          />
          <small>用于内部结构化审核；若配置了 Jev，则在 Jev 失败后尝试此节点。普通推理请求仍使用下方路由。</small>
        </label>
      )}
      <ReviewChain state={review} onRetry={retryReview} />
      <h4 className="fb-summary-subhead">推理回退链</h4>
      <div className="fb-summary-chain">
        <span>
          {`${provider === "kiro" ? "Kiro" : "Codex"} ${graph?.start_from_graph ? "API 入口" : "主账号池"}`}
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
              provider={provider}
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
