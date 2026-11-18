import { Pill } from "./components";
import { asArray, asObject, text, type JsonObject } from "./model";
import "./usage-decisions.css";

export type ReviewChainState =
  | { status: "disabled"; unsaved?: boolean }
  | { status: "loading" }
  | { status: "missing" }
  | { status: "error" }
  | {
      status: "ready";
      fallback: JsonObject;
      reviewerId?: string;
      reviewerName?: string;
      reviewerStatus?: string;
      conditional?: boolean;
      unsaved?: boolean;
    };

export function ReviewChain({ state, onRetry }: { state: ReviewChainState; onRetry?: () => void }) {
  const pill = state.status === "disabled"
    ? <Pill tone="neutral">{state.unsaved ? "草稿已关闭" : "未开启"}</Pill>
    : state.status === "loading"
      ? <Pill tone="info">读取中</Pill>
      : state.status === "missing" || state.status === "error"
        ? <Pill tone="warning">配置异常</Pill>
        : <Pill tone={state.unsaved ? "warning" : "success"}>{state.unsaved ? "待保存" : "已启用"}</Pill>;
  const heading = <div className="console-review-chain-head"><h4>Thinking Guard 审核链</h4>{pill}</div>;
  if (state.status === "disabled") return <section className="fb-review console-review-chain status-disabled">{heading}<p>{state.unsaved ? "当前草稿已关闭 Thinking Guard，保存后才会生效。" : "当前 Key 未开启 Thinking Guard。"}</p></section>;
  if (state.status === "loading") return <section className="fb-review console-review-chain status-loading" role="status">{heading}<p>正在读取共享审核配置…</p></section>;
  if (state.status === "missing") return <section className="fb-review console-review-chain status-missing" role="alert">{heading}<p>共享审核 Key 未配置或不存在，无法展示审核链。</p></section>;
  if (state.status === "error") return <section className="fb-review console-review-chain status-error" role="alert">{heading}<p>无法读取共享审核配置，请重试。</p>{onRetry && <button type="button" className="ghost" onClick={onRetry}>重新读取</button>}</section>;

  const nodes: string[] = [];
  if (text(state.fallback.review_opencode_key_id, "").trim()) nodes.push("OpenCode / jev-1.13-free");
  if (text(state.fallback.review_kiro_key_id, "").trim()) nodes.push("Kiro / permission-classifier");
  if (state.fallback.graph) {
    nodes.push("Codex 审核回退图（按模型和条件分流）");
  } else {
    nodes.push("Codex 审核账号池");
    for (const target of asArray(state.fallback.targets)) {
      const route = asObject(target);
      nodes.push(`${text(route.provider_type)} / ${text(route.model)}`);
    }
  }
  return (
    <section className="fb-review console-review-chain status-ready" aria-label="Thinking Guard 审核链">
      {heading}
      <p>{state.conditional ? "以下为当前编辑值；当此 Key 用作共享审核 Key 时，命中审核规则后按此配置尝试。" : "命中审核规则时，使用共享审核 Key 按此配置尝试。"} 节点失败后才尝试后续节点。审核链与下方推理回退图独立；节点是否可用由实际请求决定。</p>
      {state.unsaved && <p>当前 Key 的 Thinking Guard 开关尚未保存。</p>}
      {state.reviewerId && <p>共享审核 Key：{state.reviewerName || state.reviewerId} <span className="mono">{state.reviewerId}</span>{state.reviewerStatus !== "active" ? " · 未启用" : ""}</p>}
      <ol className="fb-review-flow">{nodes.map((node, index) => <li key={`${index}:${node}`}><span className="console-review-chain-index">{index + 1}</span><span>{node}</span></li>)}</ol>
      {onRetry && <button type="button" className="ghost fb-review-refresh" onClick={onRetry}>重新读取审核配置</button>}
    </section>
  );
}
