import { Pill } from "./components";
import "./usage-decisions.css";

export type ReviewChainState =
  | { status: "disabled"; unsaved?: boolean }
  | { status: "loading" }
  | { status: "missing" }
  | { status: "error" }
  | {
      status: "ready";
      opencodeId: string | null;
      pool?: string[];
      reviewerId: string;
      reviewerName: string;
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
  if (state.status === "missing") return <section className="fb-review console-review-chain status-missing" role="alert">{heading}<p>共享审核 Key 未配置或不可用。请在<a href="/console/system/runtime">运行配置</a>中选择符合条件的 Kiro Key。</p>
    {onRetry && <button type="button" className="ghost" onClick={onRetry}>重新读取</button>}</section>;
  if (state.status === "error") return <section className="fb-review console-review-chain status-error" role="alert">{heading}<p>无法读取共享审核配置，请重试。</p>{onRetry && <button type="button" className="ghost" onClick={onRetry}>重新读取</button>}</section>;

  const nodes: string[] = [];
  if (state.pool?.length) nodes.push("审核池 / " + state.pool[0] + " 优先");
  if (state.opencodeId) nodes.push("OpenCode / jev-1.13-free");
  nodes.push("Kiro / permission-classifier");
  return (
    <section className="fb-review console-review-chain status-ready" aria-label="Thinking Guard 审核链">
      {heading}
      <p>命中规则后按顺序审核。已有明确判定即停止，审核不可用时由原链兜底。<a href="/console/policy/review-pool">查看审核池</a></p>
      {state.unsaved && <p>当前 Key 的 Thinking Guard 开关尚未保存。</p>}
      <p>共享审核 Key · {state.reviewerName} <span className="mono">{state.reviewerId}</span></p>
      <ol className="fb-review-flow">{nodes.map((node, index) => <li key={`${index}:${node}`}><span className="console-review-chain-index">{index + 1}</span><span>{node}</span></li>)}</ol>
      {onRetry && <button type="button" className="ghost fb-review-refresh" onClick={onRetry}>重新读取审核配置</button>}
    </section>
  );
}
