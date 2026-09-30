import { ArrowDown, GitBranch, Maximize2 } from "lucide-react";
import { lazy, Suspense, useMemo, useState } from "react";
import { createPortal } from "react-dom";
import { asArray, asObject, text, type JsonObject } from "./model";
import { graphFromConfig, orderedStages } from "./fallback-graph";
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
}: {
  provider?: "codex" | "kiro";
  value: JsonObject;
  onChange: (value: JsonObject) => void;
}) {
  const [open, setOpen] = useState(false);
  const initial = useMemo(() => graphFromConfig(value), [value]);
  const graph = value.graph ? initial : null;
  const stages = graph ? orderedStages(graph) : [];
  return (
    <section className="fb-summary">
      <div className="fb-summary-head">
        <span className="fb-brand-icon">
          <GitBranch size={22} />
        </span>
        <div>
          <h3>Fallback 路由编排</h3>
          <p>按请求模型分流，在渠道之间有序回退。</p>
        </div>
        <button type="button" className="ghost" onClick={() => setOpen(true)}>
          <Maximize2 size={15} />
          {graph ? "打开编排画布" : "转换并编辑路由图"}
        </button>
      </div>
      {provider === "kiro" && <label className="console-checkbox"><input type="checkbox" checked={value.enabled === true} onChange={event => onChange({ ...value, enabled: event.target.checked })} />启用 Kiro 故障 Fallback<small>当前上游失败后按下方链路切换模型；无法在当前节点重试的错误也进入下一层。本地请求校验失败、内容安全拒绝和客户端断开终止请求。</small></label>}
      <div className="fb-summary-chain">
        <span>
          {provider === "kiro" ? "Kiro 主账号池" : graph?.start_from_graph ? "Codex API 入口" : "Codex 主账号池"}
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
