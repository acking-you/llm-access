import { GripVertical, Link2, Plus, Settings2, Trash2 } from "lucide-react";
import { useMemo } from "react";
import {
  orderedStages,
  previewStage,
  providerName,
  type RouteGraph,
  type RouteNode,
  type RouteStage,
} from "./fallback-graph";
import { useFallbackConnections } from "./fallback-connections";

interface CanvasProps {
  graph: RouteGraph;
  model: string;
  selected: string;
  stageSelection: string;
  connectFrom: string | null;
  onConnectFrom: (id: string | null) => void;
  onConnect: (id: string) => void;
  onSelect: (stage: RouteStage, node?: RouteNode) => void;
  onMoveNode: (nodeId: string, stageId: string) => void;
  onRemoveStage: (id: string) => void;
  onAddNode: (stageId: string, provider: RouteNode["provider_type"]) => void;
}

export function FallbackCanvas({
  graph,
  model,
  selected,
  stageSelection,
  connectFrom,
  onConnectFrom,
  onConnect,
  onSelect,
  onMoveNode,
  onRemoveStage,
  onAddNode,
}: CanvasProps) {
  const { scene, paths } = useFallbackConnections(graph);
  const ordered = useMemo(() => orderedStages(graph), [graph]);
  const visibleStages = [
    ...ordered,
    ...graph.stages.filter((stage) => !ordered.includes(stage)),
  ];
  const count = graph.stages.reduce(
    (sum, stage) => sum + stage.nodes.length,
    0,
  );
  return (
    <div className="fb-canvas" aria-label="Fallback 路由画布">
      <div className="fb-canvas-help">
        {connectFrom ? (
          <>
            <Link2 size={14} />
            点击目标层的输入端口完成连接。
            <button type="button" onClick={() => onConnectFrom(null)}>
              取消连线
            </button>
          </>
        ) : (
          <>
            <GripVertical size={14} />
            拖动节点可更换所在层；连接端口决定 fallback
            顺序。同层每次只选择一个节点。
          </>
        )}
      </div>
      <div className="fb-scene" ref={scene}>
        <svg className="fb-connections" aria-hidden="true">
          <defs>
            <marker
              id="fb-arrow"
              viewBox="0 0 10 10"
              refX="8"
              refY="5"
              markerWidth="6"
              markerHeight="6"
              orient="auto"
            >
              <path d="M 0 0 L 10 5 L 0 10 z" />
            </marker>
          </defs>
          {paths.map((path) => (
            <path
              key={`${path.from}:${path.to}`}
              d={path.d}
              markerEnd="url(#fb-arrow)"
            />
          ))}
        </svg>
        <div className="fb-primary">
          <span className="fb-node-kicker">PRIMARY · 固定入口</span>
          <strong>Codex 账号池</strong>
          <small>先尝试原生账号池，无法完成后进入 fallback</small>
          <button
            type="button"
            data-port="entry:out"
            aria-label="连接 Codex 入口"
            className={`fb-port out ${connectFrom === "entry" ? "active" : ""}`}
            onClick={() =>
              onConnectFrom(connectFrom === "entry" ? null : "entry")
            }
          />
        </div>
        {visibleStages.map((stage, stageIndex) => {
          const preview = previewStage(stage, model);
          const detached = !ordered.includes(stage);
          return (
            <section
              key={stage.id}
              className={`fb-stage ${stageSelection === stage.id ? "selected" : ""} ${detached ? "detached" : ""}`}
              onDragOver={(event) => {
                if (
                  event.dataTransfer.types.includes(
                    "application/x-fallback-node",
                  )
                )
                  event.preventDefault();
              }}
              onDrop={(event) => {
                event.preventDefault();
                const id = event.dataTransfer.getData(
                  "application/x-fallback-node",
                );
                if (id && stage.nodes.length < 16) {
                  onMoveNode(id, stage.id);
                }
              }}
            >
              <button
                type="button"
                data-port={`${stage.id}:in`}
                aria-label={`连接到 ${stage.name}`}
                className={`fb-port in ${connectFrom ? "ready" : ""}`}
                onClick={() => onConnect(stage.id)}
              />
              <div className="fb-stage-head">
                <button
                  type="button"
                  className="fb-stage-title"
                  onClick={() => onSelect(stage)}
                >
                  <span>{String(stageIndex + 1).padStart(2, "0")}</span>
                  <strong>{stage.name}</strong>
                  <Settings2 size={14} />
                </button>
                <span className="fb-stage-meta">
                  {detached
                    ? "未连接"
                    : stage.strategy === "weighted"
                      ? "按模型加权"
                      : stage.strategy === "ordered"
                        ? "按节点顺序"
                        : "同级轮询"}
                </span>
                <button
                  type="button"
                  className="icon-btn"
                  disabled={graph.stages.length <= 1}
                  aria-label={`删除 ${stage.name}`}
                  onClick={() => onRemoveStage(stage.id)}
                >
                  <Trash2 size={14} />
                </button>
              </div>
              <div className="fb-node-grid">
                {stage.nodes.map((item) => {
                  const state = preview.find(
                    (preview) => preview.id === item.id,
                  )!;
                  return (
                    <button
                      type="button"
                      draggable
                      key={item.id}
                      className={`fb-node ${selected === item.id ? "selected" : ""} ${!item.enabled || (model && !state.eligible) ? "excluded" : ""}`}
                      onDragStart={(event) => {
                        event.dataTransfer.setData(
                          "application/x-fallback-node",
                          item.id,
                        );
                        event.dataTransfer.effectAllowed = "move";
                      }}
                      onClick={() => onSelect(stage, item)}
                    >
                      <div className="fb-node-top">
                        <span
                          className={`fb-provider-dot ${item.provider_type}`}
                        />
                        <span className="fb-node-kicker">
                          {providerName(item)}
                        </span>
                        <GripVertical size={13} />
                      </div>
                      <strong>{item.name || providerName(item)}</strong>
                      <span className="fb-node-model">
                        {model
                          ? state.eligible
                            ? `${model}${state.upstream !== model ? ` → ${state.upstream}` : ""}`
                            : "不承接此模型"
                          : item.models
                              .slice(0, 2)
                              .map(
                                (rule) =>
                                  `${rule.model}${rule.upstream_model ? ` → ${rule.upstream_model}` : ""}`,
                              )
                              .join(" · ") || "请选择模型"}
                      </span>
                      {item.managed_routing && (
                        <small className="fb-managed-summary">
                          节点内{" "}
                          {
                            item.managed_routing.routes.filter(
                              (route) => route.enabled && route.weight > 0,
                            ).length
                          }{" "}
                          条路由 ·{" "}
                          {
                            {
                              weighted: "加权",
                              ordered: "顺序",
                              round_robin: "轮询",
                            }[item.managed_routing.strategy]
                          }
                        </small>
                      )}
                      <div className="fb-node-bottom">
                        <span>P{item.priority}</span>
                        <span>
                          {model && state.eligible
                            ? `${state.standby ? "后备 · " : ""}${(state.share * 100).toFixed(1)}%`
                            : `默认权重 ${item.weight}`}
                        </span>
                        <span>
                          {item.policy.retries
                            ? `重试 ${item.policy.retries}`
                            : "单次尝试"}
                        </span>
                      </div>
                    </button>
                  );
                })}
              </div>
              <div className="fb-stage-add">
                <span>添加同层节点</span>
                {(["custom", "cursor", "antigravity"] as const).map(
                  (provider) => (
                    <button
                      type="button"
                      key={provider}
                      disabled={stage.nodes.length >= 16 || count >= 64}
                      onClick={() => onAddNode(stage.id, provider)}
                    >
                      <Plus size={13} />
                      {provider === "custom"
                        ? "自定义服务"
                        : provider === "cursor"
                          ? "Cursor"
                          : "Antigravity"}
                    </button>
                  ),
                )}
              </div>
              <button
                type="button"
                data-port={`${stage.id}:out`}
                aria-label={`从 ${stage.name} 连接下一层`}
                className={`fb-port out ${connectFrom === stage.id ? "active" : ""}`}
                onClick={() =>
                  onConnectFrom(connectFrom === stage.id ? null : stage.id)
                }
              />
            </section>
          );
        })}
        <div className="fb-end">
          <span />
          全部匹配渠道耗尽后返回最终错误
        </div>
      </div>
    </div>
  );
}
