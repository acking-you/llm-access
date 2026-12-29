import { GripVertical, Link2, Plus, Settings2, Trash2 } from "lucide-react";
import { useMemo } from "react";
import {
  API_ENTRY,
  orderedStages,
  previewStage,
  providerName,
  isNativeNode,
  type RouteGraph,
  type RouteNode,
  type RouteStage,
} from "./fallback-graph";
import { useWireDrag } from "./fallback-wire-drag";
import { useFallbackConnections } from "./fallback-connections";

interface CanvasProps {
  entryLabel?: string;
  terminalSol?: boolean;
  graph: RouteGraph;
  model: string;
  alias?: (node: RouteNode) => string | undefined;
  selected: string;
  stageSelection: string;
  connectFrom: string | null;
  onConnectFrom: (id: string | null) => void;
  onConnect: (id: string, source?: string) => void;
  onSelect: (stage: RouteStage, node?: RouteNode) => void;
  onMoveNode: (nodeId: string, stageId: string) => void;
  onRemoveStage: (id: string) => void;
  onAddNode: (stageId: string, provider: RouteNode["provider_type"]) => void;
}

export function FallbackCanvas({
  entryLabel = "Kiro API",
  terminalSol = false,
  graph,
  model,
  alias,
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
  const wire = useWireDrag(scene, onConnect, onConnectFrom);
  const ordered = useMemo(() => orderedStages(graph), [graph]);
  const visibleStages = [
    ...ordered,
    ...graph.stages.filter((stage) => !ordered.includes(stage)),
  ];
  const count = graph.stages.reduce(
    (sum, stage) =>
      sum + stage.nodes.filter((node) => !isNativeNode(node)).length,
    0,
  );
  return (
    <div className="fb-canvas" aria-label="Fallback 路由画布">
      <div className="fb-canvas-help">
        {connectFrom ? (
          <>
            <Link2 size={14} />
            拖到目标输入端口后松开，或点击目标端口。
            <button type="button" onClick={() => onConnectFrom(null)}>
              取消连线
            </button>
          </>
        ) : (
          <>
            <GripVertical size={14} />
            拖拽输出端口到输入端口可调整顺序；其余层会自动接回。同层节点按策略选择。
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
              <path
                className="fb-marker-default"
                d="M 0 0 L 10 5 L 0 10 z"
                fill="var(--border-strong)"
              />
            </marker>
            <marker
              id="fb-arrow-active"
              viewBox="0 0 10 10"
              refX="8"
              refY="5"
              markerWidth="6"
              markerHeight="6"
              orient="auto"
            >
              <path
                className="fb-marker-active"
                d="M 0 0 L 10 5 L 0 10 z"
                fill="var(--primary)"
              />
            </marker>
          </defs>
          {wire.draft && (
            <path
              className="fb-draft-wire"
              d={wire.draft}
              stroke="var(--primary)"
              markerEnd="url(#fb-arrow-active)"
            />
          )}
          {paths.map((path) => {
            const activeWire =
              connectFrom === path.from ||
              (!selected &&
                (stageSelection === path.from || stageSelection === path.to));
            return (
              <path
                key={`${path.from}:${path.to}`}
                className={activeWire ? "fb-wire-active" : undefined}
                d={path.d}
                stroke={activeWire ? "var(--primary)" : "var(--border-strong)"}
                markerEnd={
                  activeWire ? "url(#fb-arrow-active)" : "url(#fb-arrow)"
                }
              />
            );
          })}
        </svg>
        <div
          className={`fb-primary ${connectFrom === API_ENTRY ? "selected" : ""}`}
        >
          <span className="fb-node-kicker">API REQUEST · 请求入口</span>
          <strong>{entryLabel}</strong>
          <small>从连接的节点开始，可优先选择任意服务</small>
          <button
            type="button"
            data-port={`${API_ENTRY}:out`}
            aria-label={`连接 ${entryLabel}`}
            className={`fb-port out ${connectFrom === API_ENTRY ? "active" : ""}`}
            {...wire.handlers(API_ENTRY)}
            onClick={() => {
              if (!wire.consumeClick())
                onConnectFrom(connectFrom === API_ENTRY ? null : API_ENTRY);
            }}
          />
        </div>
        {visibleStages.map((stage, stageIndex) => {
          const preview = previewStage(stage, model, alias);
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
                    : stage.nodes.some((node) => isNativeNode(node))
                      ? "池内账号策略"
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
                      draggable={!isNativeNode(item)}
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
                      {isNativeNode(item) ? (
                        <div className="fb-node-bottom">
                          <span>Key 账号组</span>
                          <span>池内重试与冷却</span>
                        </div>
                      ) : (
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
                      )}
                    </button>
                  );
                })}
              </div>
              {!stage.nodes.some((node) => isNativeNode(node)) && (
                <div className="fb-stage-add">
                  <span>添加同层节点</span>
                  {(["custom", "cursor"] as const).map(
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
                            : "Cursor / Grok Build"}
                      </button>
                    ),
                  )}
                </div>
              )}
              <button
                type="button"
                data-port={`${stage.id}:out`}
                aria-label={`从 ${stage.name} 连接下一层`}
                className={`fb-port out ${connectFrom === stage.id ? "active" : ""}`}
                {...wire.handlers(stage.id)}
                onClick={() => {
                  if (!wire.consumeClick())
                    onConnectFrom(connectFrom === stage.id ? null : stage.id);
                }}
              />
            </section>
          );
        })}
        <div className="fb-end">
          <span />
          {terminalSol ? <b className="fb-sol-tag">末级 · gpt-5.6-sol</b> : "全部匹配渠道耗尽后返回最终错误"}
        </div>
      </div>
    </div>
  );
}
